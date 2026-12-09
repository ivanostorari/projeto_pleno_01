"""Registro das execuções do pipeline em `<catalogo>.silver.pipeline_execucoes`.

Cada notebook registra a própria tarefa quando termina (com registros lidos, gravados e rejeitados). A tarefa final
`auditoria` (roda mesmo quando outra falha) completa o registro com as tarefas que falharam, foram canceladas ou
puladas, lendo o estado da execução do Job. Os horários vêm todos do mesmo relógio (UTC) e nenhuma mensagem gravada
leva segredo ou e-mail.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime

DDL_EXECUCOES = """
CREATE TABLE IF NOT EXISTS {tabela} (
  job_run_id           STRING    NOT NULL COMMENT 'Execução do Job ({{job.run_id}}); manual fora do Job',
  tarefa               STRING    NOT NULL COMMENT 'Tarefa do Job ({{task.name}})',
  serie_codigo         INT                COMMENT 'Série tratada pela tarefa, quando houver',
  inicio               TIMESTAMP          COMMENT 'Início da tarefa (UTC)',
  fim                  TIMESTAMP          COMMENT 'Fim da tarefa (UTC)',
  duracao_s            DOUBLE             COMMENT 'fim - inicio, em segundos',
  status               STRING    NOT NULL COMMENT 'SUCESSO, FALHA, CANCELADA ou PULADA',
  registros_lidos      BIGINT             COMMENT 'Registros que a tarefa leu',
  registros_gravados   BIGINT             COMMENT 'Registros que a tarefa gravou (inseridos/atualizados ou escritos)',
  registros_rejeitados BIGINT             COMMENT 'Registros rejeitados pelas regras de qualidade',
  mensagem_erro        STRING             COMMENT 'Mensagem da falha, sem segredo nem dado pessoal',
  registrado_por       STRING    NOT NULL COMMENT 'tarefa (o próprio notebook) ou auditoria (tarefa final do Job)'
)
USING DELTA
COMMENT 'Auditoria do pipeline: uma linha por tarefa e execução do Job, com status, duração e volumes'
"""

COLUNAS = (
    "job_run_id string, tarefa string, serie_codigo int, inicio timestamp, fim timestamp, duracao_s double, "
    "status string, registros_lidos bigint, registros_gravados bigint, registros_rejeitados bigint, "
    "mensagem_erro string, registrado_por string"
)

# Estado da tarefa na API de Jobs -> status gravado na tabela.
STATUS_DA_API = {
    "SUCCESS": "SUCESSO",
    "SUCCESS_WITH_FAILURES": "FALHA",
    "FAILED": "FALHA",
    "TIMEDOUT": "FALHA",
    "MAXIMUM_CONCURRENT_RUNS_REACHED": "FALHA",
    "CANCELED": "CANCELADA",
    "UPSTREAM_CANCELED": "CANCELADA",
    "UPSTREAM_FAILED": "PULADA",
    "EXCLUDED": "PULADA",
    "SKIPPED": "PULADA",
}

_SEGREDOS = [
    (re.compile(r"dapi[0-9a-f]{20,}", re.I), "<token>"),
    (re.compile(r"\b(bearer|token|password|senha|secret)(\s*[:=]\s*|\s+)(?!<)\S+", re.I), r"\1\2<oculto>"),
    (re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+"), "<email>"),
    (re.compile(r"/Users/[^/\s]+"), "/Users/<usuario>"),
]


def mensagem_segura(texto: str | None, limite: int = 500) -> str | None:
    """Tira token, senha, e-mail e pasta de usuário da mensagem e corta no limite (log não é lugar de segredo)."""
    if not texto:
        return None
    for padrao, troca in _SEGREDOS:
        texto = padrao.sub(troca, texto)
    texto = " ".join(texto.split())
    return texto if len(texto) <= limite else texto[: limite - 1] + "…"


def status_da_api(estado: str | None) -> str:
    return STATUS_DA_API.get((estado or "").upper(), "FALHA")


def agora_utc() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def linha(job_run_id: str, tarefa: str, inicio: datetime | None, fim: datetime | None, status: str, *,
          serie_codigo: int | None = None, lidos: int | None = None, gravados: int | None = None,
          rejeitados: int | None = None, erro: str | None = None, registrado_por: str = "tarefa") -> tuple:
    """Uma linha de pipeline_execucoes, na ordem de COLUNAS."""
    if status not in {"SUCESSO", "FALHA", "CANCELADA", "PULADA"}:
        raise ValueError(f"status inválido: {status}")
    duracao = (fim - inicio).total_seconds() if inicio and fim else None
    return (str(job_run_id), tarefa, serie_codigo, inicio, fim, duracao, status, lidos, gravados, rejeitados,
            mensagem_segura(erro), registrado_por)


def registrar(spark, catalogo: str, linhas: list[tuple]) -> None:
    """Grava as linhas (append) em <catalogo>.silver.pipeline_execucoes, criando a tabela se faltar."""
    tabela = f"`{catalogo}`.silver.pipeline_execucoes"
    spark.sql(DDL_EXECUCOES.format(tabela=tabela))
    if linhas:
        spark.createDataFrame(linhas, COLUNAS).write.mode("append").saveAsTable(tabela)


def _ms_para_datetime(ms: int | None) -> datetime | None:
    return datetime.fromtimestamp(ms / 1000, UTC).replace(tzinfo=None) if ms else None


def ultimas_tentativas(tarefas_api: list[dict]) -> list[dict]:
    """Uma entrada por tarefa: a ÚLTIMA tentativa (maior attempt_number), que é o resultado que vale.

    O Databricks pode repetir uma tarefa que falhou (no serverless, mesmo sem retentativa no YAML); a API devolve
    uma entrada por tentativa. Acrescenta 'tentativas' e usa o início da primeira tentativa, para a duração
    contar o tempo total gasto com a tarefa.
    """
    por_tarefa: dict[str, list[dict]] = {}
    for t in tarefas_api:
        por_tarefa.setdefault(t["task_key"], []).append(t)
    resultado = []
    for todas in por_tarefa.values():
        ultima = max(todas, key=lambda t: t.get("attempt_number") or 0)
        inicios = [t["start_time"] for t in todas if t.get("start_time")]
        resultado.append({**ultima, "tentativas": len(todas), "start_time": min(inicios) if inicios else None})
    return resultado


def linhas_da_auditoria(job_run_id: str, tarefas_api: list[dict], ja_registradas: set[str],
                        propria: str) -> list[tuple]:
    """Linhas para as tarefas do Job que não se registraram sozinhas (falharam, foram canceladas ou puladas).

    tarefas_api: [{'task_key', 'result_state', 'state_message', 'start_time', 'end_time', 'attempt_number'}]
    (tempos em ms). Uma linha por tarefa, com o resultado da última tentativa.
    """
    novas = []
    for t in ultimas_tentativas(tarefas_api):
        if t["task_key"] == propria or t["task_key"] in ja_registradas:
            continue
        erro = t.get("state_message")
        if t["tentativas"] > 1:
            erro = f"{t['tentativas']} tentativas; a última: {erro or 'sem mensagem'}"
        novas.append(linha(
            job_run_id, t["task_key"], _ms_para_datetime(t.get("start_time")), _ms_para_datetime(t.get("end_time")),
            status_da_api(t.get("result_state")), erro=erro, registrado_por="auditoria",
        ))
    return novas


def tarefas_com_problema(tarefas_api: list[dict], propria: str) -> list[str]:
    """task_key das tarefas cuja ÚLTIMA tentativa não terminou com sucesso (a própria auditoria fica de fora).

    Uma tarefa que falhou e deu certo na retentativa não é problema: o Job se recuperou.
    """
    return sorted(t["task_key"] for t in ultimas_tentativas(tarefas_api)
                  if t["task_key"] != propria and status_da_api(t.get("result_state")) != "SUCESSO")
