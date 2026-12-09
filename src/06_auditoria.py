# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Auditoria da execução
# MAGIC Roda **sempre** no fim do Job (`run_if: ALL_DONE`), mesmo quando outra tarefa falhou. Lê o estado de cada
# MAGIC tarefa desta execução na API de Jobs e completa `silver.pipeline_execucoes` com as que não se registraram
# MAGIC sozinhas (falharam, foram canceladas ou puladas), com a mensagem de erro. Se alguma tarefa não terminou com
# MAGIC sucesso, esta tarefa também falha, para o Job não aparecer como sucesso.
# MAGIC
# MAGIC O Databricks pode repetir uma tarefa que falhou; vale o resultado da **última tentativa** de cada tarefa
# MAGIC (falhou e deu certo na retentativa = sucesso). O serverless também repete esta tarefa quando ela falha (de
# MAGIC propósito); a repetição não grava a linha da auditoria de novo.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "auditoria")

# COMMAND ----------

from observabilidade import (
    DDL_EXECUCOES,
    agora_utc,
    linha,
    linhas_da_auditoria,
    registrar,
    tarefas_com_problema,
    ultimas_tentativas,
)

catalogo = dbutils.widgets.get("catalogo")
job_run_id = dbutils.widgets.get("job_run_id")
tarefa = dbutils.widgets.get("tarefa")
TABELA = f"`{catalogo}`.silver.pipeline_execucoes"
t_inicio = agora_utc()
spark.sql(DDL_EXECUCOES.format(tabela=TABELA))

if not job_run_id.isdigit():
    dbutils.notebook.exit("Rodando fora do Job (job_run_id = manual): não há execução para auditar.")

# COMMAND ----------

from databricks.sdk import WorkspaceClient  # noqa: E402


def estado(t):
    """(estado final, mensagem) de uma tarefa, pelo campo `state` ou, se faltar, por `status.termination_details`."""
    s = getattr(t, "state", None)
    if s is not None and s.result_state is not None:
        return s.result_state.value, s.state_message
    detalhes = getattr(getattr(t, "status", None), "termination_details", None)
    if detalhes is not None and detalhes.code is not None:
        codigo = detalhes.code.value
        return ("SUCCESS" if codigo == "SUCCESS" else codigo), detalhes.message
    return None, None


execucao = WorkspaceClient().jobs.get_run(int(job_run_id))
tarefas_api = []
for t in execucao.tasks or []:
    resultado, mensagem = estado(t)
    tarefas_api.append({"task_key": t.task_key, "result_state": resultado, "state_message": mensagem,
                        "start_time": t.start_time, "end_time": t.end_time,
                        "attempt_number": getattr(t, "attempt_number", None) or 0})

ja_registradas = {r[0] for r in spark.sql(
    f"SELECT DISTINCT tarefa FROM {TABELA} WHERE job_run_id = '{job_run_id}'").collect()}
novas = linhas_da_auditoria(job_run_id, tarefas_api, ja_registradas, propria=tarefa)
problemas = tarefas_com_problema(tarefas_api, propria=tarefa)
erro = f"tarefas sem sucesso: {', '.join(problemas)}" if problemas else None
registradas_agora = len(novas)
# O serverless repete sozinho a tarefa que falhou (inclusive esta). Se a auditoria já gravou a própria linha
# nesta execução, a repetição não grava de novo: uma linha por tarefa e por execução.
if tarefa not in ja_registradas:
    novas.append(linha(job_run_id, tarefa, t_inicio, agora_utc(), "FALHA" if problemas else "SUCESSO",
                       erro=erro, registrado_por="auditoria"))
registrar(spark, catalogo, novas)
print(f"{len(ultimas_tentativas(tarefas_api))} tarefa(s) ({len(tarefas_api)} tentativa(s)) na execução {job_run_id}"
      f" · {registradas_agora} registrada(s) agora pela auditoria")

# COMMAND ----------

display(spark.sql(f"""
    SELECT tarefa, serie_codigo, status, round(duracao_s, 1) AS duracao_s, registros_lidos, registros_gravados,
           registros_rejeitados, mensagem_erro, registrado_por
    FROM {TABELA} WHERE job_run_id = '{job_run_id}' ORDER BY inicio
"""))

# COMMAND ----------

if problemas:
    raise RuntimeError(f"Execução {job_run_id} com {erro}. Detalhes em {TABELA}.")
print(f"OK · execução {job_run_id}: todas as tarefas terminaram com sucesso")
