"""Auditoria das execuções: mensagens sem segredo, status da API de Jobs e linhas que a auditoria completa."""
from datetime import datetime

import pytest

from observabilidade import (
    COLUNAS,
    linha,
    linhas_da_auditoria,
    mensagem_segura,
    status_da_api,
    tarefas_com_problema,
    ultimas_tentativas,
)

TOKEN_FALSO = "dapi" + "0" * 24          # montado em tempo de execução: nenhum scanner confunde com token real


def test_mensagem_de_erro_sem_segredo_nem_email_e_curta():
    texto = (f"Falhou para fulano@empresa.com em /Users/fulano@empresa.com/.bundle com token {TOKEN_FALSO} "
             "e password=abc123")
    limpo = mensagem_segura(texto)
    assert "fulano" not in limpo and TOKEN_FALSO not in limpo and "abc123" not in limpo
    assert "<email>" in limpo and "/Users/<usuario>" in limpo
    assert mensagem_segura(f"chave {TOKEN_FALSO} vazou") == "chave <token> vazou"
    assert len(mensagem_segura("x" * 2000)) == 500
    assert mensagem_segura(None) is None and mensagem_segura("") is None


def test_status_da_api_de_jobs():
    assert status_da_api("SUCCESS") == "SUCESSO"
    assert status_da_api("FAILED") == "FALHA" and status_da_api("TIMEDOUT") == "FALHA"
    assert status_da_api("UPSTREAM_FAILED") == "PULADA" and status_da_api("CANCELED") == "CANCELADA"
    assert status_da_api(None) == "FALHA"          # estado desconhecido nunca vira sucesso


def test_linha_calcula_duracao_e_tem_todas_as_colunas():
    ini, fim = datetime(2026, 12, 9, 15, 0, 0), datetime(2026, 12, 9, 15, 0, 31)
    r = linha("123", "silver", ini, fim, "SUCESSO", lidos=10, gravados=8, rejeitados=2)
    assert len(r) == len(COLUNAS.split(","))
    assert r[5] == 31.0 and r[6] == "SUCESSO" and r[7:10] == (10, 8, 2)
    with pytest.raises(ValueError):
        linha("123", "silver", ini, fim, "OK")


API = [
    {"task_key": "setup", "result_state": "SUCCESS", "start_time": 1_700_000_000_000, "end_time": 1_700_000_010_000},
    {"task_key": "extracao_ipca_mensal", "result_state": "FAILED",
     "state_message": "ErroSGS: Série 433: falhou após 3 tentativas", "start_time": 1_700_000_010_000,
     "end_time": 1_700_000_040_000},
    {"task_key": "silver", "result_state": "UPSTREAM_FAILED"},
    {"task_key": "auditoria", "result_state": None},
]


def test_auditoria_completa_so_quem_nao_se_registrou_e_aponta_problemas():
    novas = linhas_da_auditoria("123", API, ja_registradas={"setup", "extracao_ipca_mensal"}, propria="auditoria")
    assert [(r[1], r[6], r[11]) for r in novas] == [("silver", "PULADA", "auditoria")]
    so_api = linhas_da_auditoria("123", API, ja_registradas=set(), propria="auditoria")
    falha = next(r for r in so_api if r[1] == "extracao_ipca_mensal")
    assert falha[6] == "FALHA" and "falhou após 3 tentativas" in falha[10] and falha[5] == 30.0
    assert tarefas_com_problema(API, propria="auditoria") == ["extracao_ipca_mensal", "silver"]


def tentativa(chave, n, estado, inicio, fim, msg=None):
    return {"task_key": chave, "attempt_number": n, "result_state": estado, "state_message": msg,
            "start_time": inicio, "end_time": fim}


def test_falha_seguida_de_sucesso_na_retentativa_nao_deixa_o_job_vermelho():
    api = [tentativa("extracao_dolar_venda", 0, "FAILED", 1_000, 2_000, "timeout"),
           tentativa("extracao_dolar_venda", 1, "SUCCESS", 3_000, 9_000),
           tentativa("silver", 0, "SUCCESS", 10_000, 20_000)]
    assert tarefas_com_problema(api, propria="auditoria") == []
    ultimas = {t["task_key"]: t for t in ultimas_tentativas(api)}
    assert ultimas["extracao_dolar_venda"]["result_state"] == "SUCCESS"
    assert ultimas["extracao_dolar_venda"]["tentativas"] == 2
    assert ultimas["extracao_dolar_venda"]["start_time"] == 1_000          # duração conta desde a 1ª tentativa


def test_tres_tentativas_com_falha_viram_uma_linha_e_um_nome_so():
    """Caso real da execução de teste de falha: o Databricks repetiu cada extração 3 vezes."""
    api = [tentativa("extracao_ipca_mensal", n, "FAILED", 1_000 * (n + 1), 1_000 * (n + 1) + 500, "Workload failed")
           for n in range(3)] + [tentativa("silver", 0, "UPSTREAM_FAILED", None, None)]
    novas = linhas_da_auditoria("9", api, ja_registradas=set(), propria="auditoria")
    assert [(r[1], r[6]) for r in novas] == [("extracao_ipca_mensal", "FALHA"), ("silver", "PULADA")]
    assert novas[0][10] == "3 tentativas; a última: Workload failed"
    assert novas[0][5] == 2.5                                              # de 1,0 s (1ª) a 3,5 s (última)
    assert tarefas_com_problema(api, propria="auditoria") == ["extracao_ipca_mensal", "silver"]  # sem repetir nome
