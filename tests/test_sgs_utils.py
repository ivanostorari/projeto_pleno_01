from datetime import date, datetime

import pytest
import requests

from sgs_utils import (
    ErroSGS,
    baixar,
    caminho_landing,
    interpretar_series,
    janela_de_datas,
    montar_url,
    para_jsonl,
    validar,
)


class Resposta:
    def __init__(self, dados=None, status=200, json_invalido=False):
        self._dados, self.status_code, self._invalido = dados, status, json_invalido

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self):
        if self._invalido:
            raise ValueError("não é JSON")
        return self._dados


class Sessao:
    def __init__(self, respostas):
        self.respostas, self.chamadas = list(respostas), 0

    def get(self, url, timeout):
        self.chamadas += 1
        item = self.respostas.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


OK = [{"data": "01/01/2024", "valor": "0.42"}, {"data": "01/02/2024", "valor": "0.83"}]


def test_interpretar_series():
    assert interpretar_series("1:dolar_venda, 433:ipca_mensal") == {1: "dolar_venda", 433: "ipca_mensal"}


@pytest.mark.parametrize("texto", ["", "abc:x", "433", "433:nome com espaco", "433:"])
def test_interpretar_series_invalida(texto):
    with pytest.raises(ValueError):
        interpretar_series(texto)


def test_janela_de_datas():
    assert janela_de_datas(5, date(2026, 12, 4)) == (date(2021, 1, 1), date(2026, 12, 4))
    with pytest.raises(ValueError):
        janela_de_datas(0)


def test_montar_url():
    url = montar_url(433, date(2021, 1, 1), date(2026, 12, 4))
    assert url == (
        "https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados"
        "?formato=json&dataInicial=01/01/2021&dataFinal=04/12/2026"
    )


def test_validar():
    assert validar(OK, 433) == 2
    for ruim in ([], {"erro": "x"}, [{"data": "01/01/2024"}], ["texto"]):
        with pytest.raises(ErroSGS):
            validar(ruim, 433)


def test_baixar_ok():
    assert baixar(433, date(2024, 1, 1), date(2024, 12, 31), sessao=Sessao([Resposta(OK)])) == OK


def test_baixar_tenta_de_novo_e_recupera(monkeypatch):
    monkeypatch.setattr("sgs_utils.time.sleep", lambda s: None)
    sessao = Sessao([requests.ConnectionError("caiu"), Resposta(status=500), Resposta(OK)])
    assert baixar(433, date(2024, 1, 1), date(2024, 12, 31), sessao=sessao) == OK
    assert sessao.chamadas == 3


def test_baixar_desiste_com_erro_claro(monkeypatch):
    monkeypatch.setattr("sgs_utils.time.sleep", lambda s: None)
    sessao = Sessao([Resposta(json_invalido=True)] * 3)
    with pytest.raises(ErroSGS, match="falhou após 3 tentativas"):
        baixar(433, date(2024, 1, 1), date(2024, 12, 31), sessao=sessao)


def test_baixar_resposta_vazia_nao_e_sucesso(monkeypatch):
    monkeypatch.setattr("sgs_utils.time.sleep", lambda s: None)
    with pytest.raises(ErroSGS):
        baixar(433, date(2024, 1, 1), date(2024, 12, 31), sessao=Sessao([Resposta([])] * 3))


def test_para_jsonl_uma_linha_por_registro():
    texto = para_jsonl(OK)
    assert texto.count("\n") == 2 and texto.endswith("\n")


def test_caminho_landing():
    pasta, arquivo = caminho_landing("lakehouse_sgs", 433, datetime(2026, 12, 4, 10, 30, 5))
    assert pasta == "/Volumes/lakehouse_sgs/bronze/landing/sgs/serie=433"
    assert arquivo == "extracao=20261204T103005Z.jsonl"
