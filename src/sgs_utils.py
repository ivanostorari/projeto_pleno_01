"""Funções puras (sem Spark) usadas pelos notebooks. Ficam fora dos notebooks para serem testadas
no computador, com dados inventados, sem precisar do Databricks.

Fonte: API SGS do Banco Central do Brasil (série temporal, sem chave de acesso).
"""

from __future__ import annotations

import json
import time
from datetime import date, datetime

import requests

URL_BASE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"


class ErroSGS(Exception):
    """A API não respondeu como esperado (erro de rede, resposta vazia ou fora do formato)."""


def interpretar_series(texto: str) -> dict[int, str]:
    """'1:dolar_venda,433:ipca_mensal' -> {1: 'dolar_venda', 433: 'ipca_mensal'}."""
    series = {}
    for item in texto.split(","):
        codigo, _, nome = item.strip().partition(":")
        if not codigo.strip().isdigit() or not nome.strip().isidentifier():
            raise ValueError(f"Série inválida: {item!r}. Use o formato código:nome, ex.: 433:ipca_mensal")
        series[int(codigo)] = nome.strip()
    if not series:
        raise ValueError("Nenhuma série informada")
    return series


def janela_de_datas(anos: int, hoje: date | None = None) -> tuple[date, date]:
    """Do dia 1º de janeiro de (ano atual - anos) até hoje."""
    hoje = hoje or date.today()
    if anos < 1:
        raise ValueError("anos_historico precisa ser pelo menos 1")
    return date(hoje.year - anos, 1, 1), hoje


def montar_url(codigo: int, inicio: date, fim: date) -> str:
    return (
        URL_BASE.format(codigo=codigo)
        + f"?formato=json&dataInicial={inicio:%d/%m/%Y}&dataFinal={fim:%d/%m/%Y}"
    )


def validar(registros, codigo: int) -> int:
    """Confere o formato ([{'data': 'dd/mm/aaaa', 'valor': '...'}, ...]) e devolve quantos registros vieram."""
    if not isinstance(registros, list):
        raise ErroSGS(f"Série {codigo}: a API devolveu {type(registros).__name__} em vez de uma lista")
    if not registros:
        raise ErroSGS(f"Série {codigo}: a API devolveu 0 registros para o período pedido")
    for registro in registros:
        if not isinstance(registro, dict) or "data" not in registro or "valor" not in registro:
            raise ErroSGS(f"Série {codigo}: registro fora do formato (faltam 'data' e/ou 'valor')")
    return len(registros)


def baixar(codigo: int, inicio: date, fim: date, tentativas: int = 3, espera: float = 2.0,
           sessao=None) -> list[dict]:
    """Baixa a série. Tenta de novo em erro de rede ou resposta que não é JSON."""
    url = montar_url(codigo, inicio, fim)
    ultimo_erro = None
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = (sessao or requests).get(url, timeout=60)
            resposta.raise_for_status()
            registros = resposta.json()
            validar(registros, codigo)
            return registros
        except (requests.RequestException, ValueError, ErroSGS) as erro:
            ultimo_erro = erro
            if tentativa < tentativas:
                time.sleep(espera * tentativa)
    raise ErroSGS(f"Série {codigo}: falhou após {tentativas} tentativas ({type(ultimo_erro).__name__})")


def para_jsonl(registros: list[dict]) -> str:
    """Um registro por linha, exatamente como a API devolveu (a landing guarda o dado cru)."""
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in registros)


def caminho_landing(catalogo: str, codigo: int, agora: datetime) -> tuple[str, str]:
    """(pasta, arquivo) da landing. A pasta sai do código da série: ninguém a escolhe à mão."""
    return (
        f"/Volumes/{catalogo}/bronze/landing/sgs/serie={codigo}",
        f"extracao={agora:%Y%m%dT%H%M%SZ}.jsonl",
    )
