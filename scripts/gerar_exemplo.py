"""Gera docs/exemplo_relatorio.html com DADOS FICTÍCIOS (mesma página que o Job gera com os dados reais).

Serve para ver o resultado sem rodar o Databricks. Determinístico: rodar duas vezes gera o mesmo arquivo.
Uso: python scripts/gerar_exemplo.py
"""

from __future__ import annotations

import random
import sys
from datetime import date, datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ / "src"))

from relatorio_html import gerar_html  # noqa: E402

AVISO = "EXEMPLO COM DADOS FICTÍCIOS: gerado só para mostrar o layout. O relatório real é criado pelo Job do Databricks."


def dados_ficticios() -> tuple[list[dict], list[dict], list[dict]]:
    azar = random.Random(2026)
    dolar, fechamento = [], 5.0
    for i in range(36):
        mes = date(2023 + i // 12, i % 12 + 1, 1)
        anterior = fechamento
        fechamento = max(4.4, min(6.6, fechamento + azar.uniform(-0.28, 0.28) + 0.05 * (5.4 - fechamento)))
        media = (fechamento + anterior) / 2
        dolar.append({
            "mes": mes, "n_cotacoes": azar.randint(19, 22), "media": media, "minimo": min(fechamento, anterior) - 0.05,
            "maximo": max(fechamento, anterior) + 0.05, "fechamento": fechamento,
            "variacao_pct_fechamento_mes": None if i == 0 else round((fechamento / anterior - 1) * 100, 2),
        })
    juro = []
    for ano, meses in ((2023, 12), (2024, 12), (2025, 12), (2026, 10)):
        ipca = round(azar.uniform(3.8, 5.6), 2) if meses == 12 else round(azar.uniform(3.0, 4.2), 2)
        selic = round(azar.uniform(10.0, 14.0), 2)
        selic_periodo = round(((1 + selic / 100) ** (meses / 12) - 1) * 100, 2)
        juro.append({
            "ano": ano, "meses_ipca": meses, "dias_selic": 365, "dias_selic_periodo": 30 * meses,
            "periodo_inicio": date(ano, 1, 1), "periodo_fim": date(ano, meses, 28),
            "ipca_acumulado_pct": ipca, "selic_acumulada_periodo_pct": selic_periodo,
            "juro_real_pct": round(((1 + selic_periodo / 100) / (1 + ipca / 100) - 1) * 100, 2),
            "selic_meta_media_pct": selic, "selic_meta_fim_pct": selic,
            "juro_real_aprox_pct": round(((1 + selic / 100) / (1 + ipca / 100) - 1) * 100, 2), "ano_completo": meses == 12,
        })
    decisao = {"R1": "saem da Silver", "R2": "saem da Silver", "R3": "saem da Silver",
               "R4": "ficam com marca dq_valor_plausivel = false", "R5": "o Job falha"}
    nomes = {"R1": "R1 chave sem nulo: data_ref válida", "R2": "R2 valor numérico",
             "R3": "R3 data_ref não está no futuro", "R4": "R4 valor no intervalo plausível",
             "R5": "R5 chave sem repetição"}
    qualidade = [{"regra": nomes[r], "serie_codigo": 0 if r == "R5" else s, "linhas_violadoras": 0, "decisao": decisao[r]}
                 for r in nomes for s in ((0,) if r == "R5" else (1, 432, 433))]
    return dolar, juro, qualidade


def gerar() -> str:
    dolar, juro, qualidade = dados_ficticios()
    meta = {"catalogo": "lakehouse_sgs", "gerado_em": datetime(2026, 12, 8, 9, 0), "aviso": AVISO}
    return gerar_html(dolar, juro, qualidade, meta)


if __name__ == "__main__":
    destino = RAIZ / "docs" / "exemplo_relatorio.html"
    destino.write_text(gerar(), encoding="utf-8")
    print(f"Gerado: {destino}")
