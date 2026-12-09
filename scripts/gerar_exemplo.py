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


def dados_ficticios() -> tuple[list[dict], list[dict], list[dict], dict]:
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
            # O último mês do exemplo está em andamento: mostra como o relatório trata o mês parcial.
            "ultima_cotacao_em": date(mes.year, mes.month, 9 if i == 35 else 28), "mes_completo": i != 35,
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
    mensal = []
    for i in range(36):
        mes = date(2023 + i // 12, i % 12 + 1, 1)
        mensal.append({"mes": mes, "ipca_mensal_pct": round(azar.uniform(0.1, 0.6), 2),
                       "ipca_12m_pct": None if i < 11 else round(azar.uniform(3.8, 5.2), 2),
                       "selic_meta_fim_mes_pct": round(13.75 - i * 0.1, 2),
                       "selic_meta_referencia": date(mes.year, mes.month, 9 if i == 35 else 28)})
    metricas = [{"serie_codigo": s, "avaliados": n, "aprovados": n - r, "rejeitados": r, "marcados_implausiveis": 0,
                 "taxa_aprovacao_pct": round((n - r) / n * 100, 2)} for s, n, r in ((1, 750, 2), (432, 1095, 0), (433, 36, 1))]
    execucao = [{"tarefa": t, "status": "SUCESSO", "inicio": datetime(2026, 12, 8, 9, i), "duracao_s": 15.0 + i,
                 "registros_lidos": 100, "registros_gravados": 100, "registros_rejeitados": 0}
                for i, t in enumerate(("setup", "extracao_dolar_venda", "bronze_dolar_venda", "silver", "gold"))]
    fontes = [{"serie_codigo": 1, "serie_nome": "dolar_venda", "de": date(2023, 1, 2), "ate": date(2025, 12, 30), "linhas": 750},
              {"serie_codigo": 432, "serie_nome": "selic_meta", "de": date(2023, 1, 1), "ate": date(2025, 12, 31), "linhas": 1095},
              {"serie_codigo": 433, "serie_nome": "ipca_mensal", "de": date(2023, 1, 1), "ate": date(2025, 12, 1), "linhas": 36}]
    revisoes = [{"serie_codigo": 1, "data_ref": date(2025, 11, 14), "valor_em_uso": 5.3121, "valor_rejeitado": "5,31x",
                 "regra_violada": "R2", "motivo_rejeicao": "valor não numérico"}]
    return dolar, juro, qualidade, {"mensal": mensal, "metricas": metricas, "execucao": execucao, "fontes": fontes,
                                    "revisoes": revisoes}


def gerar() -> str:
    dolar, juro, qualidade, extras = dados_ficticios()
    meta = {"catalogo": "lakehouse_sgs", "gerado_em": datetime(2026, 12, 8, 9, 0), "aviso": AVISO, "job_run_id": "123"}
    return gerar_html(dolar, juro, qualidade, meta, **extras)


if __name__ == "__main__":
    destino = RAIZ / "docs" / "exemplo_relatorio.html"
    destino.write_text(gerar(), encoding="utf-8")
    print(f"Gerado: {destino}")
