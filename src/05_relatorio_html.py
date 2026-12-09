# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Relatório em HTML
# MAGIC Lê as tabelas **Gold**, as métricas de qualidade e a auditoria desta execução, monta uma página HTML única e
# MAGIC a grava no volume `gold.relatorios`. Também mostra a página aqui no notebook.
# MAGIC Para baixar: **Catalog → lakehouse_sgs → gold → relatorios → relatorio.html → Download**.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "relatorio_html")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

import os

from observabilidade import agora_utc, linha, registrar
from relatorio_html import gerar_html

t_inicio = agora_utc()


def linhas(consulta: str) -> list[dict]:
    return [r.asDict() for r in spark.sql(consulta).collect()]


dolar = linhas(f"SELECT * FROM `{catalogo}`.gold.dolar_mensal")
juro = linhas(f"SELECT * FROM `{catalogo}`.gold.juro_real_anual")
qualidade = linhas(f"""
    SELECT regra, serie_codigo, linhas_violadoras, decisao
    FROM `{catalogo}`.silver.dq_resultados
    WHERE run_id = (SELECT run_id FROM `{catalogo}`.silver.dq_resultados ORDER BY executado_em DESC LIMIT 1)
    ORDER BY regra, serie_codigo
""")

mensal = linhas(f"SELECT * FROM `{catalogo}`.gold.selic_ipca_mensal")
metricas = linhas(f"""
    SELECT serie_codigo, avaliados, aprovados, rejeitados, marcados_implausiveis, taxa_aprovacao_pct
    FROM `{catalogo}`.silver.dq_metricas
    WHERE run_id = (SELECT run_id FROM `{catalogo}`.silver.dq_metricas ORDER BY executado_em DESC LIMIT 1)
""")
job_run_id = dbutils.widgets.get("job_run_id")
execucao = linhas(f"""
    SELECT tarefa, status, inicio, duracao_s, registros_lidos, registros_gravados, registros_rejeitados
    FROM `{catalogo}`.silver.pipeline_execucoes WHERE job_run_id = '{job_run_id}'
""") if job_run_id.isdigit() else []
revisoes = linhas(f"SELECT * FROM `{catalogo}`.silver.sgs_revisoes_rejeitadas")
fontes = linhas(f"""
    SELECT serie_codigo, first(serie_nome) AS serie_nome, min(data_ref) AS de, max(data_ref) AS ate, count(*) AS linhas
    FROM `{catalogo}`.silver.sgs_valores GROUP BY serie_codigo
""")

if not dolar or not juro or not mensal:
    raise ValueError("As tabelas Gold estão vazias: rode antes a tarefa `gold`.")

# COMMAND ----------

html = gerar_html(dolar, juro, qualidade, {"catalogo": catalogo, "gerado_em": agora_utc(), "job_run_id": job_run_id},
                  mensal=mensal, metricas=metricas, execucao=execucao, fontes=fontes, revisoes=revisoes)

pasta = f"/Volumes/{catalogo}/gold/relatorios"
os.makedirs(pasta, exist_ok=True)
caminho = f"{pasta}/relatorio.html"
with open(caminho, "w", encoding="utf-8") as arquivo:
    arquivo.write(html)

# Conferência: o arquivo gravado é o que foi gerado.
with open(caminho, encoding="utf-8") as arquivo:
    if arquivo.read() != html:
        raise ValueError(f"O arquivo {caminho} não confere com o HTML gerado")
print(f"OK · {caminho} ({len(html):,} caracteres) · {len(dolar)} meses de dólar, {len(juro)} anos de juro real")
registrar(spark, catalogo, [linha(dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa"), t_inicio,
                                  agora_utc(), "SUCESSO", lidos=len(dolar) + len(juro) + len(qualidade), gravados=1)])

# COMMAND ----------

displayHTML(html)
