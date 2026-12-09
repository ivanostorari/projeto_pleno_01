# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Relatório em HTML
# MAGIC Lê as tabelas **Gold** (e o resultado das regras de qualidade da Silver), monta uma página HTML única e
# MAGIC a grava no volume `gold.relatorios`. Também mostra a página aqui no notebook.
# MAGIC Para baixar: **Catalog → lakehouse_sgs → gold → relatorios → relatorio.html → Download**.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "relatorio_html")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

import os
from datetime import datetime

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

if not dolar or not juro:
    raise ValueError("As tabelas Gold estão vazias: rode antes a tarefa `gold`.")

# COMMAND ----------

html = gerar_html(dolar, juro, qualidade, {"catalogo": catalogo, "gerado_em": datetime.now()})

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
