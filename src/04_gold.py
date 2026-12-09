# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC Duas tabelas, cada uma responde a uma pergunta, e cada uma é **conferida contra a Silver** (a soma tem que bater).
# MAGIC 1. `gold.dolar_mensal`: **como o dólar variou mês a mês?**
# MAGIC 2. `gold.juro_real_anual`: **a Selic ganhou da inflação em cada ano?**
# MAGIC
# MAGIC Só entram linhas com `dq_valor_plausivel = true`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
catalogo = dbutils.widgets.get("catalogo")
S = f"`{catalogo}`.silver.sgs_valores"


# COMMAND ----------

# MAGIC %md ### Tabela 1: como o dólar variou mês a mês?

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalogo}`.gold.dolar_mensal
COMMENT 'Pergunta: como o dólar (venda, R$) variou mês a mês? Uma linha por mês, a partir da Silver (série 1).'
AS
WITH mensal AS (
  SELECT date_trunc('MONTH', data_ref) AS mes,
         count(*)                      AS n_cotacoes,
         avg(valor)                    AS media,
         min(valor)                    AS minimo,
         max(valor)                    AS maximo,
         max_by(valor, data_ref)       AS fechamento
  FROM {S}
  WHERE serie_codigo = 1 AND dq_valor_plausivel
  GROUP BY date_trunc('MONTH', data_ref)
)
SELECT CAST(mes AS DATE) AS mes, n_cotacoes,
       CAST(media AS DECIMAL(18,4)) AS media, minimo, maximo, fechamento,
       CAST(round((fechamento / lag(fechamento) OVER (ORDER BY mes) - 1) * 100, 2) AS DECIMAL(10,2))
         AS variacao_pct_fechamento_mes
FROM mensal
""")

# COMMAND ----------

# MAGIC %md ### Tabela 2: a Selic ganhou da inflação em cada ano?

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalogo}`.gold.juro_real_anual
COMMENT 'Pergunta: a Selic ganhou da inflação em cada ano? Uma linha por ano (IPCA acumulado x meta Selic média). Anos com menos de 12 meses de IPCA são parciais (ano_completo = false).'
AS
WITH ipca AS (
  SELECT year(data_ref) AS ano, count(*) AS meses_ipca,
         (exp(sum(ln(1 + valor / 100))) - 1) * 100 AS ipca_acumulado_pct
  FROM {S} WHERE serie_codigo = 433 AND dq_valor_plausivel GROUP BY year(data_ref)
), selic AS (
  SELECT year(data_ref) AS ano, count(*) AS dias_selic,
         avg(valor) AS selic_meta_media_pct, max_by(valor, data_ref) AS selic_meta_fim_pct
  FROM {S} WHERE serie_codigo = 432 AND dq_valor_plausivel GROUP BY year(data_ref)
)
SELECT coalesce(i.ano, s.ano) AS ano,
       coalesce(i.meses_ipca, 0) AS meses_ipca,
       coalesce(s.dias_selic, 0) AS dias_selic,
       CAST(i.ipca_acumulado_pct AS DECIMAL(10,2)) AS ipca_acumulado_pct,
       CAST(s.selic_meta_media_pct AS DECIMAL(10,2)) AS selic_meta_media_pct,
       s.selic_meta_fim_pct,
       CAST(((1 + s.selic_meta_media_pct / 100) / (1 + i.ipca_acumulado_pct / 100) - 1) * 100 AS DECIMAL(10,2))
         AS juro_real_aprox_pct,
       coalesce(i.meses_ipca, 0) = 12 AS ano_completo
FROM ipca i FULL OUTER JOIN selic s ON i.ano = s.ano
""")

# COMMAND ----------

# Conferência da soma contra a Silver: nada se perde nem se repete na Gold.
def contar_silver(codigo: int) -> int:
    return spark.sql(f"SELECT count(*) FROM {S} WHERE serie_codigo = {codigo} AND dq_valor_plausivel").collect()[0][0]

def somar_gold(sql: str) -> int:
    return int(spark.sql(sql).collect()[0][0] or 0)

conferencias = {
    "dolar_mensal.n_cotacoes = silver (série 1)": (
        somar_gold(f"SELECT sum(n_cotacoes) FROM `{catalogo}`.gold.dolar_mensal"), contar_silver(1)),
    "juro_real_anual.meses_ipca = silver (série 433)": (
        somar_gold(f"SELECT sum(meses_ipca) FROM `{catalogo}`.gold.juro_real_anual"), contar_silver(433)),
    "juro_real_anual.dias_selic = silver (série 432)": (
        somar_gold(f"SELECT sum(dias_selic) FROM `{catalogo}`.gold.juro_real_anual"), contar_silver(432)),
}
erros = []
for nome, (gold, silver) in conferencias.items():
    print(f"{'OK  ' if gold == silver else 'ERRO'} {nome}: gold {gold} · silver {silver}")
    if gold != silver:
        erros.append(nome)
if erros:
    raise ValueError(f"A Gold não bate com a Silver: {erros}")

# COMMAND ----------

display(spark.table(f"`{catalogo}`.gold.dolar_mensal").orderBy("mes", ascending=False).limit(12))
display(spark.table(f"`{catalogo}`.gold.juro_real_anual").orderBy("ano", ascending=False))
