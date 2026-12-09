# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do lakehouse
# MAGIC Cria (se não existirem) o catálogo, os schemas `bronze`, `silver` e `gold`, o volume `landing` (bronze) e o volume `relatorios` (gold).
# MAGIC Pode rodar quantas vezes quiser: tudo é `IF NOT EXISTS`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalogo}` COMMENT 'Lakehouse de séries do Banco Central (SGS)'")
for camada, descricao in {
    "bronze": "Dado cru, do jeito que a API entregou, mais a landing (volume de arquivos)",
    "silver": "Dado tipado, com contrato, chave e regras de qualidade",
    "gold": "Tabelas prontas para responder perguntas de negócio",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.{camada} COMMENT '{descricao}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.bronze.landing COMMENT 'Arquivos JSON baixados da API SGS'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.gold.relatorios COMMENT 'Relatório HTML gerado a partir da Gold'")

# COMMAND ----------

# Conferência: o que o resto do pipeline espera existir
esquemas = {r[0] for r in spark.sql(f"SHOW SCHEMAS IN `{catalogo}`").collect()}
faltando = {"bronze", "silver", "gold"} - esquemas
if faltando:
    raise RuntimeError(f"Faltam schemas em {catalogo}: {sorted(faltando)}")
volumes = [r[1] for r in spark.sql(f"SHOW VOLUMES IN `{catalogo}`.bronze").collect()]
if "landing" not in volumes:
    raise RuntimeError(f"O volume {catalogo}.bronze.landing não existe")
volumes_gold = [r[1] for r in spark.sql(f"SHOW VOLUMES IN `{catalogo}`.gold").collect()]
if "relatorios" not in volumes_gold:
    raise RuntimeError(f"O volume {catalogo}.gold.relatorios não existe")
print(f"OK · {catalogo}: schemas bronze/silver/gold, volume bronze.landing e volume gold.relatorios")
