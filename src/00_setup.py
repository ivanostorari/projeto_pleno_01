# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do lakehouse
# MAGIC Cria (se não existirem) o catálogo, os schemas, o volume da landing, o volume persistente de checkpoints
# MAGIC do Auto Loader e o volume de relatórios. Pode rodar quantas vezes quiser.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "setup")
catalogo = dbutils.widgets.get("catalogo")

from observabilidade import agora_utc, linha, registrar  # noqa: E402

t_inicio = agora_utc()

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalogo}` COMMENT 'Lakehouse de séries do Banco Central (SGS)'")
for camada, descricao in {
    "bronze": "Dado cru, landing e estado persistente do Auto Loader",
    "silver": "Dado tipado, com contrato, chave e regras de qualidade",
    "gold": "Tabelas prontas para responder perguntas de negócio",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.{camada} COMMENT '{descricao}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.bronze.landing COMMENT 'Arquivos JSON baixados da API SGS'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.bronze.checkpoints COMMENT 'Checkpoint e schema persistente do Auto Loader'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.gold.relatorios COMMENT 'Relatório HTML gerado a partir da Gold'")

# COMMAND ----------

esquemas = {r[0] for r in spark.sql(f"SHOW SCHEMAS IN `{catalogo}`").collect()}
faltando = {"bronze", "silver", "gold"} - esquemas
if faltando:
    raise RuntimeError(f"Faltam schemas em {catalogo}: {sorted(faltando)}")
volumes_bronze = {r[1] for r in spark.sql(f"SHOW VOLUMES IN `{catalogo}`.bronze").collect()}
volumes_gold = {r[1] for r in spark.sql(f"SHOW VOLUMES IN `{catalogo}`.gold").collect()}
if not {"landing", "checkpoints"}.issubset(volumes_bronze):
    raise RuntimeError(f"Volumes bronze ausentes: {sorted({'landing', 'checkpoints'} - volumes_bronze)}")
if "relatorios" not in volumes_gold:
    raise RuntimeError(f"O volume {catalogo}.gold.relatorios não existe")
print(f"OK · {catalogo}: schemas bronze/silver/gold; volumes landing/checkpoints/relatorios")
registrar(spark, catalogo, [linha(dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa"), t_inicio,
                                  agora_utc(), "SUCESSO", lidos=0, gravados=0)])
print(f"OK · {catalogo}.silver.pipeline_execucoes pronta para a auditoria das execuções")
