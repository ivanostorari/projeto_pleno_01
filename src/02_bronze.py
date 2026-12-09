# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze (parametrizada)
# MAGIC Um notebook só para todas as séries. A **landing** (pasta do volume) e a **tabela** saem de `serie_codigo`
# MAGIC e `serie_nome`: ninguém escolhe à mão. A bronze guarda o dado como a API entregou (tudo texto), mais
# MAGIC a origem do arquivo, a hora da extração (lida do nome do arquivo) e a hora da ingestão. Reescreve a tabela inteira a partir da landing.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("serie_codigo", "433")
dbutils.widgets.text("serie_nome", "ipca_mensal")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "bronze")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from observabilidade import agora_utc, linha, registrar
from sgs_sql import EXPR_EXTRACAO_TS

catalogo = dbutils.widgets.get("catalogo")
codigo = int(dbutils.widgets.get("serie_codigo"))
nome = dbutils.widgets.get("serie_nome")
t_inicio = agora_utc()

landing = f"/Volumes/{catalogo}/bronze/landing/sgs/serie={codigo}/"
tabela = f"`{catalogo}`.bronze.sgs_{nome}"

# Schema explícito: se a API mudar o formato, a bronze não "inventa" colunas.
esquema = StructType([
    StructField("data", StringType()),
    StructField("valor", StringType()),
    StructField("datafim", StringType()),
])

# COMMAND ----------

bronze = (
    spark.read.schema(esquema).json(landing)
    .withColumn("serie_codigo", F.lit(codigo))
    .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("_extracao_ts", F.expr(EXPR_EXTRACAO_TS))
    .withColumn("_ingestao_ts", F.current_timestamp())
)
bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)
spark.sql(f"COMMENT ON TABLE {tabela} IS 'Bronze da série SGS {codigo} ({nome}): dado cru da landing, tudo texto'")

# COMMAND ----------

# Conferência: a bronze tem que ter exatamente as linhas dos arquivos da landing.
n_landing = spark.read.text(landing).filter("trim(value) <> ''").count()
n_bronze = spark.table(tabela).count()
if n_bronze != n_landing:
    raise ValueError(f"{tabela}: a landing tem {n_landing} linhas e a bronze {n_bronze}")
n_arquivos = spark.table(tabela).select("_arquivo_origem").distinct().count()
print(f"OK · {tabela}: {n_bronze} linhas = landing ({n_arquivos} arquivo(s))")
registrar(spark, catalogo, [linha(dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa"), t_inicio,
                                  agora_utc(), "SUCESSO", serie_codigo=codigo, lidos=n_landing, gravados=n_bronze)])
