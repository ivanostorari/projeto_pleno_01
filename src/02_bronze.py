# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze incremental (Auto Loader)
# MAGIC Um notebook para todas as séries. O Auto Loader acompanha a landing usando checkpoint persistente:
# MAGIC na primeira execução lê os arquivos existentes; nas próximas, processa somente arquivos novos.
# MAGIC A Bronze é append-only. Não há overwrite da tabela nem evolução automática do schema.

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
job_run_id = dbutils.widgets.get("job_run_id")
tarefa = dbutils.widgets.get("tarefa")
t_inicio = agora_utc()

landing = f"/Volumes/{catalogo}/bronze/landing/sgs/serie={codigo}/"
tabela = f"`{catalogo}`.bronze.sgs_{nome}"
raiz_estado = f"/Volumes/{catalogo}/bronze/checkpoints/sgs/serie={codigo}"
checkpoint = f"{raiz_estado}/checkpoint"
schema_location = f"{raiz_estado}/schema"

# Schema explícito: alterações inesperadas na API não são aceitas silenciosamente.
esquema = StructType([
    StructField("data", StringType()),
    StructField("valor", StringType()),
    StructField("datafim", StringType()),
])

# COMMAND ----------

# O Auto Loader mantém o estado dos arquivos processados no checkpoint.
# availableNow processa os arquivos pendentes e encerra a tarefa (adequado para Jobs agendados).
metricas_lotes = []

def gravar_lote(lote, batch_id):
    quantidade = lote.count()
    if quantidade:
        (
            lote
            .withColumn("serie_codigo", F.lit(codigo))
            .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
            .withColumn("_extracao_ts", F.expr(EXPR_EXTRACAO_TS))
            .withColumn("_ingestao_ts", F.current_timestamp())
            .write
            .format("delta")
            # Evita duplicação se o microbatch for repetido após falha entre o write e o commit do checkpoint.
            # Se o checkpoint for reconstruído do zero, incrementar a versão v1 deste txnAppId.
            .option("txnAppId", f"sgs-bronze-{codigo}-v1")
            .option("txnVersion", batch_id)
            .mode("append")
            .saveAsTable(tabela)
        )
    metricas_lotes.append({"batch_id": batch_id, "linhas": quantidade})

bronze_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "none")
    .schema(esquema)
    .load(landing)
)

consulta = (
    bronze_stream.writeStream
    .foreachBatch(gravar_lote)
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

n_lidos = sum(item["linhas"] for item in metricas_lotes)
n_gravados = n_lidos

spark.sql(
    f"COMMENT ON TABLE {tabela} IS "
    f"'Bronze incremental da série SGS {codigo} ({nome}): dado cru da landing, tudo texto; Auto Loader com checkpoint'"
)

print(
    f"OK · {tabela}: {n_gravados} linha(s) nova(s) em "
    f"{len(metricas_lotes)} microbatch(es); arquivos futuros serão lidos pelo checkpoint."
)
registrar(
    spark,
    catalogo,
    [linha(job_run_id, tarefa, t_inicio, agora_utc(), "SUCESSO",
           serie_codigo=codigo, lidos=n_lidos, gravados=n_gravados)]
)
