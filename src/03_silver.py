# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC **Grão:** uma linha por série e por data (`serie_codigo` + `data_ref`).
# MAGIC **Chave:** `(serie_codigo, data_ref)`. **Versão:** a API não informa data de atualização; a versão é o
# MAGIC **hash do valor** (`hash_valor`). O `MERGE` só atualiza quando o valor mudou, então rodar de novo mexe em 0 linhas.
# MAGIC
# MAGIC **Escopo:** entram as séries listadas em `series`, no período extraído para a landing.
# MAGIC Linhas sem data válida, sem valor numérico ou com data no futuro **saem** da Silver e vão para
# MAGIC `silver.sgs_rejeitados` com o valor original, a regra violada e o motivo (nada é descartado em silêncio);
# MAGIC valor fora do intervalo plausível **fica, com marca**; chave repetida depois da deduplicação **derruba o Job**.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("series", "1:dolar_venda,432:selic_meta,433:ipca_mensal")

# COMMAND ----------

import uuid
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F
from sgs_sql import EXPR_DATA, EXPR_VALOR
from sgs_utils import interpretar_series
from silver_regras import (
    COMENTARIO_REJEITADOS,
    DDL_REJEITADOS,
    EXPR_MOTIVO,
    EXPR_REGRA_VIOLADA,
    MERGE_REJEITADOS,
)

catalogo = dbutils.widgets.get("catalogo")
series = interpretar_series(dbutils.widgets.get("series"))
run_id = str(uuid.uuid4())

SILVER = f"`{catalogo}`.silver.sgs_valores"
DQ = f"`{catalogo}`.silver.dq_resultados"
REJEITADOS = f"`{catalogo}`.silver.sgs_rejeitados"

# Intervalos plausíveis por série. OLHE O DADO ANTES DE FIXAR (célula de perfil abaixo):
# são limites largos, para pegar só o que é impossível (ex.: dólar a R$ 0 ou Selic de 900% a.a.).
PLAUSIVEL = {
    1: (0.5, 20.0),     # dólar venda (R$ por US$)
    432: (0.0, 50.0),   # meta Selic (% a.a.)
    433: (-5.0, 10.0),  # IPCA mensal (%)
}

# Toda série pedida precisa ter intervalo plausível definido (senão a regra R4 não tem como medir).
sem_limite = sorted(set(series) - set(PLAUSIVEL))
if sem_limite:
    raise ValueError(f"Defina o intervalo plausível em PLAUSIVEL para a(s) série(s): {sem_limite}")

# COMMAND ----------

# MAGIC %md ## Contrato da tabela (schema explícito, colunas comentadas)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  serie_codigo        INT           NOT NULL COMMENT 'Código da série no SGS (1 = dólar venda, 432 = meta Selic, 433 = IPCA mensal)',
  serie_nome          STRING        NOT NULL COMMENT 'Nome legível da série',
  data_ref            DATE          NOT NULL COMMENT 'Data a que o valor se refere (na série mensal, o dia 1º do mês)',
  valor               DECIMAL(18,6) NOT NULL COMMENT 'Valor da série (dólar em R$; Selic e IPCA em %)',
  dq_valor_plausivel  BOOLEAN       NOT NULL COMMENT 'false se o valor está fora do intervalo plausível da série',
  hash_valor          STRING        NOT NULL COMMENT 'sha256 do valor: é a versão do registro (a API não informa data de atualização)',
  atualizado_em       TIMESTAMP     NOT NULL COMMENT 'Quando a linha foi inserida ou teve o valor alterado'
)
USING DELTA
COMMENT 'Silver SGS. Grão: uma linha por série e data. Chave: (serie_codigo, data_ref). Versão: hash_valor.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DQ} (
  run_id            STRING    COMMENT 'Identifica a execução do notebook',
  executado_em      TIMESTAMP COMMENT 'Quando a regra foi medida',
  regra             STRING    COMMENT 'Nome da regra de qualidade',
  serie_codigo      INT       COMMENT 'Série medida',
  linhas_violadoras BIGINT    COMMENT 'Quantas linhas violam a regra',
  decisao           STRING    COMMENT 'O que o notebook faz com elas'
) USING DELTA COMMENT 'Resultado de cada regra de data quality da Silver, por execução'
""")
spark.sql(DDL_REJEITADOS.format(tabela=REJEITADOS, comentario=COMENTARIO_REJEITADOS))

# COMMAND ----------

# MAGIC %md ## Leitura da bronze e tipagem (conversão que falha vira NULL e é contada, não escondida)

# COMMAND ----------

def tipada(codigo: int, nome: str):
    bronze = spark.table(f"`{catalogo}`.bronze.sgs_{nome}")
    return bronze.select(
        F.lit(codigo).alias("serie_codigo"),
        F.lit(nome).alias("serie_nome"),
        F.expr(EXPR_DATA).alias("data_ref"),
        F.expr(EXPR_VALOR).alias("valor"),
        F.col("data").alias("data_original"),
        F.col("valor").alias("valor_original"),
        F.col("_arquivo_origem"),
        F.col("_extracao_ts"),
    )

bruto = None
for cod, nom in series.items():
    parte = tipada(cod, nom)
    bruto = parte if bruto is None else bruto.unionByName(parte)

n_bronze = bruto.count()
print(f"Bronze: {n_bronze} linhas em {len(series)} série(s)")

# COMMAND ----------

# MAGIC %md ## Perfil do dado (olhe antes de confiar nos intervalos plausíveis)

# COMMAND ----------

display(
    bruto.groupBy("serie_codigo", "serie_nome")
    .agg(F.count("*").alias("linhas"), F.min("data_ref").alias("de"), F.max("data_ref").alias("ate"),
         F.min("valor").alias("valor_min"), F.max("valor").alias("valor_max"))
    .orderBy("serie_codigo")
)

# COMMAND ----------

# MAGIC %md ## Regras de data quality (cada uma mostra quantas linhas viola e o que acontece com elas)

# COMMAND ----------

def medir(df, regra: str, condicao_violacao, decisao: str) -> int:
    """Conta violações por série, mostra e registra em silver.dq_resultados. Devolve o total."""
    por_serie = df.filter(condicao_violacao).groupBy("serie_codigo").count().collect()
    contagem = {r["serie_codigo"]: r["count"] for r in por_serie}
    agora = datetime.now()
    linhas = [(run_id, agora, regra, cod, int(contagem.get(cod, 0)), decisao) for cod in series]
    spark.createDataFrame(
        linhas,
        "run_id string, executado_em timestamp, regra string, serie_codigo int, linhas_violadoras bigint, decisao string",
    ).write.mode("append").saveAsTable(DQ)
    total = sum(contagem.values())
    print(f"{regra}: {total} linha(s) violam -> {decisao}")
    return total

limites = F.create_map(*[x for cod, (lo, hi) in PLAUSIVEL.items() for x in (F.lit(cod), F.array(F.lit(lo), F.lit(hi)))])
intervalo = limites[F.col("serie_codigo")]
fora_do_intervalo = F.col("valor").isNotNull() & (
    (F.col("valor") < intervalo[0]) | (F.col("valor") > intervalo[1])
)

# R1: chave sem nulo (data inválida ou ausente)
r1 = medir(bruto, "R1 chave sem nulo: data_ref válida", F.col("data_ref").isNull(), "saem da Silver")
# R2: valor numérico
r2 = medir(bruto, "R2 valor numérico", F.col("valor").isNull(), "saem da Silver")
# R3: data não está no futuro
r3 = medir(bruto, "R3 data_ref não está no futuro", F.col("data_ref") > F.current_date(), "saem da Silver")
# R4: valor dentro do intervalo plausível
r4 = medir(bruto, "R4 valor no intervalo plausível", fora_do_intervalo, "ficam com marca dq_valor_plausivel = false")

# COMMAND ----------

# MAGIC %md ## Escopo: o que entra na Silver (com contagem de linhas) e deduplicação

# COMMAND ----------

# Cada linha recebe a primeira regra que viola (ordem em silver_regras.REGRAS_DE_REJEICAO) ou NULL se passa.
classificado = bruto.withColumn("regra_violada", F.expr(EXPR_REGRA_VIOLADA)).withColumn(
    "motivo_rejeicao", F.expr(EXPR_MOTIVO)
)
rejeitadas = classificado.filter(F.col("regra_violada").isNotNull())
validas = classificado.filter(F.col("regra_violada").isNull()).drop("regra_violada", "motivo_rejeicao")
n_validas = validas.count()
n_rejeitadas = rejeitadas.count()

# A mesma série pode ter sido extraída mais de uma vez (a landing guarda todas as extrações):
# fica a linha da extração mais recente de cada (série, data). A hora da extração vem do nome do arquivo
# da landing; a hora da ingestão não serve, porque é igual para todas as linhas de uma mesma escrita da bronze.
sem_hora = validas.filter(F.col("_extracao_ts").isNull()).count()
if sem_hora:
    raise ValueError(f"{sem_hora} linha(s) da bronze sem hora de extração (nome do arquivo fora do padrão)")
janela = Window.partitionBy("serie_codigo", "data_ref").orderBy(F.col("_extracao_ts").desc())
dedup = validas.withColumn("_ordem", F.row_number().over(janela)).filter("_ordem = 1").drop("_ordem")
n_dedup = dedup.count()

staging = dedup.select(
    "serie_codigo", "serie_nome", "data_ref", "valor",
    (~fora_do_intervalo).alias("dq_valor_plausivel"),
    F.sha2(F.col("valor").cast("string"), 256).alias("hash_valor"),
    F.current_timestamp().alias("atualizado_em"),
)

print(f"Escopo: {n_bronze} linhas na bronze")
print(f"  - {n_rejeitadas} saem por regra de qualidade (gravadas em {REJEITADOS})")
print(f"  - {n_validas - n_dedup} saem por repetição (mesma série e data em extrações diferentes)")
print(f"  = {n_dedup} linhas candidatas à Silver")

# R5: chave sem repetição (depois da deduplicação isso não pode acontecer: se acontecer, o Job falha)
duplicadas = staging.groupBy("serie_codigo", "data_ref").count().filter("count > 1").count()
spark.createDataFrame(
    [(run_id, datetime.now(), "R5 chave sem repetição", 0, duplicadas, "o Job falha")],
    "run_id string, executado_em timestamp, regra string, serie_codigo int, linhas_violadoras bigint, decisao string",
).write.mode("append").saveAsTable(DQ)
if duplicadas:
    raise ValueError(f"R5: {duplicadas} chave(s) (serie_codigo, data_ref) repetida(s) na Silver")
if n_dedup == 0:
    raise ValueError("Nenhuma linha válida para a Silver")

# COMMAND ----------

# MAGIC %md ## Rejeitados: valor original, regra e motivo (MERGE: reexecutar não duplica)

# COMMAND ----------

if n_bronze != n_validas + n_rejeitadas:
    raise ValueError(f"Bronze {n_bronze} != válidas {n_validas} + rejeitadas {n_rejeitadas}")
fonte_rejeitados = rejeitadas.select(
    "serie_codigo",
    F.col("data_original").alias("data_ref"),
    "valor_original",
    "regra_violada",
    "motivo_rejeicao",
    F.col("_arquivo_origem").alias("arquivo_origem"),
    F.lit(run_id).alias("run_id"),
    F.current_timestamp().alias("data_processamento"),
).dropDuplicates(["serie_codigo", "arquivo_origem", "data_ref", "valor_original", "regra_violada"])
fonte_rejeitados.createOrReplaceTempView("sgs_rejeitados_fonte")
res_rej = spark.sql(MERGE_REJEITADOS.format(tabela=REJEITADOS, fonte="sgs_rejeitados_fonte")).collect()[0]

# Conferência: toda rejeição desta execução está na tabela (comparação que trata NULL = NULL).
f, a = fonte_rejeitados.alias("f"), spark.table(REJEITADOS).alias("a")
nao_gravadas = f.join(a, [
    F.col("f.serie_codigo") == F.col("a.serie_codigo"),
    F.col("f.arquivo_origem") == F.col("a.arquivo_origem"),
    F.col("f.data_ref").eqNullSafe(F.col("a.data_ref")),
    F.col("f.valor_original").eqNullSafe(F.col("a.valor_original")),
    F.col("f.regra_violada") == F.col("a.regra_violada"),
], "left_anti").count()
if nao_gravadas:
    raise ValueError(f"{nao_gravadas} rejeição(ões) desta execução não estão em {REJEITADOS}")
print(f"Rejeitados: {n_rejeitadas} linha(s) nesta execução · {res_rej['num_inserted_rows']} nova(s) em {REJEITADOS}")
display(rejeitadas.groupBy("serie_codigo", "regra_violada", "motivo_rejeicao").count().orderBy("serie_codigo"))

# COMMAND ----------

# MAGIC %md ## MERGE por chave, com condição de versão

# COMMAND ----------

staging.createOrReplaceTempView("sgs_staging")
resultado = spark.sql(f"""
MERGE INTO {SILVER} AS alvo
USING sgs_staging AS fonte
ON alvo.serie_codigo = fonte.serie_codigo AND alvo.data_ref = fonte.data_ref
WHEN MATCHED AND (alvo.hash_valor <> fonte.hash_valor OR alvo.dq_valor_plausivel <> fonte.dq_valor_plausivel)
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").collect()[0]
print(
    f"MERGE: {resultado['num_inserted_rows']} inseridas · {resultado['num_updated_rows']} atualizadas"
    f" · {resultado['num_affected_rows']} afetadas no total"
)
print("Na segunda execução com os mesmos dados, os três números têm que ser 0.")

# COMMAND ----------

# Conferência da Silver contra a Bronze: toda linha da bronze está contada (saiu por regra, saiu por repetição ou está na Silver).
na_silver = staging.join(spark.table(SILVER), ["serie_codigo", "data_ref"], "left_semi").count()
saiu_por_regra = n_rejeitadas
saiu_por_repeticao = n_validas - n_dedup
print("Silver contra a Bronze:")
print(f"  bronze {n_bronze} = {saiu_por_regra} saíram por regra + {saiu_por_repeticao} por repetição + {na_silver} na Silver")
if na_silver != n_dedup or n_bronze != saiu_por_regra + saiu_por_repeticao + na_silver:
    raise ValueError(
        f"A Silver não bate com a Bronze: {n_dedup} linhas candidatas, mas só {na_silver} estão na Silver"
    )
print(f"OK · {SILVER}: {spark.table(SILVER).count()} linhas no total")

# COMMAND ----------

# MAGIC %md ## Prova de idempotência: histórico Delta da Silver
# MAGIC As linhas `MERGE` abaixo trazem as métricas de cada execução. Da segunda execução em diante (mesmos dados),
# MAGIC `numTargetRowsInserted` e `numTargetRowsUpdated` têm que ser **0**. Tire o print desta tabela para a entrega.

# COMMAND ----------

historico = spark.sql(f"DESCRIBE HISTORY {SILVER}").select(
    "version", "timestamp", "operation",
    F.col("operationMetrics.numTargetRowsInserted").alias("inseridas"),
    F.col("operationMetrics.numTargetRowsUpdated").alias("atualizadas"),
).orderBy(F.col("version").desc())
display(historico.limit(10))
