# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC **Grão:** uma linha por série e por data (`serie_codigo` + `data_ref`).
# MAGIC **Chave:** `(serie_codigo, data_ref)`. **Versão:** a API não informa data de atualização; a versão é o
# MAGIC **hash do valor** (`hash_valor`). O `MERGE` só atualiza quando o valor mudou, então rodar de novo mexe em 0 linhas.
# MAGIC
# MAGIC **Escopo:** entram as séries listadas em `series`, no período extraído para a landing.
# MAGIC
# MAGIC | Regra | Verifica | Decisão |
# MAGIC |---|---|---|
# MAGIC | R7 | código da série na pasta da landing = série da tabela | **sai** (rejeitada) |
# MAGIC | R1 | data válida (dd/mm/aaaa) | **sai** |
# MAGIC | R6 | valor presente (não nulo nem vazio) | **sai** |
# MAGIC | R2 | valor numérico | **sai** |
# MAGIC | R3 | data não está no futuro | **sai** |
# MAGIC | R8 | mesma data com valores diferentes na mesma extração | **saem** todas as cópias (ambíguo) |
# MAGIC | R9 | cópia exata da mesma data na mesma extração | uma fica, as outras **saem** |
# MAGIC | R4 | valor no intervalo plausível da série (justificado em `silver_regras.PLAUSIVEL`) | **fica, com marca** |
# MAGIC | R5 | chave sem repetição depois da deduplicação | **derruba o Job** |
# MAGIC
# MAGIC Toda linha que sai vai para `silver.sgs_rejeitados` com o valor original, a regra e o motivo (nada é
# MAGIC descartado em silêncio). Por execução e série, `silver.dq_metricas` guarda avaliados, aprovados, rejeitados e
# MAGIC taxa de aprovação.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("series", "1:dolar_venda,432:selic_meta,433:ipca_mensal")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "silver")

# COMMAND ----------

import uuid

from pyspark.sql import Window
from observabilidade import agora_utc, linha, registrar
from pyspark.sql import functions as F
from sgs_sql import EXPR_DATA, EXPR_VALOR
from sgs_utils import interpretar_series
from silver_regras import (
    COMENTARIO_REJEITADOS,
    COMENTARIO_REVISOES_REJEITADAS,
    DDL_METRICAS,
    DDL_REJEITADOS,
    DDL_REVISOES_REJEITADAS,
    EXPR_MOTIVO,
    EXPR_REGRA_VIOLADA,
    MERGE_REJEITADOS,
    MERGE_SILVER,
    PLAUSIVEL,
    REGRA_CHAVE_UNICA,
    REGRA_PLAUSIVEL,
    REGRAS_DE_REJEICAO,
    SELECT_REVISOES_REJEITADAS,
    com_colunas_de_apoio,
    taxa_aprovacao,
)

catalogo = dbutils.widgets.get("catalogo")
series = interpretar_series(dbutils.widgets.get("series"))
run_id = str(uuid.uuid4())
t_inicio = agora_utc()
# Um relógio só para a execução inteira: dq_resultados, dq_metricas e sgs_rejeitados gravam o mesmo instante.
agora = spark.sql("SELECT current_timestamp() AS t").first()["t"]

SILVER = f"`{catalogo}`.silver.sgs_valores"
DQ = f"`{catalogo}`.silver.dq_resultados"
REJEITADOS = f"`{catalogo}`.silver.sgs_rejeitados"
REVISOES = f"`{catalogo}`.silver.sgs_revisoes_rejeitadas"
METRICAS = f"`{catalogo}`.silver.dq_metricas"

# Intervalos plausíveis por série, com a justificativa de cada um: silver_regras.PLAUSIVEL.
for cod, (lo, hi, porque) in sorted(PLAUSIVEL.items()):
    print(f"Série {cod}: plausível de {lo} a {hi} · {porque}")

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
spark.sql(DDL_METRICAS.format(tabela=METRICAS))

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
# Colunas de apoio das regras R7 (série do arquivo), R8 e R9 (mesma data repetida na mesma extração).
bruto = com_colunas_de_apoio(bruto).cache()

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
    linhas = [(run_id, agora, regra, cod, int(contagem.get(cod, 0)), decisao) for cod in series]
    spark.createDataFrame(
        linhas,
        "run_id string, executado_em timestamp, regra string, serie_codigo int, linhas_violadoras bigint, decisao string",
    ).write.mode("append").saveAsTable(DQ)
    total = sum(contagem.values())
    print(f"{regra}: {total} linha(s) violam -> {decisao}")
    return total

limites = F.create_map(
    *[x for cod, (lo, hi, _) in PLAUSIVEL.items() for x in (F.lit(cod), F.array(F.lit(lo), F.lit(hi)))]
)
intervalo = limites[F.col("serie_codigo")]
fora_do_intervalo = F.col("valor").isNotNull() & (
    (F.col("valor") < intervalo[0]) | (F.col("valor") > intervalo[1])
)

# Regras de rejeição (R7, R1, R6, R2, R3, R8, R9): cada uma é medida sozinha, então uma linha pode aparecer
# em mais de uma contagem. Na rejeição, a linha recebe só a PRIMEIRA regra que viola (ordem da lista).
for _, nome_regra, condicao, _ in REGRAS_DE_REJEICAO:
    medir(bruto, nome_regra, F.expr(f"coalesce({condicao}, false)"), "saem da Silver e vão para silver.sgs_rejeitados")
# R4: valor dentro do intervalo plausível (não rejeita: marca)
r4 = medir(bruto, REGRA_PLAUSIVEL, fora_do_intervalo, "ficam com marca dq_valor_plausivel = false")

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
    [(run_id, agora, REGRA_CHAVE_UNICA, 0, duplicadas, "o Job falha")],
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
    F.lit(agora).cast("timestamp").alias("data_processamento"),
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

# MAGIC %md ## Revisões rejeitadas: a API mandou um valor inválido para uma data que já tinha valor válido
# MAGIC A Silver segue com o último valor válido; `silver.sgs_revisoes_rejeitadas` (refeita a cada execução) diz
# MAGIC quais datas estão nessa situação, para o relatório avisar quem usa esses números.

# COMMAND ----------

rejeitadas.createOrReplaceTempView("sgs_rejeitadas_execucao")
dedup.createOrReplaceTempView("sgs_escolhidas_execucao")
spark.sql(DDL_REVISOES_REJEITADAS.format(tabela=REVISOES, comentario=COMENTARIO_REVISOES_REJEITADAS))
spark.sql(f"INSERT OVERWRITE {REVISOES} " + SELECT_REVISOES_REJEITADAS.format(
    rejeitadas="sgs_rejeitadas_execucao", escolhidas="sgs_escolhidas_execucao"))
n_revisoes = spark.table(REVISOES).count()
print(f"Revisões rejeitadas em uso: {n_revisoes} data(s) com o valor anterior mantido ({REVISOES})")
if n_revisoes:
    display(spark.table(REVISOES).orderBy("serie_codigo", "data_ref"))

# COMMAND ----------

# MAGIC %md ## Métricas da execução: avaliados, aprovados, rejeitados e taxa de aprovação
# MAGIC `taxa_aprovacao_pct = aprovados / avaliados × 100`. Aprovada = passou em todas as regras de rejeição
# MAGIC (inclusive as linhas de extrações antigas, que depois perdem o desempate para a mais recente).

# COMMAND ----------

def contar_por_serie(df) -> dict[int, int]:
    return {r["serie_codigo"]: int(r["count"]) for r in df.groupBy("serie_codigo").count().collect()}

avaliados_s = contar_por_serie(bruto)
rejeitados_s = contar_por_serie(rejeitadas)
marcados_s = contar_por_serie(validas.filter(fora_do_intervalo))
metricas = []
for cod in series:
    avaliados = avaliados_s.get(cod, 0)
    rejeitados = rejeitados_s.get(cod, 0)
    aprovados = avaliados - rejeitados
    taxa = taxa_aprovacao(aprovados, avaliados)
    metricas.append((run_id, agora, cod, avaliados, aprovados, rejeitados, marcados_s.get(cod, 0),
                     None if taxa is None else f"{taxa:.2f}"))
    print(f"Série {cod}: {avaliados} avaliadas · {aprovados} aprovadas · {rejeitados} rejeitadas · "
          f"taxa de aprovação {'—' if taxa is None else f'{taxa:.2f}%'}")
(
    spark.createDataFrame(metricas, "run_id string, executado_em timestamp, serie_codigo int, avaliados bigint, "
                                    "aprovados bigint, rejeitados bigint, marcados_implausiveis bigint, taxa string")
    .withColumn("taxa_aprovacao_pct", F.col("taxa").cast("decimal(5,2)")).drop("taxa")
    .write.mode("append").saveAsTable(METRICAS)
)
if sum(m[3] for m in metricas) != n_bronze or sum(m[5] for m in metricas) != n_rejeitadas:
    raise ValueError("As métricas de qualidade não batem com as contagens da Bronze e dos rejeitados")

# COMMAND ----------

# MAGIC %md ## MERGE por chave, com condição de versão

# COMMAND ----------

staging.createOrReplaceTempView("sgs_staging")
resultado = spark.sql(MERGE_SILVER.format(tabela=SILVER, fonte="sgs_staging")).collect()[0]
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
registrar(spark, catalogo, [linha(
    dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa"), t_inicio, agora_utc(), "SUCESSO",
    lidos=n_bronze, gravados=int(resultado["num_inserted_rows"]) + int(resultado["num_updated_rows"]),
    rejeitados=n_rejeitadas,
)])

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
