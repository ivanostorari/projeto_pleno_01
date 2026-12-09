"""MERGE da Silver e dos rejeitados com Delta Lake de verdade (delta-spark), usando o MESMO SQL do notebook.

Cenários do plano de correção: inserção única, alteração de registro histórico, reexecução sem mudanças e rejeição
gravada uma vez só. Rodam no CI (Linux). No Windows o Delta precisa do winutils do Hadoop para gravar tabela; sem
HADOOP_HOME configurado, estes testes são pulados (e aparecem como "skipped" no resultado, não como sucesso).
"""

import os
import shutil
import tempfile
from datetime import date, datetime
from decimal import Decimal

import pytest

# No CI (EXIGIR_DELTA=1) estes testes não podem ser pulados: se o Delta faltar, o import quebra e o CI falha.
if os.environ.get("EXIGIR_DELTA") == "1":
    import delta
else:
    pytest.importorskip("pyspark")
    delta = pytest.importorskip("delta")
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        pytest.skip("Delta no Windows precisa de HADOOP_HOME/winutils: roda no CI (Linux)", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from silver_regras import DDL_REJEITADOS, MERGE_REJEITADOS, MERGE_SILVER  # noqa: E402

COLUNAS_SILVER = ("serie_codigo int, serie_nome string, data_ref date, valor decimal(18,6), dq_valor_plausivel boolean, "
                  "hash_valor string, atualizado_em timestamp")


@pytest.fixture(scope="module")
def spark():
    pasta = tempfile.mkdtemp(prefix="delta_")
    builder = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", os.path.join(pasta, "warehouse"))
    )
    s = delta.configure_spark_with_delta_pip(builder).getOrCreate()
    yield s
    s.stop()
    shutil.rmtree(pasta, ignore_errors=True)


def staging(spark, linhas):
    """Mesma forma do `staging` do notebook: hash do valor é a versão do registro."""
    from pyspark.sql import functions as F
    agora = datetime(2026, 12, 9, 15, 0)
    df = spark.createDataFrame(
        [(c, n, d, Decimal(v), p) for c, n, d, v, p in linhas],
        "serie_codigo int, serie_nome string, data_ref date, valor decimal(18,6), dq_valor_plausivel boolean",
    ).select("*", F.sha2(F.col("valor").cast("string"), 256).alias("hash_valor"), F.lit(agora).alias("atualizado_em"))
    df.createOrReplaceTempView("fonte")


def merge(spark):
    r = spark.sql(MERGE_SILVER.format(tabela="silver_teste", fonte="fonte")).collect()[0]
    return int(r["num_inserted_rows"]), int(r["num_updated_rows"])


IPCA = [(433, "ipca_mensal", date(2024, m, 1), "0.40", True) for m in (1, 2, 3)]


def test_insercao_unica_reexecucao_sem_mudanca_e_alteracao_historica(spark):
    spark.sql(f"CREATE TABLE silver_teste ({COLUNAS_SILVER}) USING DELTA")

    staging(spark, IPCA)
    assert merge(spark) == (3, 0)                        # registro novo: inserido uma vez
    assert merge(spark) == (0, 0)                        # reexecução sem mudança: nada inserido nem atualizado
    assert spark.table("silver_teste").count() == 3

    alterado = [IPCA[0], (433, "ipca_mensal", date(2024, 2, 1), "0.55", True), IPCA[2]]
    staging(spark, alterado)
    assert merge(spark) == (0, 1)                        # o BCB corrigiu fevereiro: o MERGE atualiza só ele
    valor = spark.sql("SELECT valor FROM silver_teste WHERE data_ref = DATE'2024-02-01'").collect()[0][0]
    assert valor == Decimal("0.550000") and spark.table("silver_teste").count() == 3

    marcado = [IPCA[0], (433, "ipca_mensal", date(2024, 2, 1), "0.55", False), IPCA[2]]
    staging(spark, marcado)
    assert merge(spark) == (0, 1)                        # mudou só a marca de plausibilidade: também atualiza
    assert merge(spark) == (0, 0)


def test_rejeicao_gravada_uma_vez_mesmo_com_data_e_valor_nulos(spark):
    spark.sql(DDL_REJEITADOS.format(tabela="rejeitados_teste", comentario="teste"))
    arq = "/Volumes/c/bronze/landing/sgs/serie=433/extracao=20261209T150000Z.jsonl"
    linhas = [
        (433, "01/02/2024", "abc", "R2", "valor não numérico", arq, "run1", datetime(2026, 12, 9, 15)),
        (433, None, "0.4", "R1", "data ausente ou fora do formato dd/mm/aaaa", arq, "run1", datetime(2026, 12, 9, 15)),
        (433, "01/03/2024", None, "R6", "valor ausente ou vazio", arq, "run1", datetime(2026, 12, 9, 15)),
    ]
    colunas = ("serie_codigo int, data_ref string, valor_original string, regra_violada string, motivo_rejeicao string, "
               "arquivo_origem string, run_id string, data_processamento timestamp")
    spark.createDataFrame(linhas, colunas).createOrReplaceTempView("fonte_rej")
    sql = MERGE_REJEITADOS.format(tabela="rejeitados_teste", fonte="fonte_rej")
    assert int(spark.sql(sql).collect()[0]["num_inserted_rows"]) == 3
    assert int(spark.sql(sql).collect()[0]["num_inserted_rows"]) == 0     # reexecução: NULL = NULL, não duplica
    r = {x.regra_violada: x for x in spark.table("rejeitados_teste").collect()}
    assert r["R2"].valor_original == "abc" and r["R1"].data_ref is None and r["R6"].valor_original is None
    assert {x.run_id for x in r.values()} == {"run1"}                     # fica a 1ª execução que viu a rejeição
