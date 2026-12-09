"""Roda no Spark local (sem Delta) as expressões e os SELECTs das camadas Silver e Gold, com dados inventados.
O que depende de Delta (MERGE, CREATE OR REPLACE TABLE) só se confere no Databricks."""
import re
from decimal import Decimal
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from sgs_sql import EXPR_DATA, EXPR_EXTRACAO_TS, EXPR_VALOR  # noqa: E402

GOLD = (Path(__file__).resolve().parent.parent / "src" / "04_gold.py").read_text(encoding="utf-8")


def select_da_gold(tabela: str) -> str:
    """Pega o SELECT que está escrito no próprio notebook da Gold (um só lugar, o que o professor lê)."""
    padrao = rf"CREATE OR REPLACE TABLE `\{{catalogo\}}`\.gold\.{tabela}\s+COMMENT '[^']*'\s+AS\s+(.*?)\"\"\"\)"
    m = re.search(padrao, GOLD, re.S)
    assert m, f"CREATE TABLE da {tabela} não encontrado em 04_gold.py"
    return m.group(1).replace("{S}", "silver")


SELECT_DOLAR_MENSAL = select_da_gold("dolar_mensal")
SELECT_JURO_REAL = select_da_gold("juro_real_anual")
SELECT_SELIC_IPCA = select_da_gold("selic_ipca_mensal")


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_expressoes_de_tipagem_convertem_ou_dao_null(spark):
    df = spark.createDataFrame(
        [("31/12/2024", "5.5"), ("32/13/2024", "5.5"), ("01/01/2024", "abc"), (None, None), ("01/01/2024", "")],
        "data string, valor string",
    ).selectExpr(f"{EXPR_DATA} AS d", f"{EXPR_VALOR} AS v")
    linhas = [(str(r.d), r.v) for r in df.collect()]
    assert linhas == [("2024-12-31", Decimal("5.500000")), ("None", Decimal("5.500000")),
                      ("2024-01-01", None), ("None", None), ("2024-01-01", None)]


def test_hora_da_extracao_sai_do_nome_do_arquivo_e_desempata_extracoes(spark):
    """Duas extrações da mesma (série, data), gravadas na MESMA escrita da bronze (mesmo _ingestao_ts):
    tem que ficar o valor da extração mais recente, sempre."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    base = "/Volumes/c/bronze/landing/sgs/serie=1/extracao="
    linhas = [
        ("01/01/2024", "5.10", base + "20240102T100000Z.jsonl"),
        ("01/01/2024", "5.20", base + "20240103T090000Z.jsonl"),   # mais recente: é a que deve ficar
        ("01/01/2024", "5.00", base + "20240101T235959Z.jsonl"),
    ]
    df = spark.createDataFrame(linhas, "data string, valor string, _arquivo_origem string").withColumn(
        "_extracao_ts", F.expr(EXPR_EXTRACAO_TS)
    )
    assert df.filter("_extracao_ts IS NULL").count() == 0
    janela = Window.partitionBy("data").orderBy(F.col("_extracao_ts").desc())
    ficou = df.withColumn("_o", F.row_number().over(janela)).filter("_o = 1").collect()
    assert [r.valor for r in ficou] == ["5.20"]
    fora_do_padrao = spark.createDataFrame([("/x/arquivo.jsonl",)], "_arquivo_origem string").select(
        F.expr(EXPR_EXTRACAO_TS).alias("t")
    )
    assert fora_do_padrao.collect()[0].t is None


def silver(spark, linhas):
    spark.createDataFrame(
        linhas, "serie_codigo int, data_ref date, valor decimal(18,6), dq_valor_plausivel boolean"
    ).createOrReplaceTempView("silver")


def d(txt):
    from datetime import date
    return date.fromisoformat(txt)


def test_gold_dolar_mensal(spark):
    silver(spark, [
        (1, d("2024-01-02"), Decimal("4.00"), True), (1, d("2024-01-31"), Decimal("5.00"), True),
        (1, d("2024-02-01"), Decimal("6.00"), True), (1, d("2024-02-02"), Decimal("999"), False),
        (433, d("2024-01-01"), Decimal("0.5"), True),
    ])
    r = spark.sql(SELECT_DOLAR_MENSAL + " ORDER BY mes").collect()
    assert [str(x.mes) for x in r] == ["2024-01-01", "2024-02-01"]
    assert [x.n_cotacoes for x in r] == [2, 1]                      # a marcada como implausível não entra
    assert r[0].fechamento == Decimal("5.00") and r[0].media == Decimal("4.5000")
    assert r[0].variacao_pct_fechamento_mes is None                 # primeiro mês não tem anterior
    assert r[1].variacao_pct_fechamento_mes == Decimal("20.00")     # 5 -> 6


def test_gold_juro_real(spark):
    meses = [(433, d(f"2024-{m:02d}-01"), Decimal("1.0"), True) for m in range(1, 13)]
    selic = [(432, d("2024-01-10"), Decimal("10.0"), True), (432, d("2024-06-10"), Decimal("12.0"), True),
             (432, d("2025-03-10"), Decimal("14.0"), True)]
    parcial = [(433, d("2025-01-01"), Decimal("0.5"), True)]
    silver(spark, meses + selic + parcial)
    r = {x.ano: x for x in spark.sql(SELECT_JURO_REAL).collect()}
    assert r[2024].meses_ipca == 12 and r[2024].ano_completo is True
    assert r[2024].ipca_acumulado_pct == Decimal("12.68")           # (1,01^12 - 1) * 100
    assert r[2024].selic_meta_media_pct == Decimal("11.00") and r[2024].selic_meta_fim_pct == Decimal("12.000000")
    assert r[2024].juro_real_aprox_pct == Decimal("-1.49")          # (1,11 / 1,126825 - 1) * 100
    assert r[2025].meses_ipca == 1 and r[2025].ano_completo is False
    assert sum(x.meses_ipca for x in r.values()) == 13              # a Gold bate com a Silver
    assert sum(x.dias_selic for x in r.values()) == 3
    assert r[2025].dias_selic_periodo == 0                          # a Selic de março está fora do mês com IPCA


def selic_diaria(inicio: str, fim: str, taxa: str) -> list:
    """Uma linha por dia corrido, como a série 432 (meta Selic) vem da API."""
    from datetime import timedelta
    dia, ultimo, linhas = d(inicio), d(fim), []
    while dia <= ultimo:
        linhas.append((432, dia, Decimal(taxa), True))
        dia += timedelta(days=1)
    return linhas


def test_gold_juro_real_pela_relacao_de_fisher_no_mesmo_periodo(spark):
    """Exemplo do plano de correção: Selic de 12% e IPCA de 5% no mesmo ano -> juro real de 6,67%."""
    ipca_mensal = Decimal(str(round((1.05 ** (1 / 12) - 1) * 100, 6)))   # 12 meses que compõem 5%
    ipca = [(433, d(f"2024-{m:02d}-01"), ipca_mensal, True) for m in range(1, 13)]
    silver(spark, ipca + selic_diaria("2024-01-01", "2024-12-31", "12"))
    r = spark.sql(SELECT_JURO_REAL).collect()[0]
    assert r.ipca_acumulado_pct == Decimal("5.00")
    assert r.selic_acumulada_periodo_pct == Decimal("12.00")        # meta constante capitalizada no ano inteiro
    assert r.juro_real_pct == Decimal("6.67")                       # (1,12 / 1,05 - 1) * 100
    assert r.dias_selic_periodo == 366 and r.ano_completo is True   # 2024 é bissexto
    assert (str(r.periodo_inicio), str(r.periodo_fim)) == ("2024-01-01", "2024-12-31")


def test_gold_ano_parcial_compara_selic_e_ipca_nos_mesmos_meses(spark):
    """Com IPCA só de jan e fev, a Selic também só pode contar jan e fev (59 dias), não o ano inteiro."""
    ipca = [(433, d("2025-01-01"), Decimal("0.5"), True), (433, d("2025-02-01"), Decimal("0.5"), True)]
    silver(spark, ipca + selic_diaria("2025-01-01", "2025-03-10", "10"))
    r = spark.sql(SELECT_JURO_REAL).collect()[0]
    assert r.ano_completo is False and r.dias_selic == 69 and r.dias_selic_periodo == 59
    assert str(r.periodo_fim) == "2025-02-28"
    assert r.ipca_acumulado_pct == Decimal("1.00")                  # 1,005² - 1
    assert r.selic_acumulada_periodo_pct == Decimal("1.55")         # 1,10^(59/365) - 1
    assert r.juro_real_pct == Decimal("0.54")                       # (1,0155 / 1,010025 - 1) * 100
    assert r.juro_real_aprox_pct == Decimal("8.91")                 # a média anual exagera em ano parcial


def classificar(spark, linhas):
    """Aplica as mesmas expressões do notebook da Silver (tipagem + regra violada + motivo)."""
    from silver_regras import EXPR_MOTIVO, EXPR_REGRA_VIOLADA, com_colunas_de_apoio
    base = (
        spark.createDataFrame(linhas, "serie_codigo int, data string, valor string, _arquivo_origem string")
        .selectExpr("serie_codigo", "data AS data_original", "valor AS valor_original", "_arquivo_origem",
                    f"{EXPR_DATA} AS data_ref", f"{EXPR_VALOR} AS valor")
    )
    return (
        com_colunas_de_apoio(base)
        .selectExpr("*", f"{EXPR_REGRA_VIOLADA} AS regra_violada")
        .selectExpr("*", f"{EXPR_MOTIVO} AS motivo_rejeicao")
    )


ARQ = "/Volumes/c/bronze/landing/sgs/serie=433/extracao=20260101T000000Z.jsonl"


def test_rejeicao_guarda_valor_original_regra_e_motivo(spark):
    df = classificar(spark, [
        (433, "01/01/2024", "0.42", ARQ),      # válida
        (433, "31/02/2024", "0.42", ARQ),      # data inexistente -> R1
        (433, "01/02/2024", "abc", ARQ),       # valor não numérico -> R2
        (433, "01/01/2999", "0.42", ARQ),      # data no futuro -> R3
        (433, None, "xyz", ARQ),               # viola R1 e R2: fica só a primeira (R1)
    ])
    r = {(x.data_original, x.valor_original): x for x in df.collect()}
    assert r[("01/01/2024", "0.42")].regra_violada is None
    assert r[("31/02/2024", "0.42")].regra_violada == "R1"
    assert r[("01/02/2024", "abc")].regra_violada == "R2"
    assert r[("01/02/2024", "abc")].motivo_rejeicao == "valor não numérico"
    assert r[("01/01/2999", "0.42")].regra_violada == "R3"
    assert r[(None, "xyz")].regra_violada == "R1"
    assert all(x.motivo_rejeicao for x in df.collect() if x.regra_violada)


def regras(spark, linhas):
    from silver_regras import EXPR_MOTIVO, EXPR_REGRA_VIOLADA, com_colunas_de_apoio
    base = (
        spark.createDataFrame(linhas, "serie_codigo int, data string, valor string, _arquivo_origem string")
        .selectExpr("serie_codigo", "data AS data_original", "valor AS valor_original", "_arquivo_origem",
                    f"{EXPR_DATA} AS data_ref", f"{EXPR_VALOR} AS valor")
    )
    return (com_colunas_de_apoio(base).selectExpr("*", f"{EXPR_REGRA_VIOLADA} AS regra_violada")
            .selectExpr("*", f"{EXPR_MOTIVO} AS motivo_rejeicao").collect())


def test_valor_vazio_e_nulo_saem_por_r6_e_nao_por_r2(spark):
    r = {x.data_original: x.regra_violada for x in regras(spark, [
        (433, "01/01/2024", "", ARQ), (433, "01/02/2024", "  ", ARQ), (433, "01/03/2024", None, ARQ),
        (433, "01/04/2024", "1,5", ARQ),   # vírgula decimal: tem valor, mas não é numérico -> R2
    ])}
    assert r == {"01/01/2024": "R6", "01/02/2024": "R6", "01/03/2024": "R6", "01/04/2024": "R2"}


def test_linha_de_outra_serie_no_arquivo_sai_por_r7(spark):
    outro = "/Volumes/c/bronze/landing/sgs/serie=1/extracao=20260101T000000Z.jsonl"
    sem_pasta = "/tmp/arquivo.jsonl"
    r = [x.regra_violada for x in regras(spark, [
        (433, "01/01/2024", "0.4", outro), (433, "01/02/2024", "0.4", sem_pasta), (433, "01/03/2024", "0.4", ARQ)])]
    assert sorted(r, key=str) == [None, "R7", "R7"]


def test_data_repetida_na_mesma_extracao(spark):
    """Cópia exata: uma entra (R9 nas outras). Valores diferentes para a mesma data: nenhuma entra (R8)."""
    linhas = regras(spark, [
        (433, "01/01/2024", "0.40", ARQ), (433, "01/01/2024", "0.40", ARQ), (433, "01/01/2024", "0.40", ARQ),
        (433, "01/02/2024", "0.50", ARQ), (433, "01/02/2024", "0.90", ARQ),
        (433, "01/03/2024", "0.30", ARQ), (433, "01/03/2024", None, ARQ),        # a sem valor sai por R6, a boa fica
    ])
    jan = sorted([x.regra_violada for x in linhas if x.data_original == "01/01/2024"], key=str)
    fev = [x.regra_violada for x in linhas if x.data_original == "01/02/2024"]
    mar = {x.valor_original: x.regra_violada for x in linhas if x.data_original == "01/03/2024"}
    assert jan == [None, "R9", "R9"]
    assert fev == ["R8", "R8"]
    assert mar == {"0.30": None, None: "R6"}


def test_mesma_data_em_extracoes_diferentes_nao_e_rejeicao(spark):
    """Duas extrações da mesma data são versões (o desempate pela hora da extração resolve), não erro."""
    outra = ARQ.replace("20260101T000000Z", "20260102T000000Z")
    r = [x.regra_violada for x in regras(spark, [(433, "01/01/2024", "0.4", ARQ), (433, "01/01/2024", "0.5", outra)])]
    assert r == [None, None]


def test_gold_selic_ipca_mensal_acumula_12_meses_so_quando_tem_os_12(spark):
    ipca = [(433, d(f"{2024 + (m - 1) // 12}-{(m - 1) % 12 + 1:02d}-01"), Decimal("1.0"), True) for m in range(1, 14)]
    selic = [(432, d("2024-01-31"), Decimal("11.75"), True), (432, d("2024-01-15"), Decimal("11.25"), True),
             (432, d("2025-03-01"), Decimal("14.25"), True)]   # março de 2025: Selic sem IPCA
    silver(spark, ipca + selic)
    r = {str(x.mes): x for x in spark.sql(SELECT_SELIC_IPCA).collect()}
    assert r["2024-11-01"].ipca_12m_pct is None                     # só 11 meses até aqui
    assert r["2024-12-01"].ipca_12m_pct == Decimal("12.68")         # 1,01^12 - 1
    assert r["2025-01-01"].ipca_12m_pct == Decimal("12.68")         # janela anda: fev/24 a jan/25
    assert r["2024-01-01"].selic_meta_fim_mes_pct == Decimal("11.750000")   # último dia do mês, não o maior
    assert r["2025-03-01"].ipca_mensal_pct is None and r["2025-03-01"].meses_ipca == 0
    assert sum(x.meses_ipca for x in r.values()) == 13 and sum(x.dias_selic for x in r.values()) == 3
