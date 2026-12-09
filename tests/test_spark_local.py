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
    assert [str(x.ultima_cotacao_em) for x in r] == ["2024-01-31", "2024-02-01"]
    assert all(x.mes_completo for x in r)                           # meses de 2024 já terminaram


def test_gold_dolar_variacao_so_entre_meses_vizinhos(spark):
    """Com fevereiro faltando, março não pode ser comparado com janeiro como se fosse o mês anterior."""
    silver(spark, [(1, d("2024-01-31"), Decimal("5.00"), True), (1, d("2024-03-28"), Decimal("5.50"), True),
                   (1, d("2024-04-30"), Decimal("6.05"), True)])
    r = {str(x.mes): x for x in spark.sql(SELECT_DOLAR_MENSAL).collect()}
    assert r["2024-03-01"].variacao_pct_fechamento_mes is None      # o anterior seria fevereiro, que faltou
    assert r["2024-04-01"].variacao_pct_fechamento_mes == Decimal("10.00")


def test_gold_dolar_mes_em_andamento_nao_e_fechamento(spark):
    """Mês corrente: mes_completo = false e a data da última cotação aparece."""
    from datetime import UTC, datetime
    hoje = datetime.now(UTC).date()
    silver(spark, [(1, hoje, Decimal("5.40"), True)])
    r = spark.sql(SELECT_DOLAR_MENSAL).collect()[0]
    assert r.mes_completo is False and r.ultima_cotacao_em == hoje and r.fechamento == Decimal("5.400000")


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
    # Vigência: 10% de 10/01 a 09/06 e 12% de 10/06/2024 até 09/03/2025. Os 9 primeiros dias de 2024 ficam sem
    # meta (o histórico começa em 10/01), e a conferência do notebook acusa essa falta.
    assert r[2024].dias_selic_periodo == 357                        # 366 - 9
    # Jan/2025 tem IPCA e nenhuma linha de Selic, mas a meta de 12% decidida em 2024 continuava valendo.
    assert r[2025].dias_selic_periodo == 31
    assert r[2025].selic_acumulada_periodo_pct == Decimal("0.97")   # 1,12^(31/365) - 1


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


def test_gold_selic_ipca_mensal_preenche_a_meta_vigente_em_todo_mes(spark):
    """Mês sem linha de Selic recebe a última meta decidida antes; o calendário não tem buraco."""
    ipca = [(433, d("2024-01-01"), Decimal("0.4"), True), (433, d("2024-04-01"), Decimal("0.3"), True)]
    selic = [(432, d("2024-01-15"), Decimal("11.25"), True), (432, d("2024-03-20"), Decimal("10.75"), True)]
    silver(spark, ipca + selic)
    r = spark.sql(SELECT_SELIC_IPCA + " ORDER BY mes").collect()
    assert [str(x.mes) for x in r] == ["2024-01-01", "2024-02-01", "2024-03-01", "2024-04-01"]  # fev e mar aparecem
    assert [x.selic_meta_fim_mes_pct for x in r] == [
        Decimal("11.250000"),   # jan: decidida em 15/01
        Decimal("11.250000"),   # fev: nenhuma linha no mês, continua a de janeiro
        Decimal("10.750000"),   # mar: mudou em 20/03
        Decimal("10.750000"),   # abr: nenhuma linha no mês, continua a de março
    ]
    assert [str(x.selic_meta_referencia) for x in r] == ["2024-01-31", "2024-02-29", "2024-03-31", "2024-04-30"]
    assert [x.dias_selic for x in r] == [1, 0, 1, 0]                # conferência com a Silver não muda


def test_gold_selic_ipca_mensal_sem_meta_antes_da_primeira_decisao(spark):
    """Antes da primeira meta conhecida não se inventa valor: fica nulo (e sem data de referência)."""
    silver(spark, [(433, d("2024-01-01"), Decimal("0.4"), True), (432, d("2024-02-10"), Decimal("11.25"), True)])
    r = {str(x.mes): x for x in spark.sql(SELECT_SELIC_IPCA).collect()}
    assert r["2024-01-01"].selic_meta_fim_mes_pct is None and r["2024-01-01"].selic_meta_referencia is None
    assert r["2024-02-01"].selic_meta_fim_mes_pct == Decimal("11.250000")


def test_gold_selic_ipca_mensal_no_mes_corrente_usa_a_meta_de_hoje(spark):
    """O mês corrente ainda não acabou: a referência é hoje, não o último dia do mês."""
    from datetime import UTC, datetime, timedelta
    hoje = datetime.now(UTC).date()
    inicio_mes = hoje.replace(day=1)
    silver(spark, [(432, inicio_mes - timedelta(days=40), Decimal("15.00"), True),
                   (432, inicio_mes, Decimal("13.75"), True)])
    r = {x.mes: x for x in spark.sql(SELECT_SELIC_IPCA).collect()}
    assert r[inicio_mes].selic_meta_fim_mes_pct == Decimal("13.750000")
    assert r[inicio_mes].selic_meta_referencia == hoje


def test_gold_selic_so_com_as_datas_de_mudanca_da_o_mesmo_juro_que_a_serie_diaria(spark):
    """A Selic acumulada depende dos dias de vigência, não de quantas linhas a API mandou."""
    ipca = [(433, d(f"2024-{m:02d}-01"), Decimal("0.4"), True) for m in range(1, 13)]
    diaria = selic_diaria("2024-01-01", "2024-05-14", "11.75") + selic_diaria("2024-05-15", "2024-12-31", "10.50")
    so_mudancas = [(432, d("2024-01-01"), Decimal("11.75"), True), (432, d("2024-05-15"), Decimal("10.50"), True)]

    silver(spark, ipca + diaria)
    r_diaria = spark.sql(SELECT_JURO_REAL).collect()[0]
    silver(spark, ipca + so_mudancas)
    r_mudancas = spark.sql(SELECT_JURO_REAL).collect()[0]

    assert r_diaria.dias_selic_periodo == r_mudancas.dias_selic_periodo == 366
    assert r_diaria.selic_acumulada_periodo_pct == r_mudancas.selic_acumulada_periodo_pct == Decimal("10.96")
    assert r_diaria.juro_real_pct == r_mudancas.juro_real_pct
    assert (r_diaria.dias_selic, r_mudancas.dias_selic) == (366, 2)  # só a contagem de linhas muda


def test_gold_dia_faltando_na_api_fica_coberto_pela_meta_vigente(spark):
    """Se a API pular um dia, a meta do dia anterior continua valendo: a Selic acumulada não encolhe."""
    ipca = [(433, d("2024-01-01"), Decimal("0.4"), True)]
    completa = selic_diaria("2024-01-01", "2024-01-31", "12")
    com_buraco = [x for x in completa if x[1] != d("2024-01-16")]
    silver(spark, ipca + completa)
    r_completa = spark.sql(SELECT_JURO_REAL).collect()[0]
    silver(spark, ipca + com_buraco)
    r_buraco = spark.sql(SELECT_JURO_REAL).collect()[0]
    assert r_buraco.dias_selic == 30 and r_buraco.dias_selic_periodo == 31
    assert r_buraco.selic_acumulada_periodo_pct == r_completa.selic_acumulada_periodo_pct


def arquivo(serie: int, extracao: str) -> str:
    return f"/Volumes/c/bronze/landing/sgs/serie={serie}/extracao={extracao}.jsonl"


def silver_e_revisoes(spark, linhas):
    """Mesmo caminho do notebook da Silver: classifica, separa, deduplica pela extração mais nova e procura
    revisões rejeitadas. Devolve ({data: valor na Silver}, linhas de sgs_revisoes_rejeitadas)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from silver_regras import SELECT_REVISOES_REJEITADAS
    classificado = classificar(spark, linhas).withColumn("_extracao_ts", F.expr(EXPR_EXTRACAO_TS))
    rejeitadas = classificado.filter("regra_violada IS NOT NULL")
    validas = classificado.filter("regra_violada IS NULL")
    janela = Window.partitionBy("serie_codigo", "data_ref").orderBy(F.col("_extracao_ts").desc())
    dedup = validas.withColumn("_ordem", F.row_number().over(janela)).filter("_ordem = 1")
    rejeitadas.createOrReplaceTempView("rej")
    dedup.createOrReplaceTempView("esc")
    em_uso = {str(r.data_ref): r.valor for r in dedup.collect()}
    return em_uso, spark.sql(SELECT_REVISOES_REJEITADAS.format(rejeitadas="rej", escolhidas="esc")).collect()


def test_revisao_rejeitada_mantem_o_valor_anterior_e_fica_sinalizada(spark):
    """Teste de aceitação da análise: valor válido -> revisão inválida -> nova versão válida."""
    e1, e2, e3 = arquivo(1, "20261201T100000Z"), arquivo(1, "20261202T100000Z"), arquivo(1, "20261203T100000Z")

    # 1. Valor inicial válido: a Silver usa a observação normalmente, nada sinalizado.
    em_uso, revisoes = silver_e_revisoes(spark, [(1, "01/12/2026", "5.40", e1)])
    assert em_uso == {"2026-12-01": Decimal("5.400000")} and revisoes == []

    # 2. Revisão inválida numa extração mais nova: o valor anterior segue em uso e a rejeição aparece.
    em_uso, revisoes = silver_e_revisoes(spark, [(1, "01/12/2026", "5.40", e1), (1, "01/12/2026", "5,4x", e2)])
    assert em_uso == {"2026-12-01": Decimal("5.400000")}
    assert len(revisoes) == 1
    r = revisoes[0]
    assert (r.valor_em_uso, r.valor_rejeitado, r.regra_violada) == (Decimal("5.400000"), "5,4x", "R2")
    assert r.extracao_rejeitada > r.extracao_em_uso and r.arquivo_rejeitado == e2

    # 3. Nova versão válida, mais nova que a rejeitada: a Silver atualiza e o indicador volta ao normal.
    em_uso, revisoes = silver_e_revisoes(spark, [(1, "01/12/2026", "5.40", e1), (1, "01/12/2026", "5,4x", e2),
                                                 (1, "01/12/2026", "5.45", e3)])
    assert em_uso == {"2026-12-01": Decimal("5.450000")} and revisoes == []


def test_rejeicao_sem_valor_valido_anterior_nao_e_revisao(spark):
    """Data que nunca teve valor válido não aparece como revisão (só fica em sgs_rejeitados)."""
    _, revisoes = silver_e_revisoes(spark, [(1, "01/12/2026", "", arquivo(1, "20261202T100000Z"))])
    assert revisoes == []
