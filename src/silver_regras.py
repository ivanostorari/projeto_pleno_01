"""Regras de qualidade da Silver e SQL das tabelas de qualidade, fora do notebook para serem testadas com Spark local.

O notebook `03_silver.py` monta um DataFrame com as colunas abaixo, chama `com_colunas_de_apoio` e aplica
`EXPR_REGRA_VIOLADA`:
  serie_codigo, data_original (texto da API), valor_original (texto da API), data_ref (DATE ou NULL),
  valor (DECIMAL ou NULL), _arquivo_origem.
Cada linha rejeitada recebe UMA regra: a primeira que ela viola, na ordem de `REGRAS_DE_REJEICAO`.
"""

from __future__ import annotations

# Intervalo plausível por série (R4). Valor fora dele FICA na Silver com dq_valor_plausivel = false e a Gold ignora.
# Os limites são largos de propósito: pegam erro de escala ou de digitação, não oscilação real do mercado.
PLAUSIVEL: dict[int, tuple[float, float, str]] = {
    1: (0.5, 20.0, "Dólar venda (R$ por US$). Desde o Plano Real (1994) ficou entre cerca de R$ 0,83 e R$ 6,30; "
                   "abaixo de 0,5 ou acima de 20 só acontece com erro de escala (ex.: centavos, zero)."),
    432: (0.0, 50.0, "Meta Selic (% a.a.). Desde 1999 ficou entre 2% (2020-2021) e 45% (1999); "
                     "meta negativa ou acima de 50% é erro."),
    433: (-5.0, 10.0, "IPCA mensal (%). Desde 1995 ficou entre cerca de -0,7% e 3% ao mês; "
                      "fora de -5% a 10% indica erro de escala (ex.: taxa anual no lugar da mensal)."),
}

# Código da série lido da pasta da landing (`.../sgs/serie=433/extracao=...jsonl`). Tem que bater com a tabela.
EXPR_SERIE_ARQUIVO = "try_cast(regexp_extract(_arquivo_origem, 'serie=([0-9]+)/', 1) AS INT)"

# (código, nome, condição de violação em SQL, motivo gravado em silver.sgs_rejeitados), na ordem de prioridade.
REGRAS_DE_REJEICAO: list[tuple[str, str, str, str]] = [
    ("R7", "R7 integridade do código da série", "serie_arquivo IS NULL OR serie_arquivo <> serie_codigo",
     "código da série no arquivo da landing não confere com a tabela"),
    ("R1", "R1 chave sem nulo: data_ref válida", "data_ref IS NULL",
     "data ausente ou fora do formato dd/mm/aaaa"),
    ("R6", "R6 valor presente (não nulo nem vazio)", "valor_original IS NULL OR trim(valor_original) = ''",
     "valor ausente ou vazio"),
    ("R2", "R2 valor numérico", "valor IS NULL AND trim(valor_original) <> ''",
     "valor não numérico"),
    ("R3", "R3 data_ref não está no futuro", "data_ref > current_date()",
     "data de referência no futuro"),
    ("R8", "R8 mesma data com valores diferentes na mesma extração", "n_valores_mesma_data > 1",
     "a mesma extração trouxe valores diferentes para a mesma data (ambíguo: nenhuma cópia entra)"),
    ("R9", "R9 cópia repetida da mesma data na mesma extração", "ordem_mesma_data > 1",
     "cópia exata de outra linha da mesma extração (uma cópia entra, as demais não)"),
]

# Regras que não rejeitam: R4 marca a linha, R5 derruba o Job (chave repetida depois da deduplicação).
REGRA_PLAUSIVEL = "R4 valor no intervalo plausível"
REGRA_CHAVE_UNICA = "R5 chave sem repetição"


def com_colunas_de_apoio(df):
    """Acrescenta serie_arquivo e as contagens por (série, arquivo, data) usadas pelas regras R7, R8 e R9."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    mesma_data = Window.partitionBy("serie_codigo", "_arquivo_origem", "data_ref")
    # Linha com valor válido vem primeiro: se houver uma cópia sem valor, é ela que sobra para R2/R6, não a boa.
    ordem = mesma_data.orderBy(F.col("valor").isNull(), F.col("valor_original"))
    com_data = F.col("data_ref").isNotNull()
    return (
        df.withColumn("serie_arquivo", F.expr(EXPR_SERIE_ARQUIVO))
        .withColumn("n_valores_mesma_data",
                    F.when(com_data, F.size(F.collect_set("valor").over(mesma_data))).otherwise(F.lit(0)))
        .withColumn("ordem_mesma_data", F.when(com_data, F.row_number().over(ordem)).otherwise(F.lit(1)))
    )


def taxa_aprovacao(aprovados: int, avaliados: int) -> float | None:
    """Taxa de aprovação (%) = aprovados / avaliados × 100, com 2 casas. Sem linhas avaliadas não há taxa."""
    if avaliados <= 0:
        return None
    if not 0 <= aprovados <= avaliados:
        raise ValueError(f"aprovados ({aprovados}) fora de 0..avaliados ({avaliados})")
    return round(aprovados / avaliados * 100, 2)


DDL_METRICAS = """
CREATE TABLE IF NOT EXISTS {tabela} (
  run_id               STRING        NOT NULL COMMENT 'Execução da Silver',
  executado_em         TIMESTAMP     NOT NULL COMMENT 'Início da execução da Silver (mesmo relógio das tabelas de DQ)',
  serie_codigo         INT           NOT NULL COMMENT 'Série avaliada',
  avaliados            BIGINT        NOT NULL COMMENT 'Linhas da Bronze avaliadas pelas regras',
  aprovados            BIGINT        NOT NULL COMMENT 'Linhas que passaram em todas as regras de rejeição',
  rejeitados           BIGINT        NOT NULL COMMENT 'Linhas rejeitadas (detalhe em silver.sgs_rejeitados)',
  marcados_implausiveis BIGINT       NOT NULL COMMENT 'Aprovadas, mas fora do intervalo plausível (R4)',
  taxa_aprovacao_pct   DECIMAL(5,2)           COMMENT 'aprovados / avaliados x 100'
)
USING DELTA
COMMENT 'Métricas de data quality por execução e série: total avaliado, aprovado, rejeitado e taxa de aprovação'
"""


def expr_regra_violada(regras=None) -> str:
    """CASE que devolve o código da primeira regra violada (ou NULL se a linha passa em todas)."""
    regras = regras or REGRAS_DE_REJEICAO
    casos = " ".join(f"WHEN {condicao} THEN '{codigo}'" for codigo, _, condicao, _ in regras)
    return f"CASE {casos} END"


def expr_motivo(regras=None) -> str:
    """CASE que traduz o código da regra violada no motivo legível."""
    regras = regras or REGRAS_DE_REJEICAO
    casos = " ".join(f"WHEN '{codigo}' THEN '{motivo}'" for codigo, _, _, motivo in regras)
    return f"CASE regra_violada {casos} END"


EXPR_REGRA_VIOLADA = expr_regra_violada()
EXPR_MOTIVO = expr_motivo()

DDL_REJEITADOS = """
CREATE TABLE IF NOT EXISTS {tabela} (
  serie_codigo        INT       NOT NULL COMMENT 'Código da série no SGS',
  data_ref            STRING             COMMENT 'Data de referência como veio da API (texto, sem conversão)',
  valor_original      STRING             COMMENT 'Valor como veio da API (texto, sem conversão)',
  regra_violada       STRING    NOT NULL COMMENT 'Código da regra que rejeitou a linha (ex.: R2)',
  motivo_rejeicao     STRING    NOT NULL COMMENT 'Motivo legível da rejeição',
  arquivo_origem      STRING    NOT NULL COMMENT 'Arquivo da landing de onde a linha veio',
  run_id              STRING    NOT NULL COMMENT 'Execução da Silver que registrou a rejeição pela primeira vez',
  data_processamento  TIMESTAMP NOT NULL COMMENT 'Quando a rejeição foi registrada pela primeira vez'
)
USING DELTA
COMMENT '{comentario}'
"""
COMENTARIO_REJEITADOS = (
    "Linhas da Bronze que não entraram na Silver, com o valor original e a regra violada. "
    "Uma linha por (série, arquivo, data, valor, regra): reexecutar não duplica."
)

# Reexecutar a Silver lê de novo a mesma Bronze: o MERGE garante que a mesma rejeição não é gravada duas vezes.
# `<=>` compara NULL com NULL como igual (data ou valor ausente também é uma rejeição a guardar).
MERGE_REJEITADOS = """
MERGE INTO {tabela} AS alvo
USING {fonte} AS fonte
ON alvo.serie_codigo = fonte.serie_codigo
   AND alvo.arquivo_origem = fonte.arquivo_origem
   AND alvo.data_ref <=> fonte.data_ref
   AND alvo.valor_original <=> fonte.valor_original
   AND alvo.regra_violada = fonte.regra_violada
WHEN NOT MATCHED THEN INSERT *
"""

# MERGE da Silver por chave (série, data). Só atualiza quando a versão (hash do valor) ou a marca de plausibilidade
# mudou: reexecutar com os mesmos dados dá 0 inseridas e 0 atualizadas.
MERGE_SILVER = """
MERGE INTO {tabela} AS alvo
USING {fonte} AS fonte
ON alvo.serie_codigo = fonte.serie_codigo AND alvo.data_ref = fonte.data_ref
WHEN MATCHED AND (alvo.hash_valor <> fonte.hash_valor OR alvo.dq_valor_plausivel <> fonte.dq_valor_plausivel)
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


# Revisão rejeitada: a API mandou, numa extração MAIS NOVA, um valor inválido para uma data que já tinha valor
# válido. A Silver segue com o último valor válido (correto), mas quem usa esse número precisa saber que a revisão
# mais recente foi rejeitada. A tabela é refeita a cada execução: quando chega uma versão válida mais nova, a data
# some daqui (o indicador volta ao normal). R7 fica de fora (a linha nem é desta série) e data inválida (R1) não
# tem a que data se referir.
DDL_REVISOES_REJEITADAS = """
CREATE TABLE IF NOT EXISTS {tabela} (
  serie_codigo        INT       NOT NULL COMMENT 'Código da série no SGS',
  data_ref            DATE      NOT NULL COMMENT 'Data do valor que teve a revisão rejeitada',
  valor_em_uso        DECIMAL(18,6)      COMMENT 'Último valor válido, o que está na Silver e na Gold',
  extracao_em_uso     TIMESTAMP          COMMENT 'Extração de onde veio o valor em uso',
  valor_rejeitado     STRING             COMMENT 'Valor da revisão mais recente, como veio da API',
  regra_violada       STRING             COMMENT 'Regra que rejeitou a revisão',
  motivo_rejeicao     STRING             COMMENT 'Motivo legível da rejeição',
  extracao_rejeitada  TIMESTAMP          COMMENT 'Extração da revisão rejeitada (mais nova que a do valor em uso)',
  arquivo_rejeitado   STRING             COMMENT 'Arquivo da landing com a revisão rejeitada'
)
USING DELTA
COMMENT '{comentario}'
"""
COMENTARIO_REVISOES_REJEITADAS = (
    "Datas cuja revisão mais recente da API foi rejeitada: a Silver segue com o último valor válido. "
    "Refeita a cada execução; vazia quando nenhuma revisão recente foi rejeitada."
)

SELECT_REVISOES_REJEITADAS = """
WITH ultima_rejeicao AS (
  SELECT serie_codigo, data_ref, max(_extracao_ts) AS extracao_rejeitada,
         max_by(struct(valor_original, regra_violada, motivo_rejeicao, _arquivo_origem), _extracao_ts) AS r
  FROM {rejeitadas}
  WHERE data_ref IS NOT NULL AND regra_violada <> 'R7'
  GROUP BY serie_codigo, data_ref
)
SELECT e.serie_codigo, e.data_ref, e.valor AS valor_em_uso, e._extracao_ts AS extracao_em_uso,
       u.r.valor_original AS valor_rejeitado, u.r.regra_violada AS regra_violada,
       u.r.motivo_rejeicao AS motivo_rejeicao, u.extracao_rejeitada, u.r._arquivo_origem AS arquivo_rejeitado
FROM {escolhidas} e
JOIN ultima_rejeicao u ON u.serie_codigo = e.serie_codigo AND u.data_ref = e.data_ref
WHERE u.extracao_rejeitada > e._extracao_ts
"""
