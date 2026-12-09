"""Regras de rejeição da Silver e SQL das tabelas de qualidade, fora do notebook para serem testadas com Spark local.

O notebook `03_silver.py` monta um DataFrame com as colunas abaixo e aplica `EXPR_REGRA_VIOLADA`:
  serie_codigo, data_original (texto da API), valor_original (texto da API), data_ref (DATE ou NULL),
  valor (DECIMAL ou NULL), _arquivo_origem.
Cada linha rejeitada recebe UMA regra: a primeira que ela viola, na ordem de `REGRAS_DE_REJEICAO`.
"""

from __future__ import annotations

# (código, nome, condição de violação em SQL, motivo gravado em silver.sgs_rejeitados), na ordem de prioridade.
REGRAS_DE_REJEICAO: list[tuple[str, str, str, str]] = [
    ("R1", "R1 chave sem nulo: data_ref válida", "data_ref IS NULL",
     "data ausente ou fora do formato dd/mm/aaaa"),
    ("R2", "R2 valor numérico", "valor IS NULL",
     "valor ausente ou não numérico"),
    ("R3", "R3 data_ref não está no futuro", "data_ref > current_date()",
     "data de referência no futuro"),
]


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
