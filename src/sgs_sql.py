"""Expressões de conversão da Silver, fora do notebook para poderem ser testadas com Spark local.
(Os SQLs da Gold ficam visíveis dentro de 04_gold.py; os testes leem os SELECTs de lá.)
"""

# Conversões da Silver: o que não converte vira NULL (e é contado na regra de qualidade, não escondido).
EXPR_DATA = "CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)"
EXPR_VALOR = "try_cast(valor AS DECIMAL(18,6))"

# Hora da extração, lida do nome do arquivo da landing (`extracao=20261208T101500Z.jsonl`).
# É ela que desempata a mesma (série, data) vinda de extrações diferentes: `_ingestao_ts` é igual para
# todas as linhas de uma mesma escrita da bronze e não serve para isso.
EXPR_EXTRACAO_TS = (
    "try_to_timestamp(replace(regexp_extract(_arquivo_origem, 'extracao=([0-9]{8}T[0-9]{6})Z', 1), 'T', ''),"
    " 'yyyyMMddHHmmss')"
)
