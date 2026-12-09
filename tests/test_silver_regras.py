"""Regras de qualidade da Silver que dá para conferir sem Spark: taxa de aprovação, faixas e ordem das regras."""
import re
from pathlib import Path

import pytest
import yaml

from silver_regras import PLAUSIVEL, REGRAS_DE_REJEICAO, expr_motivo, expr_regra_violada, taxa_aprovacao

RAIZ = Path(__file__).resolve().parent.parent


def test_taxa_de_aprovacao():
    assert taxa_aprovacao(3728, 3728) == 100.0
    assert taxa_aprovacao(9, 10) == 90.0
    assert taxa_aprovacao(2, 3) == 66.67
    assert taxa_aprovacao(0, 0) is None                 # sem linha avaliada não existe taxa
    with pytest.raises(ValueError):
        taxa_aprovacao(11, 10)


def test_toda_serie_do_job_tem_faixa_plausivel_justificada():
    bundle = yaml.safe_load((RAIZ / "databricks.yml").read_text(encoding="utf-8"))
    codigos = {int(p.split(":")[0]) for p in bundle["variables"]["series"]["default"].split(",")}
    assert codigos <= set(PLAUSIVEL)
    for minimo, maximo, porque in PLAUSIVEL.values():
        assert minimo < maximo and len(porque) > 40     # limite sem justificativa não vale


def test_regras_de_rejeicao_tem_codigo_unico_motivo_e_viram_um_case_valido():
    codigos = [c for c, _, _, _ in REGRAS_DE_REJEICAO]
    assert len(codigos) == len(set(codigos)) and {"R1", "R2", "R3", "R6", "R7", "R8", "R9"} == set(codigos)
    assert all(m and "'" not in m for _, _, _, m in REGRAS_DE_REJEICAO)   # o motivo entra numa string SQL
    case = expr_regra_violada()
    assert case.startswith("CASE WHEN") and case.endswith("END")
    # integridade da série vem antes de tudo: uma linha de outra série não pode ser avaliada como se fosse desta
    assert re.findall(r"THEN '(R\d)'", case)[0] == "R7"
    assert expr_motivo().count("WHEN") == len(REGRAS_DE_REJEICAO)
