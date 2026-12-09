"""Testes do HTML: formato dos números, escape de texto, estrutura da página e coerência dos arquivos de docs/."""

import re
import sys
from datetime import date, datetime
from decimal import Decimal
from html.parser import HTMLParser
from pathlib import Path

import pytest

from relatorio_html import fmt, gerar_html, grafico_barras, grafico_juro_real, grafico_linha, rotulo_mes

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ / "scripts"))
import gerar_exemplo  # noqa: E402

META = {"catalogo": "lakehouse_sgs", "gerado_em": datetime(2026, 12, 8, 9, 30)}
VAZIAS = ("area", "base", "br", "col", "hr", "img", "input", "link", "meta", "path", "circle", "rect", "line", "polyline")


class Verificador(HTMLParser):
    """Confere que todas as tags abertas foram fechadas e junta o que a página tem de relevante."""

    def __init__(self):
        super().__init__()
        self.pilha, self.tags, self.texto = [], [], []

    def handle_starttag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))
        if tag not in VAZIAS:
            self.pilha.append(tag)

    def handle_startendtag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))

    def handle_endtag(self, tag):
        if tag in VAZIAS:
            return
        assert self.pilha and self.pilha[-1] == tag, f"</{tag}> fecha {self.pilha[-1:] or 'nada'}"
        self.pilha.pop()

    def handle_data(self, dado):
        self.texto.append(dado)


def analisar(html: str) -> Verificador:
    v = Verificador()
    v.feed(html)
    assert v.pilha == [], f"tags sem fechar: {v.pilha}"
    return v


def dolar(mes, fechamento, variacao=None):
    return {"mes": mes, "n_cotacoes": 20, "media": Decimal("5.1"), "minimo": Decimal("5.0"), "maximo": Decimal("5.3"),
            "fechamento": Decimal(str(fechamento)), "variacao_pct_fechamento_mes": variacao}


def juro(ano, ipca, selic, completo=True, meses=12):
    """selic = Selic acumulada nos mesmos meses do IPCA (é o que entra no juro real pela relação de Fisher)."""
    real = None if ipca is None or selic is None else Decimal(str(round(((1 + selic / 100) / (1 + ipca / 100) - 1) * 100, 2)))
    return {"ano": ano, "meses_ipca": meses, "dias_selic": 5, "dias_selic_periodo": 5,
            "periodo_inicio": date(ano, 1, 1), "periodo_fim": date(ano, meses, 28),
            "ipca_acumulado_pct": None if ipca is None else Decimal(str(ipca)),
            "selic_acumulada_periodo_pct": None if selic is None else Decimal(str(selic)), "juro_real_pct": real,
            "selic_meta_media_pct": None if selic is None else Decimal(str(selic)), "selic_meta_fim_pct": selic,
            "juro_real_aprox_pct": real, "ano_completo": completo}


DQ = [{"regra": "R1 chave sem nulo", "serie_codigo": 1, "linhas_violadoras": 3, "decisao": "saem da Silver"}]


def test_formato_brasileiro():
    assert fmt(1234.5) == "1.234,50"
    assert fmt(Decimal("5.8385"), 4) == "5,8385"
    assert fmt(-4.29, 2, "%") == "-4,29%"
    assert fmt(None) == "—"
    assert rotulo_mes(date(2026, 3, 1)) == "03/26"


def test_pagina_completa_e_bem_formada():
    html = gerar_html([dolar(date(2026, 1, 1), 5.0), dolar(date(2026, 2, 1), 5.5, Decimal("10.00"))],
                      [juro(2025, 4.5, 12.0), juro(2026, 3.0, 13.0, completo=False, meses=5)], DQ, META)
    assert html.startswith("<!DOCTYPE html>") and '<html lang="pt-BR">' in html
    v = analisar(html)
    textos = " ".join(v.texto)
    assert "R$ 5,5000" in textos and "10,00%" in textos        # cartões usam o último mês
    assert "Selic ganhou da inflação" in textos and "2026*" in textos and "08/12/2026 09:30" in textos
    assert sum(1 for t, a in v.tags if t == "svg" and a.get("role") == "img") == 3   # juro real, IPCA x Selic, dólar
    assert sum(1 for t, _ in v.tags if t == "table") == 3


def test_sem_recursos_externos_nem_javascript():
    html = gerar_html([dolar(date(2026, 1, 1), 5.0), dolar(date(2026, 2, 1), 5.1)], [juro(2025, 4.0, 12.0)], DQ, META)
    v = analisar(html)
    assert not [t for t, _ in v.tags if t in {"script", "iframe", "link"}]
    assert not [a for t, a in v.tags if "src" in a]
    assert not re.search(r"\bon\w+=", html)
    assert re.findall(r'href="(https?://[^"]+)"', html) == ["https://dadosabertos.bcb.gov.br/"]


def test_texto_vindo_dos_dados_e_escapado():
    perigoso = [{"regra": "<script>alert(1)</script>", "serie_codigo": 1, "linhas_violadoras": 0, "decisao": "a & b"}]
    meta = {**META, "catalogo": '"><img src=x>', "aviso": "<b>aviso</b>"}
    html = gerar_html([dolar(date(2026, 1, 1), 5.0), dolar(date(2026, 2, 1), 5.1)], [juro(2025, 4.0, 12.0)], perigoso, meta)
    assert "<script>" not in html and "<img" not in html and "<b>aviso" not in html
    assert "&lt;script&gt;" in html and "a &amp; b" in html
    analisar(html)


def test_veredito_ganhou_e_perdeu():
    html = gerar_html([], [juro(2024, 4.0, 10.0), juro(2023, 6.0, 4.0)], [], META)
    assert "Selic ganhou da inflação" in html and "Inflação ganhou da Selic" in html


def test_veredito_usa_o_juro_real_de_fisher_e_nao_a_media_anual():
    """Ano parcial: a média anual da meta (aprox.) daria positivo, mas no mesmo período a inflação ganhou."""
    ano = {**juro(2026, 4.0, 3.0, completo=False, meses=10), "juro_real_aprox_pct": Decimal("9.50")}
    html = gerar_html([], [ano], [], META)
    assert 'class="selo ruim"' in html and 'class="selo bom"' not in html
    assert "01/26 a 10/26" in html and "relação de Fisher" in html


def test_sem_dados_nao_quebra():
    html = gerar_html([], [], [], META)
    analisar(html)
    assert "Sem dados" in html


def test_dados_ausentes_viram_traco():
    html = gerar_html([dolar(date(2026, 1, 1), 5.0)], [juro(2025, None, 12.0)], [], META)
    analisar(html)
    assert "—" in html and "sem dado" in html


def test_graficos_degradam_com_pouco_dado():
    assert "insuficientes" in grafico_linha([date(2026, 1, 1)], [5.0], "t")
    assert "Sem dados" in grafico_barras([], "t")
    svg = grafico_linha([date(2026, 1, 1), date(2026, 2, 1)], [5.0, 5.0], "valores iguais")   # sem divisão por zero
    assert svg.count("<circle") == 2


def test_aviso_so_aparece_quando_informado():
    base = gerar_html([], [], [], META)
    com = gerar_html([], [], [], {**META, "aviso": "DADOS FICTÍCIOS"})
    assert 'role="note"' not in base and 'role="note"' in com and "DADOS FICTÍCIOS" in com


def test_exemplo_em_docs_esta_atualizado_e_marcado_como_ficticio():
    arquivo = RAIZ / "docs" / "exemplo_relatorio.html"
    atual = arquivo.read_text(encoding="utf-8")
    assert atual == gerar_exemplo.gerar(), "docs/exemplo_relatorio.html desatualizado: rode python scripts/gerar_exemplo.py"
    assert "EXEMPLO COM DADOS FICTÍCIOS" in atual
    analisar(atual)


def test_pagina_do_projeto_e_bem_formada_e_aponta_para_arquivos_que_existem():
    texto = (RAIZ / "docs" / "index.html").read_text(encoding="utf-8")
    analisar(texto)
    caminhos = set(re.findall(r"<code>((?:src|resources|tests|docs|scripts)/[\w./]+|databricks\.yml|README\.md|\.gitignore)</code>", texto))
    assert len(caminhos) >= 10
    for caminho in caminhos:
        assert (RAIZ / caminho).exists(), f"docs/index.html cita {caminho}, que não existe"
    for destino in re.findall(r'href="([^"#:]+)"', texto):
        assert (RAIZ / "docs" / destino).exists(), f"link quebrado: {destino}"


@pytest.mark.parametrize("arquivo", ["exemplo_relatorio.html", "index.html", "relatorio.html"])
def test_paginas_nao_tem_cara_de_segredo(arquivo):
    texto = (RAIZ / "docs" / arquivo).read_text(encoding="utf-8")
    assert not re.search(r"(api[_-]?key|token|secret|senha|password)\s*[:=]", texto, re.I)


EXTRAS = {
    "mensal": [{"mes": date(2026, m, 1), "ipca_mensal_pct": Decimal("0.4"),
                "ipca_12m_pct": None if m < 3 else Decimal("4.5"), "selic_meta_fim_mes_pct": Decimal("15")}
               for m in range(1, 6)],
    "metricas": [{"serie_codigo": 1, "avaliados": 100, "aprovados": 98, "rejeitados": 2, "marcados_implausiveis": 1,
                  "taxa_aprovacao_pct": Decimal("98.00")},
                 {"serie_codigo": 433, "avaliados": 100, "aprovados": 100, "rejeitados": 0, "marcados_implausiveis": 0,
                  "taxa_aprovacao_pct": Decimal("100.00")}],
    "execucao": [{"tarefa": "silver", "status": "SUCESSO", "inicio": datetime(2026, 12, 9, 15), "duracao_s": 31.0,
                  "registros_lidos": 200, "registros_gravados": 0, "registros_rejeitados": 2}],
    "fontes": [{"serie_codigo": 433, "serie_nome": "ipca_mensal", "de": date(2021, 1, 1), "ate": date(2026, 10, 1),
                "linhas": 70}],
}


def test_relatorio_mostra_totais_taxa_status_evolucao_e_fontes():
    html = gerar_html([dolar(date(2026, 1, 1), 5.0), dolar(date(2026, 2, 1), 5.5)], [juro(2025, 4.5, 12.0)], DQ,
                      {**META, "job_run_id": "999"}, **EXTRAS)
    v = analisar(html)
    textos = " ".join(v.texto)
    assert "Total processado" in textos and "200" in textos and "Rejeitados" in textos
    assert "99,00%" in textos                                   # taxa geral: 198 ÷ 200
    assert "sucesso" in textos and "execução 999" in textos
    assert "01/10/2026" in textos                               # última atualização = data mais recente das séries
    assert "Meta Selic e IPCA acumulado em 12 meses" in html and "serie-ipca" in html and "serie-selic" in html
    assert "Fontes e períodos" in textos and "01/01/2021" in textos
    assert sum(1 for t, a in v.tags if t == "svg" and a.get("role") == "img") == 4


def test_status_com_falha_aparece_em_destaque():
    falha = {**EXTRAS, "execucao": [{**EXTRAS["execucao"][0], "status": "FALHA"}]}
    html = gerar_html([], [], [], META, **falha)
    assert "com falhas" in html and "tarefas sem sucesso: silver" in html


def test_grafico_de_linhas_interrompe_onde_falta_valor():
    from relatorio_html import grafico_linhas
    meses = [date(2026, m, 1) for m in range(1, 6)]
    svg = grafico_linhas(meses, [("x", "serie-ipca", [1.0, 2.0, None, 3.0, 4.0])], "t")
    assert svg.count("<polyline") == 2                          # dois trechos: antes e depois do buraco
    assert "insuficientes" in grafico_linhas(meses[:1], [("x", "c", [1.0])], "t")


def test_mes_em_andamento_mostra_ultima_cotacao_e_nao_fechamento():
    """Prioridade 1 da análise: no mês corrente, o valor é a última cotação (com a data), não o fechamento."""
    parcial = {**dolar(date(2026, 12, 1), 5.4123, Decimal("-1.20")), "mes_completo": False,
               "ultima_cotacao_em": date(2026, 12, 9)}
    fechado = {**dolar(date(2026, 11, 1), 5.4780), "mes_completo": True, "ultima_cotacao_em": date(2026, 11, 30)}
    html = gerar_html([fechado, parcial], [], [], META)
    textos = " ".join(analisar(html).texto)
    assert "Dólar · última cotação em 09/12" in textos and "variação no mês até 09/12: -1,20%" in textos
    assert "parcial até 09/12" in textos                       # a linha da tabela também avisa
    assert "fechamento de 12/26" not in textos
    assert 'class="ponto fim parcial"' in html                  # ponto vazado no gráfico
    so_fechado = gerar_html([dolar(date(2026, 10, 1), 5.3), fechado], [], [], META)
    assert "Dólar · fechamento de 11/26" in so_fechado and "parcial até" not in so_fechado


def test_revisao_rejeitada_aparece_sinalizada():
    """Prioridade 2 da análise: quem usa o valor vê que a revisão mais nova foi rejeitada."""
    revisao = {"serie_codigo": 1, "data_ref": date(2026, 12, 1), "valor_em_uso": Decimal("5.40"),
               "valor_rejeitado": "5,4x", "regra_violada": "R2", "motivo_rejeicao": "valor não numérico"}
    com = gerar_html([], [], [], META, revisoes=[revisao])
    textos = " ".join(analisar(com).texto)
    assert "Revisão mais recente rejeitada em 1 data(s)" in textos and "5,4000" in textos and "5,4x" in textos
    sem = gerar_html([], [], [], META, revisoes=[])
    assert "Nenhuma revisão recente foi rejeitada" in sem
    assert "Revisão mais recente" not in gerar_html([], [], [], META)   # tabela não informada: não afirma nada


def test_grafico_de_juro_real_separa_quem_ganhou_e_quem_perdeu():
    svg = grafico_juro_real([{"ano": 2021, "juro": -5.04, "completo": True},
                             {"ano": 2026, "juro": 7.49, "completo": False}], "t")
    assert svg.count('class="barra-perdeu"') == 1 and svg.count('class="barra-ganhou parcial"') == 1
    assert "-5,04%" in svg and "+7,49%" in svg and "2026*" in svg
    assert "Sem dados" in grafico_juro_real([], "t")


def test_frase_resposta_resume_os_anos():
    html = gerar_html([], [juro(2021, 10.06, 4.51), juro(2022, 5.78, 12.54), juro(2026, 4.10, 11.89, completo=False, meses=10)],
                      [], META)
    assert "A Selic <strong>perdeu</strong> da inflação em 2021 e <strong>ganhou</strong> em 2022 e 2026 (parcial)." in html
