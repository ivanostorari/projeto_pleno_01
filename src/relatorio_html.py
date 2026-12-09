"""Gera o relatório em HTML a partir das tabelas Gold (sem Spark, sem internet, sem JavaScript).

A função `gerar_html` recebe linhas já lidas (listas de dicionários) e devolve uma página única, com CSS e
gráficos SVG embutidos, que abre em qualquer navegador (inclusive offline). Fica fora do notebook para poder
ser testada no computador, com dados inventados.
"""

from __future__ import annotations

from datetime import date, datetime
from html import escape

LARGURA, ALTURA = 760, 300
MARGEM_E, MARGEM_D, MARGEM_S, MARGEM_I = 58, 16, 18, 40


def num(valor) -> float | None:
    return None if valor is None else float(valor)


def fmt(valor, casas: int = 2, sufixo: str = "") -> str:
    """Formato brasileiro: 1.234,56. None vira '—'."""
    if valor is None:
        return "—"
    texto = f"{float(valor):,.{casas}f}".replace(",", "#").replace(".", ",").replace("#", ".")
    return texto + sufixo


def rotulo_mes(mes: date) -> str:
    return f"{mes.month:02d}/{mes.year % 100:02d}"


def _ticks(minimo: float, maximo: float, n: int = 4) -> list[float]:
    if maximo == minimo:
        maximo = minimo + 1
    passo = (maximo - minimo) / n
    return [minimo + i * passo for i in range(n + 1)]


def grafico_linha(meses: list[date], valores: list[float], titulo: str) -> str:
    """Linha do fechamento mensal. Cada ponto tem <title> (aparece ao passar o mouse)."""
    if len(valores) < 2:
        return '<p class="vazio">Dados insuficientes para o gráfico.</p>'
    lo, hi = min(valores), max(valores)
    folga = (hi - lo) * 0.08 or 0.5
    lo, hi = lo - folga, hi + folga
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I

    def x(i):
        return MARGEM_E + larg_util * i / (len(valores) - 1)

    def y(v):
        return MARGEM_S + alt_util * (1 - (v - lo) / (hi - lo))

    partes = [
        f'<svg viewBox="0 0 {LARGURA} {ALTURA}" role="img" aria-label="{escape(titulo)}" class="grafico">',
        f"<title>{escape(titulo)}</title>",
    ]
    for t in _ticks(lo, hi):
        partes.append(
            f'<line class="grade" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>'
            f'<text class="eixo" x="{MARGEM_E - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{fmt(t, 2)}</text>'
        )
    passo_x = max(1, len(meses) // 8)
    for i, m in enumerate(meses):
        if i % passo_x == 0 or i == len(meses) - 1:
            partes.append(
                f'<text class="eixo" x="{x(i):.1f}" y="{ALTURA - 14}" text-anchor="middle">{rotulo_mes(m)}</text>'
            )
    pontos = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(valores))
    partes.append(f'<polyline class="linha" points="{pontos}"/>')
    for i, (m, v) in enumerate(zip(meses, valores, strict=True)):
        partes.append(
            f'<circle class="ponto" cx="{x(i):.1f}" cy="{y(v):.1f}" r="3.2">'
            f"<title>{rotulo_mes(m)}: R$ {fmt(v, 4)}</title></circle>"
        )
    partes.append("</svg>")
    return "".join(partes)


def grafico_linhas(meses: list[date], series: list[tuple[str, str, list]], titulo: str) -> str:
    """Várias linhas no mesmo eixo (em %). series: [(nome, classe CSS, valores)]; valor None interrompe a linha."""
    todos = [v for _, _, valores in series for v in valores if v is not None]
    if len(meses) < 2 or len(todos) < 2:
        return '<p class="vazio">Dados insuficientes para o gráfico.</p>'
    lo, hi = min(0.0, min(todos)), max(todos) * 1.1 or 1.0
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I

    def x(i):
        return MARGEM_E + larg_util * i / (len(meses) - 1)

    def y(v):
        return MARGEM_S + alt_util * (1 - (v - lo) / (hi - lo))

    partes = [
        f'<svg viewBox="0 0 {LARGURA} {ALTURA}" role="img" aria-label="{escape(titulo)}" class="grafico">',
        f"<title>{escape(titulo)}</title>",
    ]
    for t in _ticks(lo, hi):
        partes.append(
            f'<line class="grade" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>'
            f'<text class="eixo" x="{MARGEM_E - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{fmt(t, 1)}%</text>'
        )
    passo_x = max(1, len(meses) // 8)
    for i, m in enumerate(meses):
        if i % passo_x == 0 or i == len(meses) - 1:
            partes.append(
                f'<text class="eixo" x="{x(i):.1f}" y="{ALTURA - 14}" text-anchor="middle">{rotulo_mes(m)}</text>'
            )
    for nome, classe, valores in series:
        trecho = []
        for i, v in enumerate(valores + [None]):
            if v is not None:
                trecho.append(f"{x(i):.1f},{y(v):.1f}")
                continue
            if len(trecho) > 1:
                partes.append(f'<polyline class="linha {classe}" points="{" ".join(trecho)}"/>')
            trecho = []
        ultimo = next(((i, v) for i, v in reversed(list(enumerate(valores))) if v is not None), None)
        if ultimo:
            i, v = ultimo
            partes.append(f'<circle class="ponto {classe}" cx="{x(i):.1f}" cy="{y(v):.1f}" r="3.2">'
                          f"<title>{escape(nome)} em {rotulo_mes(meses[i])}: {fmt(v, 2)}%</title></circle>")
    partes.append("</svg>")
    return "".join(partes)


def grafico_barras(anos: list[dict], titulo: str) -> str:
    """Barras agrupadas por ano: IPCA acumulado x Selic meta média (em %). Ano parcial leva asterisco."""
    anos = [a for a in anos if a["ipca"] is not None or a["selic"] is not None]
    if not anos:
        return '<p class="vazio">Sem dados para o gráfico.</p>'
    topo = max(v for a in anos for v in (a["ipca"], a["selic"]) if v is not None) * 1.15 or 1
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I
    grupo = larg_util / len(anos)
    barra = min(46, grupo * 0.32)

    def y(v):
        return MARGEM_S + alt_util * (1 - v / topo)

    partes = [
        f'<svg viewBox="0 0 {LARGURA} {ALTURA}" role="img" aria-label="{escape(titulo)}" class="grafico">',
        f"<title>{escape(titulo)}</title>",
    ]
    for t in _ticks(0, topo):
        partes.append(
            f'<line class="grade" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>'
            f'<text class="eixo" x="{MARGEM_E - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{fmt(t, 1)}%</text>'
        )
    for i, a in enumerate(anos):
        centro = MARGEM_E + grupo * (i + 0.5)
        for deslocamento, valor, classe, nome in (
            (-barra - 2, a["ipca"], "barra-ipca", "IPCA acumulado"),
            (2, a["selic"], "barra-selic", "Selic meta média"),
        ):
            if valor is None:
                continue
            partes.append(
                f'<rect class="{classe}" x="{centro + deslocamento:.1f}" y="{y(valor):.1f}" width="{barra:.1f}" '
                f'height="{MARGEM_S + alt_util - y(valor):.1f}"><title>{a["ano"]} · {nome}: {fmt(valor, 2)}%</title></rect>'
                f'<text class="valor" x="{centro + deslocamento + barra / 2:.1f}" y="{y(valor) - 5:.1f}" '
                f'text-anchor="middle">{fmt(valor, 1)}</text>'
            )
        marca = "" if a["completo"] else "*"
        partes.append(
            f'<text class="eixo" x="{centro:.1f}" y="{ALTURA - 14}" text-anchor="middle">{a["ano"]}{marca}</text>'
        )
    partes.append("</svg>")
    return "".join(partes)


def _tabela(legenda: str, cabecalho: list[str], linhas: list[list[str]], classe: str = "") -> str:
    if not linhas:
        return '<p class="vazio">Sem dados.</p>'
    cab = "".join(f'<th scope="col">{escape(c)}</th>' for c in cabecalho)
    corpo = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in linha) + "</tr>" for linha in linhas)
    return (
        f'<div class="rolagem"><table class="{classe}"><caption>{escape(legenda)}</caption>'
        f"<thead><tr>{cab}</tr></thead><tbody>{corpo}</tbody></table></div>"
    )


def _cartao(rotulo: str, valor: str, detalhe: str) -> str:
    return (
        f'<div class="cartao"><p class="cartao-rotulo">{escape(rotulo)}</p>'
        f'<p class="cartao-valor">{valor}</p><p class="cartao-detalhe">{escape(detalhe)}</p></div>'
    )


def _periodo(r: dict) -> str:
    """'01/24 a 12/24' a partir de periodo_inicio e periodo_fim (vazio quando o ano não tem IPCA)."""
    if not r.get("periodo_inicio") or not r.get("periodo_fim"):
        return "—"
    return f"{rotulo_mes(r['periodo_inicio'])} a {rotulo_mes(r['periodo_fim'])}"


def _veredito(juro_real) -> str:
    if juro_real is None:
        return '<span class="selo neutro">sem dado</span>'
    if float(juro_real) > 0:
        return '<span class="selo bom">Selic ganhou da inflação</span>'
    return '<span class="selo ruim">Inflação ganhou da Selic</span>'


CSS = """
:root{--fundo:#f7f7f5;--cartao:#fff;--texto:#1d1f23;--suave:#5b6068;--borda:#dcdcd6;--linha:#1f5fbf;
--ipca:#c2410c;--selic:#1f5fbf;--bom:#116b3a;--bom-f:#e3f4ea;--ruim:#a31d1d;--ruim-f:#fbe7e7;--aviso:#7a4b00;--aviso-f:#fff1d6}
@media (prefers-color-scheme:dark){:root{--fundo:#14161a;--cartao:#1d2026;--texto:#eceef1;--suave:#a5abb4;
--borda:#343944;--linha:#6ea8ff;--ipca:#ff9a62;--selic:#6ea8ff;--bom:#6fdc9b;--bom-f:#14301f;--ruim:#ff8f8f;
--ruim-f:#391818;--aviso:#ffd58a;--aviso-f:#3a2c10}}
*{box-sizing:border-box}
body{margin:0;background:var(--fundo);color:var(--texto);font:16px/1.55 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
main{max-width:980px;margin:0 auto;padding:28px 18px 56px}
h1{font-size:1.7rem;margin:0 0 4px}h2{font-size:1.2rem;margin:36px 0 10px}
.sub{color:var(--suave);margin:0 0 18px}
.aviso{background:var(--aviso-f);color:var(--aviso);border:1px solid var(--aviso);border-radius:10px;padding:10px 14px;margin:14px 0;font-weight:600}
.cartoes{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;margin:18px 0}
.cartao{background:var(--cartao);border:1px solid var(--borda);border-radius:12px;padding:14px 16px}
.cartao p{margin:0}.cartao-rotulo{color:var(--suave);font-size:.85rem}
.cartao-valor{font-size:1.6rem;font-weight:700;margin:2px 0}.cartao-detalhe{color:var(--suave);font-size:.85rem}
.painel{background:var(--cartao);border:1px solid var(--borda);border-radius:12px;padding:12px;overflow-x:auto}
.grafico{width:100%;min-width:600px;height:auto;display:block}
.grade{stroke:var(--borda);stroke-width:1}.eixo{fill:var(--suave);font-size:11px}
.linha{fill:none;stroke:var(--linha);stroke-width:2.2}.ponto{fill:var(--linha)}
.barra-ipca{fill:var(--ipca)}.barra-selic{fill:var(--selic)}.linha.serie-ipca{stroke:var(--ipca)}.linha.serie-selic{stroke:var(--selic)}.ponto.serie-ipca{fill:var(--ipca)}.ponto.serie-selic{fill:var(--selic)}.valor{fill:var(--texto);font-size:10.5px}
.legenda{display:flex;gap:18px;flex-wrap:wrap;color:var(--suave);font-size:.9rem;margin:8px 4px 0}
.legenda i{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:6px;vertical-align:-1px}
.rolagem{overflow-x:auto;background:var(--cartao);border:1px solid var(--borda);border-radius:12px}
table{border-collapse:collapse;width:100%;font-size:.93rem}
caption{text-align:left;padding:10px 12px;color:var(--suave);font-size:.85rem}
th,td{padding:8px 12px;border-top:1px solid var(--borda);text-align:right;white-space:nowrap}
th:first-child,td:first-child{text-align:left}td.texto,th.texto{text-align:left;white-space:normal}
table.dq{min-width:640px}table.dq td,table.dq th{text-align:left;white-space:normal}table.dq td:nth-child(3){text-align:right}
thead th{border-top:0;color:var(--suave);font-weight:600}
.selo{display:inline-block;padding:2px 9px;border-radius:999px;font-size:.8rem;font-weight:600}
.selo.bom{background:var(--bom-f);color:var(--bom)}.selo.ruim{background:var(--ruim-f);color:var(--ruim)}
.selo.neutro{background:var(--borda);color:var(--suave)}
.nota{color:var(--suave);font-size:.88rem;margin:8px 4px 0}.vazio{color:var(--suave);padding:12px}
footer{margin-top:44px;color:var(--suave);font-size:.85rem;border-top:1px solid var(--borda);padding-top:14px}
a{color:var(--linha)}
"""


def _status_execucao(execucao: list[dict]) -> tuple[str, str]:
    """(selo, detalhe) da execução a partir das linhas de silver.pipeline_execucoes."""
    if not execucao:
        return '<span class="selo neutro">sem registro</span>', "execução fora do Job ou sem auditoria"
    falhas = [e["tarefa"] for e in execucao if e["status"] != "SUCESSO"]
    if falhas:
        return '<span class="selo ruim">com falhas</span>', "tarefas sem sucesso: " + ", ".join(falhas)
    return '<span class="selo bom">sucesso</span>', f"{len(execucao)} tarefa(s) concluída(s) até o relatório"


def _secao_qualidade(metricas: list[dict]) -> tuple[list[str], str]:
    """Cartões de total processado/aprovado/rejeitado/taxa e a tabela por série (silver.dq_metricas)."""
    if not metricas:
        return [], '<p class="vazio">Sem métricas de qualidade.</p>'
    avaliados = sum(int(m["avaliados"]) for m in metricas)
    aprovados = sum(int(m["aprovados"]) for m in metricas)
    rejeitados = sum(int(m["rejeitados"]) for m in metricas)
    taxa = aprovados / avaliados * 100 if avaliados else None
    cartoes = [
        _cartao("Total processado", fmt(avaliados, 0), "linhas da Bronze avaliadas nesta execução"),
        _cartao("Aprovados", fmt(aprovados, 0), "passaram em todas as regras de rejeição"),
        _cartao("Rejeitados", fmt(rejeitados, 0), "detalhe em silver.sgs_rejeitados"),
        _cartao("Taxa de aprovação", fmt(taxa, 2, "%"), "aprovados ÷ avaliados"),
    ]
    tabela = _tabela(
        "silver.dq_metricas: qualidade por série nesta execução",
        ["Série", "Avaliados", "Aprovados", "Rejeitados", "Fora do plausível", "Taxa de aprovação"],
        [[str(m["serie_codigo"]), fmt(m["avaliados"], 0), fmt(m["aprovados"], 0), fmt(m["rejeitados"], 0),
          fmt(m["marcados_implausiveis"], 0), fmt(m["taxa_aprovacao_pct"], 2, "%")]
         for m in sorted(metricas, key=lambda m: m["serie_codigo"])])
    return cartoes, tabela


def _data(valor) -> str:
    return valor.strftime("%d/%m/%Y") if isinstance(valor, date) else "—"


def gerar_html(dolar: list[dict], juro: list[dict], qualidade: list[dict], meta: dict, *,
               mensal: list[dict] | None = None, metricas: list[dict] | None = None,
               execucao: list[dict] | None = None, fontes: list[dict] | None = None) -> str:
    """dolar: linhas de gold.dolar_mensal · juro: gold.juro_real_anual · qualidade: silver.dq_resultados (última execução)
    meta: catalogo, gerado_em (datetime) e, opcionalmente, aviso (texto em destaque) e job_run_id.
    Opcionais: mensal (gold.selic_ipca_mensal), metricas (silver.dq_metricas da execução),
    execucao (silver.pipeline_execucoes da execução) e fontes (período e última data de cada série na Silver)."""
    dolar = sorted(dolar, key=lambda r: r["mes"])
    juro = sorted(juro, key=lambda r: r["ano"])
    mensal = sorted(mensal or [], key=lambda r: r["mes"])
    execucao = sorted(execucao or [], key=lambda r: (r.get("inicio") is None, r.get("inicio") or datetime.min))
    fontes = sorted(fontes or [], key=lambda r: r["serie_codigo"])

    selo, detalhe_status = _status_execucao(execucao)
    ultima_data = max((f["ate"] for f in fontes if f.get("ate")), default=None)
    cartoes_dq, tabela_metricas = _secao_qualidade(metricas or [])
    cartoes_execucao = [
        f'<div class="cartao"><p class="cartao-rotulo">Status da execução</p><p class="cartao-valor">{selo}</p>'
        f'<p class="cartao-detalhe">{escape(detalhe_status)}</p></div>',
        _cartao("Última atualização dos dados", _data(ultima_data), "data mais recente entre as séries"),
    ] + cartoes_dq

    meses_12 = mensal[-36:]
    grafico3 = grafico_linhas(
        [r["mes"] for r in meses_12],
        [("Meta Selic no fim do mês", "serie-selic", [num(r["selic_meta_fim_mes_pct"]) for r in meses_12]),
         ("IPCA acumulado em 12 meses", "serie-ipca", [num(r["ipca_12m_pct"]) for r in meses_12])],
        "Meta Selic e IPCA acumulado em 12 meses, em porcentagem") if mensal else '<p class="vazio">Sem dados.</p>'
    tabela_mensal = _tabela(
        "gold.selic_ipca_mensal: últimos 12 meses",
        ["Mês", "IPCA do mês", "IPCA em 12 meses", "Meta Selic no fim do mês"],
        [[rotulo_mes(r["mes"]), fmt(r["ipca_mensal_pct"], 2, "%"), fmt(r["ipca_12m_pct"], 2, "%"),
          fmt(r["selic_meta_fim_mes_pct"], 2, "%")] for r in reversed(mensal[-12:])]) if mensal else ""
    tabela_fontes = _tabela(
        "Fontes e períodos usados nos indicadores (API SGS, Banco Central do Brasil)",
        ["Série", "Nome", "De", "Até (última atualização)", "Linhas na Silver"],
        [[str(f["serie_codigo"]), escape(str(f["serie_nome"])), _data(f.get("de")), _data(f.get("ate")),
          fmt(f["linhas"], 0)] for f in fontes]) if fontes else '<p class="vazio">Sem dados de fontes.</p>'
    tabela_execucao = _tabela(
        f"silver.pipeline_execucoes: execução {meta.get('job_run_id', '—')}",
        ["Tarefa", "Status", "Duração", "Lidos", "Gravados", "Rejeitados"],
        [[escape(str(e["tarefa"])), escape(str(e["status"])), fmt(e.get("duracao_s"), 1, " s"),
          fmt(e.get("registros_lidos"), 0), fmt(e.get("registros_gravados"), 0), fmt(e.get("registros_rejeitados"), 0)]
         for e in execucao]) if execucao else '<p class="vazio">Sem registro de execução (notebook rodado fora do Job).</p>'

    cartoes = []
    if dolar:
        ultimo = dolar[-1]
        cartoes.append(_cartao("Dólar (venda) no fechamento", "R$ " + fmt(ultimo["fechamento"], 4),
                               f"mês {rotulo_mes(ultimo['mes'])}"))
        cartoes.append(_cartao("Variação do fechamento no mês", fmt(ultimo["variacao_pct_fechamento_mes"], 2, "%"),
                               "contra o mês anterior"))
    completos = [a for a in juro if a["ano_completo"]]
    if completos:
        a = completos[-1]
        cartoes.append(_cartao(f"Juro real em {a['ano']}", fmt(a["juro_real_pct"], 2, "%"),
                               f"Selic {fmt(a['selic_acumulada_periodo_pct'], 2, '%')} · IPCA {fmt(a['ipca_acumulado_pct'], 2, '%')} no ano"))

    grafico1 = grafico_linha([r["mes"] for r in dolar], [num(r["fechamento"]) for r in dolar],
                             "Dólar (venda), fechamento mensal em reais") if dolar else '<p class="vazio">Sem dados.</p>'
    grafico2 = grafico_barras(
        [{"ano": r["ano"], "ipca": num(r["ipca_acumulado_pct"]), "selic": num(r["selic_acumulada_periodo_pct"]),
          "completo": bool(r["ano_completo"])} for r in juro],
        "IPCA acumulado e Selic acumulada no mesmo período, por ano, em porcentagem")

    tabela_juro = _tabela(
        "gold.juro_real_anual: a Selic ganhou da inflação em cada ano?",
        ["Ano", "Período", "IPCA acumulado", "Selic no período", "Juro real (Fisher)", "Selic meta média", "Resultado"],
        [[str(r["ano"]) + ("" if r["ano_completo"] else "*"), _periodo(r), fmt(r["ipca_acumulado_pct"], 2, "%"),
          fmt(r["selic_acumulada_periodo_pct"], 2, "%"), fmt(r["juro_real_pct"], 2, "%"),
          fmt(r["selic_meta_media_pct"], 2, "%"), _veredito(r["juro_real_pct"])] for r in reversed(juro)])
    tabela_dolar = _tabela(
        "gold.dolar_mensal: últimos 12 meses",
        ["Mês", "Cotações", "Média", "Mínimo", "Máximo", "Fechamento", "Variação no mês"],
        [[rotulo_mes(r["mes"]), str(r["n_cotacoes"]), fmt(r["media"], 4), fmt(r["minimo"], 4), fmt(r["maximo"], 4),
          fmt(r["fechamento"], 4), fmt(r["variacao_pct_fechamento_mes"], 2, "%")] for r in reversed(dolar[-12:])])
    tabela_dq = _tabela(
        "silver.dq_resultados: regras de qualidade da última execução",
        ["Regra", "Série", "Linhas que violam", "O que acontece com elas"],
        [[escape(str(q["regra"])), str(q["serie_codigo"]) if q["serie_codigo"] else "todas", str(q["linhas_violadoras"]),
          escape(str(q["decisao"]))] for q in qualidade], classe="dq")

    aviso = f'<div class="aviso" role="note">{escape(meta["aviso"])}</div>' if meta.get("aviso") else ""
    gerado = meta["gerado_em"].strftime("%d/%m/%Y %H:%M") if isinstance(meta["gerado_em"], datetime) else str(meta["gerado_em"])

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Lakehouse SGS · dólar, Selic e inflação</title>
<style>{CSS}</style>
</head>
<body>
<main>
<h1>O dólar e os juros estão acompanhando a inflação?</h1>
<p class="sub">Relatório gerado a partir das tabelas Gold do catálogo <strong>{escape(meta["catalogo"])}</strong>.
Fonte: API SGS do Banco Central do Brasil.</p>
{aviso}
<section aria-label="Indicadores"><div class="cartoes">{"".join(cartoes) or '<p class="vazio">Sem dados.</p>'}</div></section>

<h2>Esta execução</h2>
<section aria-label="Execução e qualidade"><div class="cartoes">{"".join(cartoes_execucao)}</div></section>

<h2>Como o dólar variou mês a mês</h2>
<div class="painel">{grafico1}</div>
<p class="nota">Fechamento = última cotação do mês (dólar venda, R$ por US$). Cotações marcadas como fora do intervalo plausível não entram.</p>
{tabela_dolar}

<h2>A Selic ganhou da inflação em cada ano?</h2>
<div class="painel">{grafico2}</div>
<div class="legenda"><span><i style="background:var(--ipca)"></i>IPCA acumulado no ano</span>
<span><i style="background:var(--selic)"></i>Selic acumulada nos mesmos meses</span></div>
<p class="nota">Juro real (relação de Fisher) = (1 + Selic no período) ÷ (1 + IPCA no período) − 1, com a meta Selic
capitalizada dia a dia só nos meses com IPCA publicado. A série 432 é a <em>meta</em> do Copom, não a taxa efetiva:
o resultado é uma aproximação do juro real realizado. * ano parcial (menos de 12 meses de IPCA).</p>
{tabela_juro}

<h2>Como a Selic e a inflação evoluíram mês a mês</h2>
<div class="painel">{grafico3}</div>
<div class="legenda"><span><i style="background:var(--selic)"></i>Meta Selic no fim do mês (% a.a.)</span>
<span><i style="background:var(--ipca)"></i>IPCA acumulado em 12 meses</span></div>
<p class="nota">Últimos 36 meses. O IPCA em 12 meses só aparece quando há os 12 meses de dado.</p>
{tabela_mensal}

<h2>Qualidade dos dados (Silver)</h2>
{tabela_metricas}
<p class="nota">Linhas rejeitadas ficam em <code>silver.sgs_rejeitados</code> com o valor original, a regra e o motivo.</p>
{tabela_dq}

<h2>Execução do pipeline</h2>
{tabela_execucao}

<h2>Fontes e períodos</h2>
{tabela_fontes}

<footer>Gerado em {escape(gerado)} (UTC) · Pipeline: API → landing → bronze → silver → gold → este relatório ·
Dados: <a href="https://dadosabertos.bcb.gov.br/">Banco Central do Brasil, Dados Abertos</a>.</footer>
</main>
</body>
</html>
"""
