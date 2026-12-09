"""Gera o relatório em HTML a partir das tabelas Gold (sem Spark, sem internet, sem JavaScript).

A função `gerar_html` recebe linhas já lidas (listas de dicionários) e devolve uma página única, com CSS e
gráficos SVG embutidos, que abre em qualquer navegador (inclusive offline e dentro do `displayHTML` do Databricks).
A interação é só CSS + SVG: passar o mouse sobre um gráfico destaca o mês/ano e mostra os valores (dica nativa).
Fica fora do notebook para poder ser testada no computador, com dados inventados.

Cores das séries (validadas para daltonismo nos modos claro e escuro): Selic = azul, IPCA = laranja,
dólar = verde-água. Juro real positivo = azul, negativo = vermelho (polaridade). Os valores também aparecem
escritos (rótulos e tabelas), então a cor nunca é a única forma de ler o dado.
"""

from __future__ import annotations

import math
from datetime import date, datetime
from html import escape

LARGURA, ALTURA = 760, 270
MARGEM_E, MARGEM_D, MARGEM_S, MARGEM_I = 58, 74, 22, 40


def num(valor) -> float | None:
    return None if valor is None else float(valor)


def fmt(valor, casas: int = 2, sufixo: str = "", sinal: bool = False) -> str:
    """Formato brasileiro: 1.234,56. None vira '—'. sinal=True põe '+' nos positivos."""
    if valor is None:
        return "—"
    texto = f"{float(valor):{'+' if sinal else ''},.{casas}f}".replace(",", "#").replace(".", ",").replace("#", ".")
    return texto + sufixo


def rotulo_mes(mes: date) -> str:
    return f"{mes.month:02d}/{mes.year % 100:02d}"


def _data(valor) -> str:
    return valor.strftime("%d/%m/%Y") if isinstance(valor, date) else "—"


def _dia_mes(valor) -> str:
    return valor.strftime("%d/%m") if isinstance(valor, date) else "—"


def _ticks(minimo: float, maximo: float, n: int = 4) -> list[float]:
    """Marcas "redondas" (passo 1, 2, 2,5 ou 5 × 10^k) que cobrem de minimo a maximo."""
    if maximo == minimo:
        maximo = minimo + 1
    bruto = (maximo - minimo) / n
    escala = 10 ** math.floor(math.log10(bruto))
    passo = next(m * escala for m in (1, 2, 2.5, 5, 10) if m * escala >= bruto)
    inicio = math.floor(minimo / passo + 1e-9) * passo
    marcas = [inicio]
    while marcas[-1] < maximo - 1e-9:
        marcas.append(marcas[-1] + passo)
    return [round(m, 10) for m in marcas]


def _abre_svg(titulo: str, classe: str = "") -> list[str]:
    return [f'<svg viewBox="0 0 {LARGURA} {ALTURA}" role="img" aria-label="{escape(titulo)}" class="grafico {classe}">',
            f"<title>{escape(titulo)}</title>"]


def _grade(y, ticks: list[float], casas: int, sufixo: str) -> list[str]:
    # Casas mínimas para as marcas não repetirem o mesmo texto (ex.: 0,25 não vira 0).
    casas = max(casas, next(c for c in (0, 1, 2, 3) if all(abs(t * 10 ** c - round(t * 10 ** c)) < 1e-6 for t in ticks)))
    return [f'<line class="grade" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{y(t):.1f}" y2="{y(t):.1f}"/>'
            f'<text class="eixo" x="{MARGEM_E - 8}" y="{y(t) + 4:.1f}" text-anchor="end">{fmt(t, casas)}{sufixo}</text>'
            for t in ticks]


def _eixo_meses(meses: list[date], x) -> list[str]:
    passo = max(1, len(meses) // 8)
    return [f'<text class="eixo" x="{x(i):.1f}" y="{ALTURA - 14}" text-anchor="middle">{rotulo_mes(m)}</text>'
            for i, m in enumerate(meses) if i % passo == 0 or i == len(meses) - 1]


def _alvos(n: int, x, dicas: list[str]) -> list[str]:
    """Uma faixa invisível por ponto: ao passar o mouse aparece a linha-guia e a dica com os valores."""
    larg_util = LARGURA - MARGEM_E - MARGEM_D
    faixa = larg_util / max(n - 1, 1)
    topo, base = MARGEM_S, ALTURA - MARGEM_I
    return [f'<g class="alvo"><title>{escape(dicas[i])}</title>'
            f'<rect x="{x(i) - faixa / 2:.1f}" y="{topo}" width="{faixa:.1f}" height="{base - topo}"/>'
            f'<line class="guia" x1="{x(i):.1f}" x2="{x(i):.1f}" y1="{topo}" y2="{base}"/></g>'
            for i in range(n)]


def grafico_linha(meses: list[date], valores: list[float], titulo: str, *, parcial: bool = False,
                  rotulo_fim: str | None = None) -> str:
    """Linha do dólar (R$). O último ponto ganha marcador e rótulo; parcial=True marca o mês em andamento."""
    if len(valores) < 2:
        return '<p class="vazio">Dados insuficientes para o gráfico.</p>'
    lo, hi = min(valores), max(valores)
    folga = (hi - lo) * 0.08 or 0.5
    marcas = _ticks(lo - folga, hi + folga)
    lo, hi = marcas[0], marcas[-1]
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I

    def x(i):
        return MARGEM_E + larg_util * i / (len(valores) - 1)

    def y(v):
        return MARGEM_S + alt_util * (1 - (v - lo) / (hi - lo))

    partes = _abre_svg(titulo, "serie-dolar") + _grade(y, marcas, 2, "") + _eixo_meses(meses, x)
    pontos = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(valores))
    base = ALTURA - MARGEM_I
    partes.append(f'<path class="area" d="M{x(0):.1f},{base} L{pontos.replace(" ", " L")} L{x(len(valores) - 1):.1f},{base} Z"/>')
    partes.append(f'<polyline class="linha" points="{pontos}"/>')
    dicas = [f"{rotulo_mes(m)}: R$ {fmt(v, 4)}" for m, v in zip(meses, valores, strict=True)]
    if parcial:
        dicas[-1] += " (mês em andamento: última cotação, não fechamento)"
    partes += _alvos(len(valores), x, dicas)
    for i, v in enumerate(valores):
        classe = "ponto fim" + (" parcial" if parcial else "") if i == len(valores) - 1 else "ponto"
        partes.append(f'<circle class="{classe}" cx="{x(i):.1f}" cy="{y(v):.1f}" r="4"/>')
    fim_x, fim_y = x(len(valores) - 1), y(valores[-1])
    partes.append(f'<text class="rotulo-fim" x="{fim_x + 9:.1f}" y="{fim_y + 4:.1f}">R$ {fmt(valores[-1], 2)}</text>')
    if rotulo_fim:
        partes.append(f'<text class="rotulo-fim suave" x="{fim_x + 9:.1f}" y="{fim_y + 19:.1f}">{escape(rotulo_fim)}</text>')
    partes.append("</svg>")
    return "".join(partes)


def grafico_linhas(meses: list[date], series: list[tuple[str, str, list]], titulo: str) -> str:
    """Várias linhas no mesmo eixo (em %). series: [(nome, classe CSS, valores)]; valor None interrompe a linha."""
    todos = [v for _, _, valores in series for v in valores if v is not None]
    if len(meses) < 2 or len(todos) < 2:
        return '<p class="vazio">Dados insuficientes para o gráfico.</p>'
    marcas = _ticks(min(0.0, min(todos)), max(todos) * 1.05 or 1.0)
    lo, hi = marcas[0], marcas[-1]
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I

    def x(i):
        return MARGEM_E + larg_util * i / (len(meses) - 1)

    def y(v):
        return MARGEM_S + alt_util * (1 - (v - lo) / (hi - lo))

    partes = _abre_svg(titulo) + _grade(y, marcas, 0, "%") + _eixo_meses(meses, x)
    fins = []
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
            fins.append((y(ultimo[1]), ultimo, classe, nome))
    dicas = []
    for i, m in enumerate(meses):
        valores_mes = [f"{nome} {fmt(vals[i], 2, '%')}" for nome, _, vals in series]
        dicas.append(f"{rotulo_mes(m)} · " + " · ".join(valores_mes))
    partes += _alvos(len(meses), x, dicas)
    # Rótulos no fim das linhas, afastados se ficarem perto demais.
    fins.sort()
    for k in range(1, len(fins)):
        if fins[k][0] - fins[k - 1][0] < 15:
            fins[k] = (fins[k - 1][0] + 15, *fins[k][1:])
    for rotulo_y, (i, v), classe, nome in fins:
        partes.append(f'<circle class="ponto fim {classe}" cx="{x(i):.1f}" cy="{y(v):.1f}" r="4">'
                      f"<title>{escape(nome)} em {rotulo_mes(meses[i])}: {fmt(v, 2)}%</title></circle>"
                      f'<text class="rotulo-fim" x="{x(i) + 9:.1f}" y="{rotulo_y + 4:.1f}">{fmt(v, 2)}%</text>')
    partes.append("</svg>")
    return "".join(partes)


def _barra(x: float, y_topo: float, y_base: float, largura: float, classe: str, dica: str) -> str:
    """Barra com a ponta de dado arredondada (4px) e a base reta, presa na linha de base."""
    r = min(4.0, largura / 2, abs(y_base - y_topo))
    sobe = y_topo < y_base
    a, b = (y_topo, y_base) if sobe else (y_base, y_topo)
    if sobe:   # ponta em cima
        d = (f"M{x:.1f},{b:.1f} V{a + r:.1f} Q{x:.1f},{a:.1f} {x + r:.1f},{a:.1f} H{x + largura - r:.1f} "
             f"Q{x + largura:.1f},{a:.1f} {x + largura:.1f},{a + r:.1f} V{b:.1f} Z")
    else:      # ponta embaixo (valor negativo)
        d = (f"M{x:.1f},{a:.1f} V{b - r:.1f} Q{x:.1f},{b:.1f} {x + r:.1f},{b:.1f} H{x + largura - r:.1f} "
             f"Q{x + largura:.1f},{b:.1f} {x + largura:.1f},{b - r:.1f} V{a:.1f} Z")
    return f'<path class="{classe}" d="{d}"><title>{escape(dica)}</title></path>'


def grafico_barras(anos: list[dict], titulo: str) -> str:
    """Barras agrupadas por ano: IPCA acumulado x Selic acumulada no mesmo período (em %). Ano parcial leva '*'."""
    anos = [a for a in anos if a["ipca"] is not None or a["selic"] is not None]
    if not anos:
        return '<p class="vazio">Sem dados para o gráfico.</p>'
    marcas = _ticks(0, max(v for a in anos for v in (a["ipca"], a["selic"]) if v is not None) * 1.05 or 1)
    topo = marcas[-1]
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I
    grupo = larg_util / len(anos)
    barra = min(34, grupo * 0.3)

    def y(v):
        return MARGEM_S + alt_util * (1 - v / topo)

    partes = _abre_svg(titulo) + _grade(y, marcas, 0, "%")
    base = MARGEM_S + alt_util
    for i, a in enumerate(anos):
        centro = MARGEM_E + grupo * (i + 0.5)
        for deslocamento, valor, classe, nome in ((-barra - 1, a["ipca"], "barra-ipca", "IPCA acumulado"),
                                                  (1, a["selic"], "barra-selic", "Selic acumulada no período")):
            if valor is not None:
                partes.append(_barra(centro + deslocamento, y(valor), base, barra, classe,
                                     f"{a['ano']} · {nome}: {fmt(valor, 2)}%"))
        marca = "" if a["completo"] else "*"
        partes.append(f'<text class="eixo" x="{centro:.1f}" y="{ALTURA - 14}" text-anchor="middle">{a["ano"]}{marca}</text>')
    partes.append(f'<line class="base" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{base:.1f}" y2="{base:.1f}"/>')
    partes.append("</svg>")
    return "".join(partes)


def grafico_juro_real(anos: list[dict], titulo: str) -> str:
    """Juro real por ano a partir do zero: acima = Selic ganhou (azul), abaixo = inflação ganhou (vermelho)."""
    anos = [a for a in anos if a["juro"] is not None]
    if not anos:
        return '<p class="vazio">Sem dados para o gráfico.</p>'
    marcas = _ticks(min(0.0, min(a["juro"] for a in anos) * 1.2), max(0.0, max(a["juro"] for a in anos) * 1.2))
    lo, hi = marcas[0], marcas[-1]
    larg_util, alt_util = LARGURA - MARGEM_E - MARGEM_D, ALTURA - MARGEM_S - MARGEM_I
    grupo = larg_util / len(anos)
    barra = min(48, grupo * 0.5)

    def y(v):
        return MARGEM_S + alt_util * (1 - (v - lo) / (hi - lo))

    partes = _abre_svg(titulo) + _grade(y, marcas, 0, "%")
    zero = y(0)
    for i, a in enumerate(anos):
        centro = MARGEM_E + grupo * (i + 0.5)
        positivo = a["juro"] >= 0
        classe = ("barra-ganhou" if positivo else "barra-perdeu") + ("" if a["completo"] else " parcial")
        situacao = "Selic ganhou da inflação" if positivo else "inflação ganhou da Selic"
        dica = f"{a['ano']}{'' if a['completo'] else ' (parcial)'}: juro real {fmt(a['juro'], 2, '%', sinal=True)} · {situacao}"
        partes.append(_barra(centro - barra / 2, y(a["juro"]), zero, barra, classe, dica))
        rotulo_y = y(a["juro"]) - 7 if positivo else y(a["juro"]) + 16
        partes.append(f'<text class="valor" x="{centro:.1f}" y="{rotulo_y:.1f}" text-anchor="middle">'
                      f'{fmt(a["juro"], 2, "%", sinal=True)}</text>')
        marca = "" if a["completo"] else "*"
        partes.append(f'<text class="eixo" x="{centro:.1f}" y="{ALTURA - 14}" text-anchor="middle">{a["ano"]}{marca}</text>')
    partes.append(f'<line class="base" x1="{MARGEM_E}" x2="{LARGURA - MARGEM_D}" y1="{zero:.1f}" y2="{zero:.1f}"/>')
    partes.append("</svg>")
    return "".join(partes)


def _tabela(legenda: str, cabecalho: list[str], linhas: list[list[str]], classe: str = "") -> str:
    if not linhas:
        return '<p class="vazio">Sem dados.</p>'
    cab = "".join(f'<th scope="col">{escape(c)}</th>' for c in cabecalho)
    corpo = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in linha) + "</tr>" for linha in linhas)
    return (f'<div class="rolagem"><table class="{classe}"><caption>{escape(legenda)}</caption>'
            f"<thead><tr>{cab}</tr></thead><tbody>{corpo}</tbody></table></div>")


def _detalhes(resumo: str, conteudo: str) -> str:
    """Tabela completa recolhível: o gráfico vem primeiro, os números ficam a um clique."""
    return f'<details class="dados"><summary>{escape(resumo)}</summary>{conteudo}</details>'


def _cartao(rotulo: str, valor: str, detalhe: str, classe: str = "") -> str:
    return (f'<div class="cartao {classe}"><p class="cartao-rotulo">{escape(rotulo)}</p>'
            f'<p class="cartao-valor">{valor}</p><p class="cartao-detalhe">{escape(detalhe)}</p></div>')


def _periodo(r: dict) -> str:
    """'01/24 a 12/24' a partir de periodo_inicio e periodo_fim (vazio quando o ano não tem IPCA)."""
    if not r.get("periodo_inicio") or not r.get("periodo_fim"):
        return "—"
    return f"{rotulo_mes(r['periodo_inicio'])} a {rotulo_mes(r['periodo_fim'])}"


def _veredito(juro_real) -> str:
    if juro_real is None:
        return '<span class="selo neutro">sem dado</span>'
    if float(juro_real) > 0:
        return '<span class="selo bom"><span aria-hidden="true">▲ </span>Selic ganhou da inflação</span>'
    return '<span class="selo ruim"><span aria-hidden="true">▼ </span>Inflação ganhou da Selic</span>'


def _resposta(juro: list[dict]) -> str:
    """Frase-resposta da pergunta de negócio a partir de gold.juro_real_anual."""
    com_dado = [r for r in juro if r.get("juro_real_pct") is not None]
    if not com_dado:
        return "Ainda não há dados suficientes para responder."

    def nome(r):
        return f"{r['ano']}" + ("" if r["ano_completo"] else " (parcial)")

    perdeu = [nome(r) for r in com_dado if float(r["juro_real_pct"]) <= 0]
    ganhou = [nome(r) for r in com_dado if float(r["juro_real_pct"]) > 0]

    def lista(itens):
        return itens[0] if len(itens) == 1 else ", ".join(itens[:-1]) + " e " + itens[-1]

    partes = []
    if perdeu:
        partes.append(f"A Selic <strong>perdeu</strong> da inflação em {escape(lista(perdeu))}")
    if ganhou:
        partes.append(f"<strong>ganhou</strong> em {escape(lista(ganhou))}" if perdeu
                      else f"A Selic <strong>ganhou</strong> da inflação em {escape(lista(ganhou))}")
    return " e ".join(partes) + "."


CSS = """
:root{color-scheme:light;--plano:#f4f6f9;--superficie:#fff;--texto:#191919;--suave:#5f6670;--borda:rgba(11,11,11,.10);
--grade:#e7e7e7;--base:#c2c2c2;--selic:#257de0;--ipca:#f47230;--dolar:#00b894;--ganhou:#257de0;--perdeu:#ec4647;
--destaque:#0e3d7e;--bom:#006c10;--bom-f:#e6f4e8;--ruim:#b3261e;--ruim-f:#fdeceb;--aviso:#7a4b00;--aviso-f:#fff4dc;
--sombra:0 1px 2px rgba(16,24,40,.05),0 4px 14px rgba(16,24,40,.06)}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--plano:#0b0b0b;--superficie:#191919;--texto:#efefef;
--suave:#a3a3a3;--borda:rgba(255,255,255,.10);--grade:#303030;--base:#474747;--selic:#338ced;--ipca:#e76624;
--dolar:#00a888;--ganhou:#338ced;--perdeu:#eb6263;--destaque:#9dc8f7;--bom:#53c556;--bom-f:#13291a;--ruim:#ff8f87;
--ruim-f:#3a1715;--aviso:#ffd58a;--aviso-f:#33270f;--sombra:none}}
*{box-sizing:border-box}html{scroll-behavior:smooth}
body{margin:0;background:var(--plano);color:var(--texto);font:16px/1.6 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.topo{position:sticky;top:0;z-index:5;background:color-mix(in srgb,var(--plano) 85%,transparent);backdrop-filter:blur(8px);border-bottom:1px solid var(--borda)}
.topo-dentro{max-width:1040px;margin:0 auto;padding:10px 20px;display:flex;gap:14px;align-items:center;flex-wrap:wrap}
.marca{font-weight:700;letter-spacing:.2px;margin-right:auto}.marca small{color:var(--suave);font-weight:500;margin-left:6px}
.indice{display:flex;gap:4px;flex-wrap:wrap}.indice a{color:var(--suave);text-decoration:none;font-size:.88rem;padding:4px 10px;border-radius:999px}
.indice a:hover{background:var(--superficie);color:var(--texto)}
main{max-width:1040px;margin:0 auto;padding:28px 20px 64px}
.hero{padding:18px 0 8px}.kicker{color:var(--suave);text-transform:uppercase;letter-spacing:.08em;font-size:.78rem;font-weight:600;margin:0}
h1{font-size:clamp(1.7rem,3.6vw,2.5rem);line-height:1.15;margin:6px 0 12px;letter-spacing:-.01em}
.resposta{font-size:1.15rem;max-width:62ch;margin:0 0 6px}.sub{color:var(--suave);margin:0 0 4px}
h2{font-size:1.35rem;margin:0 0 4px;letter-spacing:-.005em}.lead{color:var(--suave);margin:0 0 16px;max-width:72ch}
section.bloco{margin-top:40px;scroll-margin-top:70px}
.aviso{background:var(--aviso-f);color:var(--aviso);border:1px solid currentColor;border-radius:12px;padding:10px 14px;margin:14px 0;font-weight:600}
.cartoes{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:12px;margin:18px 0}
.cartao{background:var(--superficie);border:1px solid var(--borda);border-radius:14px;padding:16px 18px;box-shadow:var(--sombra)}
.cartao p{margin:0}.cartao-rotulo{color:var(--suave);font-size:.84rem;font-weight:600}
.cartao-valor{font-size:1.75rem;font-weight:700;margin:4px 0 2px;letter-spacing:-.01em}.cartao-detalhe{color:var(--suave);font-size:.84rem}
.cartao.principal{background:linear-gradient(135deg,color-mix(in srgb,var(--selic) 12%,var(--superficie)),var(--superficie))}
.painel{background:var(--superficie);border:1px solid var(--borda);border-radius:14px;padding:14px 12px 6px;overflow-x:auto;box-shadow:var(--sombra);margin-bottom:12px}
.grafico{width:100%;min-width:600px;height:auto;display:block;font-variant-numeric:tabular-nums}
.grade{stroke:var(--grade);stroke-width:1}.base{stroke:var(--base);stroke-width:1.5}.eixo{fill:var(--suave);font-size:11px}
.linha{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.serie-dolar .linha{stroke:var(--dolar)}.serie-dolar .area{fill:var(--dolar);opacity:.10}
.linha.serie-selic{stroke:var(--selic)}.linha.serie-ipca{stroke:var(--ipca)}
.ponto{fill:var(--dolar);opacity:0}.ponto.fim{opacity:1;stroke:var(--superficie);stroke-width:2}
.ponto.fim.serie-selic{fill:var(--selic)}.ponto.fim.serie-ipca{fill:var(--ipca)}
.ponto.fim.parcial{fill:var(--superficie);stroke:var(--dolar);stroke-width:2.5}
.rotulo-fim{fill:var(--texto);font-size:12px;font-weight:600}.rotulo-fim.suave{fill:var(--suave);font-weight:500;font-size:11px}
.valor{fill:var(--texto);font-size:12px;font-weight:600}
.barra-ipca{fill:var(--ipca)}.barra-selic{fill:var(--selic)}.barra-ganhou{fill:var(--ganhou)}.barra-perdeu{fill:var(--perdeu)}
.parcial{fill-opacity:.55;stroke-dasharray:4 3}.barra-ganhou.parcial{stroke:var(--ganhou)}.barra-perdeu.parcial{stroke:var(--perdeu)}
path[class^="barra"]:hover{filter:brightness(1.12)}
.alvo rect{fill:transparent}.alvo .guia{stroke:var(--suave);stroke-width:1;stroke-dasharray:3 3;opacity:0}
.alvo:hover .guia{opacity:.8}
.legenda{display:flex;gap:18px;flex-wrap:wrap;color:var(--suave);font-size:.9rem;margin:0 4px 8px}
.legenda i{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:6px;vertical-align:-1px}
.legenda i.traco{height:3px;width:16px;vertical-align:3px}
.rolagem{overflow-x:auto;background:var(--superficie);border:1px solid var(--borda);border-radius:14px;margin:12px 0}
table{border-collapse:collapse;width:100%;font-size:.92rem;font-variant-numeric:tabular-nums}
caption{text-align:left;padding:12px 14px 6px;color:var(--suave);font-size:.84rem}
th,td{padding:9px 14px;border-top:1px solid var(--borda);text-align:right;white-space:nowrap}
th:first-child,td:first-child{text-align:left}
tbody tr:hover{background:color-mix(in srgb,var(--selic) 6%,transparent)}
table.dq,table.texto{min-width:640px}table.dq td,table.dq th,table.texto td,table.texto th{text-align:left;white-space:normal}
table.dq td:nth-child(3){text-align:right}
thead th{border-top:0;color:var(--suave);font-weight:600;font-size:.82rem}
details.dados{margin-top:10px}details.dados summary{cursor:pointer;color:var(--destaque);font-weight:600;font-size:.92rem;padding:6px 2px}
details.dados[open] summary{margin-bottom:8px}
.selo{display:inline-block;padding:2px 10px;border-radius:999px;font-size:.8rem;font-weight:600;white-space:nowrap}
.selo.bom{background:var(--bom-f);color:var(--bom)}.selo.ruim{background:var(--ruim-f);color:var(--ruim)}
.selo.neutro{background:var(--grade);color:var(--suave)}.selo.alerta{background:var(--aviso-f);color:var(--aviso)}
.chamada{border-radius:14px;padding:14px 16px;margin:12px 0;border:1px solid var(--borda);background:var(--superficie)}
.chamada.ok{border-left:4px solid var(--bom)}.chamada.atencao{border-left:4px solid var(--aviso);background:var(--aviso-f)}
.chamada p{margin:0}.chamada strong{display:block;margin-bottom:2px}
.nota{color:var(--suave);font-size:.88rem;margin:8px 4px 0;max-width:80ch}.vazio{color:var(--suave);padding:12px}
code{font-size:.86em;background:var(--superficie);border:1px solid var(--borda);border-radius:5px;padding:1px 5px}
footer{margin-top:56px;color:var(--suave);font-size:.85rem;border-top:1px solid var(--borda);padding-top:16px}
a{color:var(--destaque)}
@media print{.topo{position:static}.painel,.cartao{box-shadow:none}details.dados{display:block}}
"""


def _status_execucao(execucao: list[dict]) -> tuple[str, str]:
    """(selo, detalhe) da execução a partir das linhas de silver.pipeline_execucoes."""
    if not execucao:
        return '<span class="selo neutro">sem registro</span>', "execução fora do Job ou sem auditoria"
    falhas = [e["tarefa"] for e in execucao if e["status"] != "SUCESSO"]
    if falhas:
        return ('<span class="selo ruim"><span aria-hidden="true">✕ </span>com falhas</span>',
                "tarefas sem sucesso: " + ", ".join(falhas))
    return ('<span class="selo bom"><span aria-hidden="true">✓ </span>sucesso</span>',
            f"{len(execucao)} tarefa(s) concluída(s) até o relatório")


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


def _secao_revisoes(revisoes: list[dict] | None) -> str:
    """Aviso de revisão rejeitada (silver.sgs_revisoes_rejeitadas): o valor em uso é o anterior."""
    if revisoes is None:
        return ""
    if not revisoes:
        return ('<div class="chamada ok"><p><strong><span aria-hidden="true">✓ </span>Nenhuma revisão recente '
                'foi rejeitada</strong>Todos os valores em uso são a versão mais nova que a API enviou.</p></div>')
    tabela = _tabela(
        "silver.sgs_revisoes_rejeitadas: datas em que a revisão mais nova foi rejeitada",
        ["Série", "Data", "Valor em uso", "Revisão rejeitada", "Regra", "Motivo"],
        [[str(r["serie_codigo"]), _data(r.get("data_ref")), fmt(r.get("valor_em_uso"), 4),
          escape(str(r.get("valor_rejeitado"))), escape(str(r.get("regra_violada"))),
          escape(str(r.get("motivo_rejeicao")))] for r in sorted(revisoes, key=lambda r: (r["serie_codigo"], r["data_ref"]))],
        classe="texto")
    return (f'<div class="chamada atencao"><p><strong><span aria-hidden="true">! </span>Revisão mais recente '
            f'rejeitada em {len(revisoes)} data(s)</strong>Nessas datas a API mandou um valor novo inválido; '
            f'o relatório segue com o último valor válido (coluna "Valor em uso").</p></div>{tabela}')


def gerar_html(dolar: list[dict], juro: list[dict], qualidade: list[dict], meta: dict, *,
               mensal: list[dict] | None = None, metricas: list[dict] | None = None,
               execucao: list[dict] | None = None, fontes: list[dict] | None = None,
               revisoes: list[dict] | None = None) -> str:
    """dolar: linhas de gold.dolar_mensal · juro: gold.juro_real_anual · qualidade: silver.dq_resultados (última execução)
    meta: catalogo, gerado_em (datetime) e, opcionalmente, aviso (texto em destaque) e job_run_id.
    Opcionais: mensal (gold.selic_ipca_mensal), metricas (silver.dq_metricas da execução),
    execucao (silver.pipeline_execucoes da execução), fontes (período e última data de cada série na Silver) e
    revisoes (silver.sgs_revisoes_rejeitadas)."""
    dolar = sorted(dolar, key=lambda r: r["mes"])
    juro = sorted(juro, key=lambda r: r["ano"])
    mensal = sorted(mensal or [], key=lambda r: r["mes"])
    execucao = sorted(execucao or [], key=lambda r: (r.get("inicio") is None, r.get("inicio") or datetime.min))
    fontes = sorted(fontes or [], key=lambda r: r["serie_codigo"])

    selo, detalhe_status = _status_execucao(execucao)
    ultima_data = max((f["ate"] for f in fontes if f.get("ate")), default=None)
    cartoes_dq, tabela_metricas = _secao_qualidade(metricas or [])

    # ---- Cartões principais (a resposta em números) ----
    cartoes = []
    com_juro = [a for a in juro if a.get("juro_real_pct") is not None]
    if com_juro:
        a = com_juro[-1]
        rotulo = f"Juro real em {a['ano']}" + ("" if a["ano_completo"] else f" ({_periodo(a)})")
        cartoes.append(_cartao(rotulo, fmt(a["juro_real_pct"], 2, "%", sinal=True),
                               f"Selic {fmt(a['selic_acumulada_periodo_pct'], 2, '%')} · IPCA "
                               f"{fmt(a['ipca_acumulado_pct'], 2, '%')} no mesmo período", "principal"))
    if mensal:
        com_meta = [r for r in mensal if r.get("selic_meta_fim_mes_pct") is not None]
        com_12m = [r for r in mensal if r.get("ipca_12m_pct") is not None]
        if com_meta:
            r = com_meta[-1]
            quando = _data(r.get("selic_meta_referencia")) if r.get("selic_meta_referencia") else rotulo_mes(r["mes"])
            cartoes.append(_cartao("Meta Selic vigente", fmt(r["selic_meta_fim_mes_pct"], 2, "% a.a."), f"em {quando}"))
        if com_12m:
            r = com_12m[-1]
            cartoes.append(_cartao("IPCA em 12 meses", fmt(r["ipca_12m_pct"], 2, "%"), f"até {rotulo_mes(r['mes'])}"))
    parcial = False
    if dolar:
        ultimo = dolar[-1]
        parcial = ultimo.get("mes_completo") is False
        if parcial:
            em = _dia_mes(ultimo.get("ultima_cotacao_em"))
            cartoes.append(_cartao(f"Dólar · última cotação em {em}", "R$ " + fmt(ultimo["fechamento"], 4),
                                   f"mês {rotulo_mes(ultimo['mes'])} em andamento · variação no mês até {em}: "
                                   f"{fmt(ultimo['variacao_pct_fechamento_mes'], 2, '%', sinal=True)}"))
        else:
            cartoes.append(_cartao(f"Dólar · fechamento de {rotulo_mes(ultimo['mes'])}", "R$ " + fmt(ultimo["fechamento"], 4),
                                   f"variação no mês: {fmt(ultimo['variacao_pct_fechamento_mes'], 2, '%', sinal=True)}"))

    # ---- Gráficos ----
    grafico_real = grafico_juro_real(
        [{"ano": r["ano"], "juro": num(r["juro_real_pct"]), "completo": bool(r["ano_completo"])} for r in juro],
        "Juro real por ano (relação de Fisher), em porcentagem")
    grafico_comparacao = grafico_barras(
        [{"ano": r["ano"], "ipca": num(r["ipca_acumulado_pct"]), "selic": num(r["selic_acumulada_periodo_pct"]),
          "completo": bool(r["ano_completo"])} for r in juro],
        "IPCA acumulado e Selic acumulada no mesmo período, por ano, em porcentagem")
    meses_36 = mensal[-36:]
    grafico_mensal = grafico_linhas(
        [r["mes"] for r in meses_36],
        [("Meta Selic", "serie-selic", [num(r["selic_meta_fim_mes_pct"]) for r in meses_36]),
         ("IPCA 12 meses", "serie-ipca", [num(r["ipca_12m_pct"]) for r in meses_36])],
        "Meta Selic e IPCA acumulado em 12 meses, em porcentagem") if mensal else '<p class="vazio">Sem dados.</p>'
    rotulo_dolar = None
    if dolar and parcial:
        rotulo_dolar = f"em {_dia_mes(dolar[-1].get('ultima_cotacao_em'))}"
    grafico_dolar = grafico_linha([r["mes"] for r in dolar], [num(r["fechamento"]) for r in dolar],
                                  "Dólar (venda): última cotação de cada mês, em reais", parcial=parcial,
                                  rotulo_fim=rotulo_dolar) if dolar else '<p class="vazio">Sem dados.</p>'

    # ---- Tabelas ----
    tabela_juro = _tabela(
        "gold.juro_real_anual: a Selic ganhou da inflação em cada ano?",
        ["Ano", "Período", "IPCA acumulado", "Selic no período", "Juro real (Fisher)", "Selic meta média", "Resultado"],
        [[str(r["ano"]) + ("" if r["ano_completo"] else "*"), _periodo(r), fmt(r["ipca_acumulado_pct"], 2, "%"),
          fmt(r["selic_acumulada_periodo_pct"], 2, "%"), fmt(r["juro_real_pct"], 2, "%", sinal=True),
          fmt(r["selic_meta_media_pct"], 2, "%"), _veredito(r["juro_real_pct"])] for r in reversed(juro)])

    def fechamento_dolar(r):
        if r.get("mes_completo") is False:
            return f"{fmt(r['fechamento'], 4)} <span class=\"selo alerta\">parcial até {_dia_mes(r.get('ultima_cotacao_em'))}</span>"
        return fmt(r["fechamento"], 4)

    tabela_dolar = _tabela(
        "gold.dolar_mensal: últimos 12 meses",
        ["Mês", "Cotações", "Média", "Mínimo", "Máximo", "Fechamento", "Variação no mês"],
        [[rotulo_mes(r["mes"]), str(r["n_cotacoes"]), fmt(r["media"], 4), fmt(r["minimo"], 4), fmt(r["maximo"], 4),
          fechamento_dolar(r), fmt(r["variacao_pct_fechamento_mes"], 2, "%", sinal=True)] for r in reversed(dolar[-12:])])
    tabela_mensal = _tabela(
        "gold.selic_ipca_mensal: últimos 12 meses",
        ["Mês", "IPCA do mês", "IPCA em 12 meses", "Meta Selic vigente", "Vigente em"],
        [[rotulo_mes(r["mes"]), fmt(r["ipca_mensal_pct"], 2, "%"), fmt(r["ipca_12m_pct"], 2, "%"),
          fmt(r["selic_meta_fim_mes_pct"], 2, "%"), _data(r.get("selic_meta_referencia"))]
         for r in reversed(mensal[-12:])]) if mensal else ""
    tabela_dq = _tabela(
        "silver.dq_resultados: regras de qualidade da última execução",
        ["Regra", "Série", "Linhas que violam", "O que acontece com elas"],
        [[escape(str(q["regra"])), str(q["serie_codigo"]) if q["serie_codigo"] else "todas", str(q["linhas_violadoras"]),
          escape(str(q["decisao"]))] for q in qualidade], classe="dq")
    tabela_fontes = _tabela(
        "Fontes e períodos usados nos indicadores (API SGS, Banco Central do Brasil)",
        ["Série", "Nome", "De", "Até (última atualização)", "Linhas na Silver"],
        [[str(f["serie_codigo"]), escape(str(f["serie_nome"])), _data(f.get("de")), _data(f.get("ate")),
          fmt(f["linhas"], 0)] for f in fontes]) if fontes else '<p class="vazio">Sem dados de fontes.</p>'

    def status_tarefa(s):
        return {"SUCESSO": '<span class="selo bom">✓ SUCESSO</span>', "PULADA": '<span class="selo neutro">PULADA</span>'
                }.get(s, f'<span class="selo ruim">✕ {escape(str(s))}</span>')

    tabela_execucao = _tabela(
        f"silver.pipeline_execucoes: execução {meta.get('job_run_id', '—')}",
        ["Tarefa", "Status", "Duração", "Lidos", "Gravados", "Rejeitados"],
        [[escape(str(e["tarefa"])), status_tarefa(e["status"]), fmt(e.get("duracao_s"), 1, " s"),
          fmt(e.get("registros_lidos"), 0), fmt(e.get("registros_gravados"), 0), fmt(e.get("registros_rejeitados"), 0)]
         for e in execucao]) if execucao else '<p class="vazio">Sem registro de execução (notebook rodado fora do Job).</p>'

    cartoes_execucao = [
        f'<div class="cartao"><p class="cartao-rotulo">Status da execução</p><p class="cartao-valor">{selo}</p>'
        f'<p class="cartao-detalhe">{escape(detalhe_status)}</p></div>',
        _cartao("Última atualização dos dados", _data(ultima_data), "data mais recente entre as séries"),
    ]

    aviso = f'<div class="aviso" role="note">{escape(meta["aviso"])}</div>' if meta.get("aviso") else ""
    gerado = meta["gerado_em"].strftime("%d/%m/%Y %H:%M") if isinstance(meta["gerado_em"], datetime) else str(meta["gerado_em"])
    nota_parcial = (f' O último mês ({rotulo_mes(dolar[-1]["mes"])}) ainda está em andamento: o ponto vazado é a '
                    f'última cotação, em {_data(dolar[-1].get("ultima_cotacao_em"))}, não o fechamento.') if parcial else ""

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Lakehouse SGS · dólar, Selic e inflação</title>
<style>{CSS}</style>
</head>
<body>
<header class="topo"><div class="topo-dentro">
<span class="marca">Lakehouse SGS<small>Banco Central do Brasil</small></span>
<nav class="indice" aria-label="Seções">
<a href="#juro-real">Juro real</a><a href="#selic-ipca">Selic e IPCA</a><a href="#dolar">Dólar</a>
<a href="#qualidade">Qualidade</a><a href="#execucao">Execução</a><a href="#fontes">Fontes</a>
</nav></div></header>
<main>
<section class="hero" aria-label="Resposta">
<p class="kicker">Pergunta de negócio</p>
<h1>O dólar e os juros estão acompanhando a inflação?</h1>
<p class="resposta">{_resposta(juro)}</p>
<p class="sub">Catálogo <strong>{escape(meta["catalogo"])}</strong> · dados até <strong>{_data(ultima_data)}</strong> ·
execução {selo}</p>
{aviso}
<div class="cartoes">{"".join(cartoes) or '<p class="vazio">Sem dados.</p>'}</div>
</section>

<section class="bloco" id="juro-real">
<h2>A Selic ganhou da inflação em cada ano?</h2>
<p class="lead">Juro real = quanto a Selic rendeu acima do IPCA no mesmo período. Acima de zero, a Selic ganhou;
abaixo, a inflação ganhou.</p>
<div class="painel">{grafico_real}</div>
<div class="legenda"><span><i style="background:var(--ganhou)"></i>Selic ganhou</span>
<span><i style="background:var(--perdeu)"></i>Inflação ganhou</span><span>* ano parcial (barra tracejada)</span></div>
<div class="painel">{grafico_comparacao}</div>
<div class="legenda"><span><i style="background:var(--ipca)"></i>IPCA acumulado no ano</span>
<span><i style="background:var(--selic)"></i>Selic acumulada nos mesmos meses</span></div>
<p class="nota">Juro real (relação de Fisher) = (1 + Selic no período) ÷ (1 + IPCA no período) − 1. Cada meta Selic pesa
pelos dias em que ficou vigente, só nos meses com IPCA publicado. A série 432 é a <em>meta</em> do Copom, não a taxa
efetiva: o resultado é uma aproximação do juro real realizado. * ano parcial (menos de 12 meses de IPCA).</p>
{_detalhes("Ver a tabela por ano", tabela_juro)}
</section>

<section class="bloco" id="selic-ipca">
<h2>Como a Selic e a inflação evoluíram mês a mês</h2>
<p class="lead">Meta Selic vigente no fim de cada mês e IPCA acumulado em 12 meses, nos últimos 36 meses. Passe o mouse
sobre o gráfico para ver os valores de cada mês.</p>
<div class="painel">{grafico_mensal}</div>
<div class="legenda"><span><i class="traco" style="background:var(--selic)"></i>Meta Selic (% a.a.)</span>
<span><i class="traco" style="background:var(--ipca)"></i>IPCA acumulado em 12 meses</span></div>
<p class="nota">Mês sem decisão do Copom continua com a meta anterior. O IPCA em 12 meses só aparece quando há os 12 meses de dado.</p>
{_detalhes("Ver os últimos 12 meses", tabela_mensal)}
</section>

<section class="bloco" id="dolar">
<h2>Como o dólar variou mês a mês</h2>
<p class="lead">Última cotação de cada mês (dólar venda, R$ por US$).{escape(nota_parcial)}</p>
<div class="painel">{grafico_dolar}</div>
<p class="nota">Cotações marcadas como fora do intervalo plausível não entram. A variação compara só meses vizinhos.</p>
{_detalhes("Ver os últimos 12 meses", tabela_dolar)}
</section>

<section class="bloco" id="qualidade">
<h2>Qualidade dos dados (Silver)</h2>
<p class="lead">Toda linha da Bronze passa pelas regras R1 a R9. Rejeitadas ficam em <code>silver.sgs_rejeitados</code>
com o valor original, a regra e o motivo.</p>
<div class="cartoes">{"".join(cartoes_dq)}</div>
{_secao_revisoes(revisoes)}
{tabela_metricas}
{_detalhes("Ver o resultado de cada regra", tabela_dq)}
</section>

<section class="bloco" id="execucao">
<h2>Esta execução</h2>
<div class="cartoes">{"".join(cartoes_execucao)}</div>
{tabela_execucao}
</section>

<section class="bloco" id="fontes">
<h2>Fontes e períodos</h2>
{tabela_fontes}
</section>

<footer>Gerado em {escape(gerado)} (UTC) · Pipeline: API → landing → bronze → silver → gold → este relatório ·
Dados: <a href="https://dadosabertos.bcb.gov.br/">Banco Central do Brasil, Dados Abertos</a>.</footer>
</main>
</body>
</html>
"""
