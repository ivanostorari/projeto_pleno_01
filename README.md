# Lakehouse de séries do Banco Central (API SGS) no Databricks

Projeto final do módulo de Databricks (trilha Engenheiro de Dados Júnior): leva dados de uma **API pública**
até a **camada Gold**, no Databricks Free Edition, com Unity Catalog, camadas medalhão, conferências,
reexecução segura e um **Job descrito em YAML (Databricks Asset Bundle)**.

## A pergunta de negócio

> **O dólar e os juros estão acompanhando a inflação?** Como o dólar variou mês a mês e, em cada ano,
> a Selic ganhou ou perdeu da inflação (juro real)?

## Fonte dos dados

[API SGS do Banco Central do Brasil](https://dadosabertos.bcb.gov.br/) (séries temporais). É pública e
**não usa chave de acesso**, então este projeto não tem segredos. Séries usadas:

| Código | Nome no projeto | O que é | Periodicidade |
|---|---|---|---|
| 1 | `dolar_venda` | Dólar americano (venda), R$ por US$ | diária (dias úteis) |
| 432 | `selic_meta` | Meta da taxa Selic, % a.a. | quando muda (dias) |
| 433 | `ipca_mensal` | IPCA, variação mensal, % | mensal |

URL: `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/mm/aaaa&dataFinal=dd/mm/aaaa`

## Arquitetura

```
API SGS ──► landing (volume) ──► bronze ──► silver ──► gold ──► relatório HTML
            JSON por série        tabela     contrato    2 tabelas    página única,
            e por extração        por série  + DQ        que respondem  gravada em volume
                                                          à pergunta
```

Tudo dentro de **um catálogo** (`lakehouse_sgs`, configurável):

| Objeto | Para quê |
|---|---|
| `bronze.landing` (volume) | arquivos JSON Lines (um registro por linha) exatamente como a API entregou: `sgs/serie=<código>/extracao=<data>.jsonl` |
| `bronze.sgs_<nome>` | uma tabela por série, tudo texto + `_arquivo_origem` e `_ingestao_ts` |
| `silver.sgs_valores` | uma tabela tipada com todas as séries (contrato abaixo) |
| `silver.dq_resultados` | resultado de cada regra de qualidade, por execução |
| `gold.dolar_mensal` | variação do dólar mês a mês |
| `gold.juro_real_anual` | IPCA acumulado x Selic média por ano |
| `gold.relatorios` (volume) | `relatorio.html`: a página com gráficos e tabelas da Gold |

### Decisões do projeto

- **Landing → bronze parametrizada.** Um notebook de extração e um de bronze atendem todas as séries; a pasta da
  landing e o nome da tabela saem de `serie_codigo` e `serie_nome`. Ninguém escolhe caminho à mão.
- **Conferência na entrada:** depois de gravar o arquivo no volume, o notebook compara o número de linhas do
  arquivo com o que a API devolveu; depois de carregar a bronze, compara com a landing. Se não bater, a tarefa falha.
- **Silver, grão:** uma linha por série e por data. **Chave:** `(serie_codigo, data_ref)`.
  **Versão do registro:** `hash_valor` (sha256 do valor), porque a API não informa data de atualização.
- **Escrita da Silver: `MERGE`** por chave, atualizando só quando o hash do valor muda (ou a marca de qualidade).
  Rodar duas vezes com os mesmos dados dá **0 inseridas, 0 atualizadas**. A landing guarda todas as extrações; a
  Silver fica com a linha da extração mais recente de cada (série, data).
- **Escopo da Silver:** as séries de `series`, no período extraído (`anos_historico`). Cada execução imprime
  quantas linhas entraram, quantas saíram e por quê.
- **Gold com `CREATE OR REPLACE TABLE ... COMMENT ... AS SELECT`** e conferência: a soma de cada Gold bate com a Silver.

### Conferências de cada camada

| Conferência | Onde | O que compara |
|---|---|---|
| Landing contra a API | `01_extracao_landing.py` | registros que a API devolveu = linhas do arquivo no volume |
| Bronze contra a landing | `02_bronze.py` | linhas da landing = linhas da tabela bronze |
| Silver contra a Bronze | `03_silver.py` | linhas da bronze = saíram por regra + saíram por repetição + estão na Silver |
| Gold contra a Silver | `04_gold.py` | a soma de cada tabela Gold = contagem correspondente da Silver |
| Idempotência | `03_silver.py` | no segundo `run`, o `MERGE` mexe em **0 linhas** |

### Data quality da Silver (cada regra mostra quantas linhas viola e o que acontece com elas)

| Regra | O que verifica | Decisão |
|---|---|---|
| R1 | `data_ref` válida (chave sem nulo) | linhas violadoras **saem** da Silver |
| R2 | `valor` numérico | linhas violadoras **saem** da Silver |
| R3 | `data_ref` não está no futuro | linhas violadoras **saem** da Silver |
| R4 | `valor` dentro do intervalo plausível da série | linhas **ficam**, com `dq_valor_plausivel = false`, e a Gold as ignora |
| R5 | chave `(serie_codigo, data_ref)` sem repetição | se houver, **o Job falha** |

Os intervalos plausíveis estão em `PLAUSIVEL` (`src/03_silver.py`): dólar 0,5 a 20; Selic meta 0 a 50; IPCA mensal −5 a 10.
O notebook mostra o perfil do dado (mínimo, máximo, datas) **antes** das regras: os limites devem sair do que o dado mostra, não de palpite. Se você ajustar um intervalo depois de olhar o perfil, atualize este parágrafo.

## Mapa de evidências (o que o professor pediu → onde ver)

| Exigência | Onde está no repositório | Evidência da execução real |
|---|---|---|
| API pública + pergunta de negócio | seções *A pergunta de negócio* e *Fonte dos dados* | — |
| Landing → Bronze parametrizada | `src/01_extracao_landing.py`, `src/02_bronze.py`, `resources/sgs_job.yml` | `docs/VALIDACAO.md`, seção 1 |
| Conferência landing × API | fim de `01_extracao_landing.py` (falha a tarefa se não bater) | `docs/VALIDACAO.md`, seção 1 |
| Silver com contrato (grão, chave, versão, DQ, escopo) | `src/03_silver.py` e *Decisões do projeto* | `docs/VALIDACAO.md`, seção 2 |
| Conferência Silver × Bronze | fim de `03_silver.py` | `docs/VALIDACAO.md`, seção 2 |
| `MERGE` idempotente (2º run = 0 linhas) | `03_silver.py` (`MERGE` + `DESCRIBE HISTORY`) | `docs/VALIDACAO.md`, seção 3 |
| Gold com `COMMENT` e conferência × Silver | `src/04_gold.py` | `docs/VALIDACAO.md`, seção 4 |
| Job em YAML (DAB) | `databricks.yml`, `resources/sgs_job.yml` | `docs/VALIDACAO.md`, seção 5 |
| Commits ao longo do trabalho | histórico do Git | `git log --oneline` |

> **Executado em 09/12/2026** no Databricks Free Edition: 2 execuções do Job com 10/10 tarefas em sucesso e a 2ª com
> `MERGE: 0 inseridas · 0 atualizadas`. Números, logs e `DESCRIBE HISTORY` em `docs/VALIDACAO.md`; o relatório
> gerado por essa execução está em `docs/relatorio.html`.
>
> As colunas de evidência só valem depois de rodar no seu workspace: preencha `docs/VALIDACAO.md` com os números e
> prints **reais** da sua execução. Os testes locais não substituem isso.

## Estrutura do repositório

```
databricks.yml            # bundle: variáveis e target dev
resources/sgs_job.yml     # Job: setup → extração e bronze por série → silver → gold → relatório HTML
src/
  00_setup.py             # catálogo, schemas bronze/silver/gold, volume landing
  01_extracao_landing.py  # API → volume, conferido contra a API
  02_bronze.py            # landing → bronze (parametrizada)
  03_silver.py            # contrato, data quality, MERGE
  04_gold.py              # CREATE OR REPLACE TABLE ... COMMENT ... + conferência
  05_relatorio_html.py    # lê a Gold e grava o relatório HTML no volume gold.relatorios
  sgs_utils.py            # funções puras (download com tentativas, validação, caminhos)
  sgs_sql.py              # expressões de conversão da Silver
  relatorio_html.py       # gerador do HTML (Python puro: CSS e gráficos SVG embutidos)
docs/
  VALIDACAO.md           # evidências da execução real (preenchido com a execução de 09/12/2026)
  relatorio.html          # relatório REAL gerado pelo Job nessa execução
  index.html              # página do projeto (requisitos x arquivos, como rodar)
  exemplo_relatorio.html  # exemplo do relatório com DADOS FICTÍCIOS
scripts/gerar_exemplo.py  # regenera docs/exemplo_relatorio.html
tests/                    # testes locais (pytest + Spark local)
```

## O relatório em HTML

A última tarefa do Job (`relatorio_html`) lê as tabelas Gold e as regras de qualidade da última execução e grava
**uma página única** (sem internet, sem JavaScript, com gráficos em SVG, claro e escuro) em
`/Volumes/<catalogo>/gold/relatorios/relatorio.html`. Ela também aparece no próprio notebook.

- **Baixar:** no workspace, **Catalog → lakehouse_sgs → gold → relatorios → relatorio.html → Download**.
- **Ver sem rodar nada:** abra `docs/exemplo_relatorio.html` no navegador (dados **fictícios**, só para mostrar o layout)
  e `docs/index.html` (resumo do projeto).
- **Publicar (opcional):** no GitHub, **Settings → Pages → Deploy from a branch → `main` / `docs`**. Se publicar um
  relatório real, coloque-o em `docs/` e lembre que ele passa a ser público.

## Como rodar

### Pré-requisitos

- Conta no **Databricks Free Edition** (compute serverless).
- **Databricks CLI** v0.2xx ou mais novo: <https://docs.databricks.com/dev-tools/cli/install>.
- Git.

### Passo a passo

```bash
git clone https://github.com/ivanostorari/projeto_pleno_01.git
cd projeto_pleno_01

# 1) Autenticar no seu workspace (abre o navegador; nenhum token fica neste repositório)
databricks auth login --profile dev

# 2) Validar, publicar e rodar o Job
databricks bundle validate -p dev
databricks bundle deploy   -p dev
databricks bundle run sgs_lakehouse -p dev
```

O `run` acompanha o Job até o fim. Também dá para abrir **Jobs & Pipelines** no workspace e ver o Job
`[dev <seu-usuario>] sgs_lakehouse`.

### Parâmetros do Job

| Parâmetro | Padrão | Para quê |
|---|---|---|
| `catalogo` | `lakehouse_sgs` | catálogo onde tudo é criado |
| `anos_historico` | `5` | anos de histórico a baixar (de 1º de janeiro até hoje) |
| `series` | `1:dolar_venda,432:selic_meta,433:ipca_mensal` | séries consideradas pela Silver |

Exemplo trocando um parâmetro: `databricks bundle run sgs_lakehouse -p dev --params anos_historico=3`.

> Para **incluir outra série**, acrescente um par extração + bronze em `resources/sgs_job.yml`, o intervalo
> plausível em `PLAUSIVEL` e a série em `series`.

### Como conferir que funcionou

1. Todas as tarefas do Job terminam com sucesso (as conferências falham a tarefa se algo não bater), inclusive `relatorio_html`.
2. No notebook da Silver, o segundo `run` imprime `MERGE: 0 inseridas · 0 atualizadas`.
3. Consultas de exemplo:

```sql
SELECT * FROM lakehouse_sgs.gold.juro_real_anual ORDER BY ano;
SELECT * FROM lakehouse_sgs.gold.dolar_mensal ORDER BY mes DESC LIMIT 12;
SELECT regra, serie_codigo, linhas_violadoras, decisao
FROM lakehouse_sgs.silver.dq_resultados ORDER BY executado_em DESC, regra;
```

## Problemas comuns

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| A tarefa `extracao_*` falha com `ErroSGS ... falhou após 3 tentativas` | O Free Edition só acessa uma lista de domínios confiáveis e `api.bcb.gov.br` pode estar fora dela, ou a API está fora do ar | Teste num notebook: `import requests; print(requests.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados/ultimos/3?formato=json", timeout=30).text)` |
| `ModuleNotFoundError: sgs_utils` | O notebook não enxerga a pasta `src/` | Confirme que o bundle foi publicado (`bundle deploy`) e rode pelo Job, não copiando só um notebook |
| `PERMISSION_DENIED` ao criar o catálogo | O usuário não pode criar catálogos | Informe um catálogo existente: `--var catalogo=<nome>` |
| Silver falha em `R5` | Chave repetida depois da deduplicação | Veja `silver.dq_resultados` e a bronze da série indicada |

## Limitações conhecidas

- **A landing guarda uma extração nova a cada execução do Job.** A Silver fica com a linha da extração mais
  recente de cada (série, data), então os números não se duplicam, mas a pasta cresce. Para um projeto em produção,
  valeria só gravar um arquivo novo quando o conteúdo mudar.
- **A API não informa data de atualização.** Por isso a versão do registro é o hash do valor: uma correção do BCB
  num valor antigo é detectada (o `MERGE` atualiza), mas não dá para saber *quando* o BCB corrigiu.
- **Os intervalos plausíveis (R4) são limites largos**, definidos olhando o perfil do dado; pegam só o impossível.
- **A Bronze é reescrita inteira** a cada execução (lê toda a landing). Simples e correto para este volume.
- **O `MERGE` e o `CREATE OR REPLACE TABLE` só rodam de verdade no Databricks.** Os testes locais cobrem as funções
  puras, os SELECTs e as conversões, não o Delta.

## Testes locais (sem Databricks)

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

Cobrem as funções puras (download com tentativas, validação, caminhos), a coerência do Job com os notebooks
(parâmetros, dependências, notebooks existentes, ausência de segredos), os SELECTs da Gold e as conversões da
Silver rodando num Spark local, e o HTML (estrutura bem formada, escape de texto, sem recursos externos, números
em formato brasileiro, páginas de `docs/` coerentes com os arquivos do projeto). **O que depende de Delta (o `MERGE` e o `CREATE OR REPLACE TABLE`) só se confere no Databricks.**

## Segurança

A API do SGS não usa chave. Se uma série futura precisar de chave, ela vai em **Databricks Secrets**
(`dbutils.secrets.get`), nunca neste repositório.
