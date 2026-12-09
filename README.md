# Lakehouse de séries do Banco Central (API SGS) no Databricks

Projeto final do módulo de Databricks (trilha Engenheiro de Dados): leva dados de uma **API pública** até a
**camada Gold**, no Databricks Free Edition, com Unity Catalog, arquitetura medalhão, data quality com rejeitados
rastreáveis, reexecução segura (`MERGE` idempotente), auditoria das execuções e um **Job descrito em YAML
(Databricks Asset Bundle)**.

## A pergunta de negócio

> **O dólar e os juros estão acompanhando a inflação?** Como o dólar variou mês a mês e, em cada ano,
> a Selic ganhou ou perdeu da inflação (juro real)?

**Resposta** (execução real de 09/12/2026, `gold.juro_real_anual`): a Selic **perdeu** da inflação só em 2021
(juro real de −5,04%). De 2022 em diante ela **ganhou** todo ano, com juro real entre +5,83% e +9,73%. Em 2026,
ano ainda parcial (IPCA até outubro), o juro real está em +7,49%. O dólar oscilou entre R$ 4,62 e R$ 6,21 no
período, sem seguir a inflação mês a mês. Veja o [relatório real](docs/relatorio.html) e as evidências em
[`docs/VALIDACAO.md`](docs/VALIDACAO.md).

## Fonte dos dados

[API SGS do Banco Central do Brasil](https://dadosabertos.bcb.gov.br/) (séries temporais). É pública e
**não usa chave de acesso**, então este projeto não tem segredos. Séries usadas:

| Código | Nome no projeto | O que é | Periodicidade na API |
|---|---|---|---|
| 1 | `dolar_venda` | Dólar americano (venda), R$ por US$ | diária (dias úteis) |
| 432 | `selic_meta` | Meta da taxa Selic definida pelo Copom, % a.a. | diária (todos os dias corridos) |
| 433 | `ipca_mensal` | IPCA, variação mensal, % | mensal |

URL: `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/mm/aaaa&dataFinal=dd/mm/aaaa`

## Arquitetura

```mermaid
flowchart LR
    API[API SGS<br/>Banco Central] -->|01_extracao_landing<br/>1 tarefa por série| L[(bronze.landing<br/>volume JSONL)]
    L -->|02_bronze<br/>parametrizada| B[(bronze.sgs_*<br/>1 tabela por série)]
    B -->|03_silver<br/>regras de DQ + MERGE| S[(silver.sgs_valores)]
    B -.->|linhas rejeitadas| R[(silver.sgs_rejeitados)]
    B -.->|revisão inválida de data que já tinha valor| RV[(silver.sgs_revisoes_rejeitadas)]
    S -->|04_gold| G1[(gold.dolar_mensal)]
    S -->|04_gold| G2[(gold.juro_real_anual)]
    S -->|04_gold| G3[(gold.selic_ipca_mensal)]
    G1 & G2 & G3 -->|05_relatorio_html| H[/gold.relatorios<br/>relatorio.html/]
    X[06_auditoria<br/>run_if: ALL_DONE] -.-> E[(silver.pipeline_execucoes)]
```

| Camada | Responsabilidade | Objetos |
|---|---|---|
| **Landing** | guardar o que a API entregou, sem mudar nada, uma extração por arquivo | volume `bronze.landing`: `sgs/serie=<código>/extracao=<UTC>.jsonl` |
| **Bronze** | o mesmo dado em tabela, tudo texto, com arquivo de origem e hora da extração | `bronze.sgs_dolar_venda`, `bronze.sgs_selic_meta`, `bronze.sgs_ipca_mensal` |
| **Silver** | dado tipado com contrato (grão, chave, versão), regras de qualidade, rejeitados, revisões rejeitadas e métricas | `silver.sgs_valores`, `silver.sgs_rejeitados`, `silver.sgs_revisoes_rejeitadas`, `silver.dq_resultados`, `silver.dq_metricas` |
| **Gold** | tabelas que respondem à pergunta de negócio | `gold.dolar_mensal`, `gold.juro_real_anual`, `gold.selic_ipca_mensal`, volume `gold.relatorios` |
| **Auditoria** | uma linha por tarefa e execução, com status, duração e volumes | `silver.pipeline_execucoes` |

Tudo fica dentro de **um catálogo** (`lakehouse_sgs`, configurável).

## Decisões técnicas

- **Landing → Bronze parametrizada.** Um notebook de extração e um de Bronze atendem todas as séries; a pasta e a
  tabela saem de `serie_codigo` e `serie_nome`. Ninguém escolhe caminho à mão.
- **Conferência em cada passagem de camada.** API × arquivo da landing, landing × Bronze, Bronze × (rejeitadas +
  substituídas + Silver), Silver × Gold. Se não bater, a tarefa falha.
- **Silver: grão** uma linha por série e data; **chave** `(serie_codigo, data_ref)`; **versão** `hash_valor`
  (sha256 do valor), porque a API não informa data de atualização.
- **`MERGE` por chave**, atualizando só quando o hash do valor (ou a marca de plausibilidade) muda: rodar duas vezes
  com os mesmos dados dá **0 inseridas, 0 atualizadas**. O SQL fica em `src/silver_regras.py` e é o mesmo que os testes
  executam com Delta Lake.
- **Extrações repetidas não são erro:** a landing guarda todas; a Silver fica com a mais recente de cada (série,
  data), desempatada pela hora da extração lida do nome do arquivo.
- **Nada é descartado em silêncio:** toda linha que falha numa regra vai para `silver.sgs_rejeitados` com o valor
  original, a regra e o motivo.
- **Gold com `CREATE OR REPLACE TABLE ... COMMENT ... AS SELECT`** e conferência contra a Silver.
- **Auditoria fora das tarefas:** a tarefa `auditoria` roda sempre (`run_if: ALL_DONE`), registra quem falhou e faz
  o Job terminar com erro nesse caso.

## Regras de qualidade (Silver)

Cada linha rejeitada recebe a **primeira** regra que viola, nesta ordem:

| Regra | Verifica | Decisão |
|---|---|---|
| R7 | código da série na pasta da landing = série da tabela | sai → `silver.sgs_rejeitados` |
| R1 | `data_ref` válida (dd/mm/aaaa) | sai |
| R6 | valor presente (não nulo nem vazio) | sai |
| R2 | valor numérico | sai |
| R3 | `data_ref` não está no futuro | sai |
| R8 | mesma data com valores **diferentes** na mesma extração | saem todas as cópias (ambíguo) |
| R9 | cópia **exata** da mesma data na mesma extração | uma fica, as outras saem |
| R4 | valor no intervalo plausível da série | **fica**, com `dq_valor_plausivel = false`; a Gold ignora |
| R5 | chave `(serie_codigo, data_ref)` sem repetição depois da deduplicação | **o Job falha** |

**Intervalos plausíveis (R4)**, definidos em `src/silver_regras.py` com a justificativa de cada um. São largos de
propósito: pegam erro de escala, não oscilação de mercado.

| Série | Intervalo | Justificativa |
|---|---|---|
| 1 · dólar venda | R$ 0,50 a R$ 20,00 | desde o Plano Real ficou entre cerca de R$ 0,83 e R$ 6,30 |
| 432 · meta Selic | 0% a 50% a.a. | desde 1999 ficou entre 2% (2020-2021) e 45% (1999) |
| 433 · IPCA mensal | −5% a 10% | desde 1995 ficou entre cerca de −0,7% e 3% ao mês |

**Métricas por execução e série** (`silver.dq_metricas`): avaliados, aprovados, rejeitados, marcados como
implausíveis e `taxa_aprovacao_pct = aprovados / avaliados × 100`.

## Metodologia do juro real

`gold.juro_real_anual` usa a **relação de Fisher**, com Selic e IPCA **no mesmo período**:

```
juro_real_pct = ((1 + Selic_período / 100) / (1 + IPCA_período / 100) - 1) × 100
```

- **Período de referência:** os meses do ano com IPCA publicado (`periodo_inicio` a `periodo_fim`). Ano completo =
  12 meses; o ano corrente é parcial (`ano_completo = false`).
- **IPCA_período:** variações mensais compostas, `Π(1 + ipca_mês/100) − 1`.
- **Selic_período:** cada meta Selic (taxa ao ano) pesa pelos **dias em que ficou vigente** dentro desses mesmos
  meses: `Π(1 + meta/100)^(dias_vigentes/dias_do_ano) − 1`. A vigência vai do dia em que a meta aparece até a
  véspera da próxima; a última vale até hoje. Assim o resultado não depende de a API mandar uma linha por dia
  (como faz hoje) ou só as datas de mudança, e um dia que faltar na API continua coberto pela meta vigente.
- **Cobertura conferida:** a soma dos dias de vigência (`dias_selic_periodo`) tem que ser igual aos dias corridos
  dos meses com IPCA; se o histórico da Selic começar depois, a tarefa `gold` falha em vez de calcular errado.
- **Base de dias:** dias corridos (365 ou 366). Com a meta constante o ano inteiro, a Selic do período é exatamente
  a meta. A convenção oficial de 252 dias úteis precisaria do calendário de feriados da ANBIMA e muda pouco o
  resultado anual.
- **Exemplo:** meta de 12% o ano todo e IPCA de 5% → `(1,12 / 1,05 − 1) × 100 = 6,67%` (está nos testes).
- **Limitação:** a série 432 é a **meta** do Copom, não a taxa efetivamente praticada (Selic over, que costuma ficar
  alguns centésimos abaixo). O resultado é uma aproximação do juro real realizado.
- `juro_real_aprox_pct` (média anual da meta × IPCA acumulado) fica só como referência: em ano parcial compara uma
  taxa de 12 meses com inflação de menos meses e não deve ser usado para concluir.

## Dicionário de dados

<details>
<summary><b>silver.sgs_valores</b>: uma linha por série e data</summary>

| Coluna | Tipo | Descrição |
|---|---|---|
| `serie_codigo` | INT | código da série no SGS (chave) |
| `serie_nome` | STRING | nome legível da série |
| `data_ref` | DATE | data a que o valor se refere; na série mensal, o dia 1º do mês (chave) |
| `valor` | DECIMAL(18,6) | dólar em R$; Selic e IPCA em % |
| `dq_valor_plausivel` | BOOLEAN | `false` se o valor está fora do intervalo plausível (R4) |
| `hash_valor` | STRING | sha256 do valor: versão do registro |
| `atualizado_em` | TIMESTAMP | quando a linha foi inserida ou teve o valor alterado |
</details>

<details>
<summary><b>silver.sgs_rejeitados</b>: linhas que não entraram na Silver</summary>

| Coluna | Tipo | Descrição |
|---|---|---|
| `serie_codigo` | INT | código da série |
| `data_ref` | STRING | data como veio da API (sem conversão) |
| `valor_original` | STRING | valor como veio da API (sem conversão) |
| `regra_violada` | STRING | código da regra (R1, R2, R3, R6, R7, R8 ou R9) |
| `motivo_rejeicao` | STRING | motivo legível |
| `arquivo_origem` | STRING | arquivo da landing de onde a linha veio |
| `run_id` | STRING | execução da Silver que registrou a rejeição pela primeira vez |
| `data_processamento` | TIMESTAMP | quando a rejeição foi registrada pela primeira vez |
</details>

<details>
<summary><b>silver.sgs_revisoes_rejeitadas</b>: revisão mais nova rejeitada, valor anterior mantido</summary>

Refeita a cada execução. Uma linha por (série, data) em que a extração **mais nova** trouxe um valor inválido para
uma data que já tinha valor válido. A Silver e a Gold seguem com o último valor válido; o relatório mostra o aviso.
Quando chega uma versão válida mais nova, a data sai daqui.

| Coluna | Descrição |
|---|---|
| `serie_codigo`, `data_ref` | série e data |
| `valor_em_uso`, `extracao_em_uso` | último valor válido (o que está na Silver) e de qual extração veio |
| `valor_rejeitado`, `regra_violada`, `motivo_rejeicao` | a revisão rejeitada, como veio da API, e por quê |
| `extracao_rejeitada`, `arquivo_rejeitado` | extração e arquivo da landing da revisão rejeitada |
</details>

<details>
<summary><b>silver.dq_resultados</b> e <b>silver.dq_metricas</b>: qualidade por execução</summary>

`dq_resultados`: `run_id`, `executado_em`, `regra`, `serie_codigo`, `linhas_violadoras`, `decisao` (cada regra
medida sozinha; uma linha pode violar mais de uma).

`dq_metricas`: `run_id`, `executado_em`, `serie_codigo`, `avaliados`, `aprovados`, `rejeitados`,
`marcados_implausiveis`, `taxa_aprovacao_pct`.
</details>

<details>
<summary><b>silver.pipeline_execucoes</b>: auditoria do Job</summary>

| Coluna | Tipo | Descrição |
|---|---|---|
| `job_run_id` | STRING | execução do Job (`manual` fora do Job) |
| `tarefa` | STRING | tarefa do Job |
| `serie_codigo` | INT | série tratada, quando houver |
| `inicio`, `fim` | TIMESTAMP | horários em UTC |
| `duracao_s` | DOUBLE | duração em segundos |
| `status` | STRING | SUCESSO, FALHA, CANCELADA ou PULADA |
| `registros_lidos`, `registros_gravados`, `registros_rejeitados` | BIGINT | volumes da tarefa |
| `mensagem_erro` | STRING | mensagem da falha, sem segredo nem dado pessoal |
| `registrado_por` | STRING | `tarefa` (o próprio notebook) ou `auditoria` |

O serverless do Free Edition **repete sozinho** a tarefa que falhou (a API mostra `attempt_number` 0, 1…, mesmo sem
retentativa no YAML). A auditoria usa o resultado da **última tentativa** de cada tarefa: falhou e deu certo na
repetição conta como sucesso. Ela grava uma linha por tarefa, com "N tentativas; a última: …" na mensagem, e não
duplica a própria linha quando ela mesma é repetida.
</details>

<details>
<summary><b>gold.dolar_mensal</b>: uma linha por mês</summary>

| Coluna | Descrição |
|---|---|
| `mes`, `n_cotacoes`, `media`, `minimo`, `maximo` | mês e estatísticas das cotações |
| `fechamento` | última cotação do mês. **Só é fechamento quando `mes_completo = true`**; no mês em andamento é a última cotação disponível |
| `variacao_pct_fechamento_mes` | contra o mês **imediatamente** anterior; nula se esse mês faltar |
| `ultima_cotacao_em` | data da última cotação usada |
| `mes_completo` | `false` no mês em andamento |
</details>

<details>
<summary><b>gold.selic_ipca_mensal</b>: uma linha por mês</summary>

Uma linha por mês do calendário, **sem buraco**, do primeiro ao último dado das duas séries.

| Coluna | Descrição |
|---|---|
| `mes` | mês |
| `ipca_mensal_pct`, `ipca_12m_pct` | IPCA do mês e composto dos últimos 12 meses (nulo sem os 12 meses de dado) |
| `selic_meta_fim_mes_pct` | **meta vigente** no fim do mês: a última decisão do Copom até essa data (mês sem linha de Selic recebe a meta anterior; nula só antes da primeira meta conhecida) |
| `selic_meta_referencia` | data em que a meta foi lida: o último dia do mês ou, no mês corrente, hoje |
| `meses_ipca`, `dias_selic` | linhas da Silver no mês (para a conferência com a Silver) |
</details>

<details>
<summary><b>gold.juro_real_anual</b>: uma linha por ano</summary>

| Coluna | Descrição |
|---|---|
| `ano` | ano |
| `meses_ipca`, `dias_selic`, `dias_selic_periodo` | meses de IPCA; linhas de meta Selic no ano; dias de vigência da meta no período |
| `periodo_inicio`, `periodo_fim` | período de referência (meses com IPCA) |
| `ipca_acumulado_pct` | IPCA acumulado no período |
| `selic_acumulada_periodo_pct` | meta Selic composta pelos dias de vigência no período |
| `juro_real_pct` | **juro real pela relação de Fisher** |
| `selic_meta_media_pct`, `selic_meta_fim_pct` | média da meta no ano e meta no último dia |
| `juro_real_aprox_pct` | referência com a média anual (não usar para concluir em ano parcial) |
| `ano_completo` | `true` quando há 12 meses de IPCA |
</details>

## Como rodar

### Pré-requisitos

- Conta no **Databricks Free Edition** (compute serverless).
- **Databricks CLI** 0.205 ou mais novo: <https://docs.databricks.com/dev-tools/cli/install>.
- Git.

### Passo a passo

```bash
git clone https://github.com/ivanostorari/projeto_pleno_01.git
cd projeto_pleno_01

# 1) Autenticar no seu workspace (abre o navegador; nenhum token fica neste repositório)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile dev

# 2) Validar, publicar e rodar o Job (rode o "run" duas vezes para ver a idempotência)
databricks bundle validate -p dev
databricks bundle deploy   -p dev
databricks bundle run sgs_lakehouse -p dev
```

O `run` acompanha o Job até o fim. No workspace, o Job aparece em **Jobs & Pipelines** como
`[dev <seu-usuario>] sgs_lakehouse`.

### Parâmetros do Job

| Parâmetro | Padrão | Para quê |
|---|---|---|
| `catalogo` | `lakehouse_sgs` | catálogo onde tudo é criado |
| `anos_historico` | `5` | anos de histórico a baixar (de 1º de janeiro até hoje) |
| `series` | `1:dolar_venda,432:selic_meta,433:ipca_mensal` | séries consideradas pela Silver |

Exemplo: `databricks bundle run sgs_lakehouse -p dev --params anos_historico=3`.

> Para **incluir outra série**, acrescente um par extração + bronze em `resources/sgs_job.yml` (e na lista de
> dependências da `auditoria`), o intervalo plausível justificado em `PLAUSIVEL` (`src/silver_regras.py`) e a série
> em `series`.

### Como conferir que funcionou

1. Todas as tarefas terminam com sucesso, inclusive `auditoria`.
2. No notebook da Silver, o segundo `run` imprime `MERGE: 0 inseridas · 0 atualizadas`.
3. Consultas:

```sql
SELECT * FROM lakehouse_sgs.gold.juro_real_anual ORDER BY ano;
SELECT * FROM lakehouse_sgs.silver.dq_metricas ORDER BY executado_em DESC, serie_codigo;
SELECT regra_violada, motivo_rejeicao, count(*) FROM lakehouse_sgs.silver.sgs_rejeitados GROUP BY ALL;
SELECT tarefa, status, duracao_s, registros_lidos, registros_gravados, registros_rejeitados, mensagem_erro
FROM lakehouse_sgs.silver.pipeline_execucoes ORDER BY inicio DESC;
```

## O relatório em HTML

A tarefa `relatorio_html` lê a Gold, a qualidade, as revisões rejeitadas e a auditoria da execução e grava **uma
página única** em `/Volumes/<catalogo>/gold/relatorios/relatorio.html` (também aparece no próprio notebook):

- **No topo, a resposta:** uma frase ("A Selic perdeu da inflação em 2021 e ganhou em 2022…") e cartões com o juro
  real do último ano, a meta Selic vigente, o IPCA em 12 meses e o dólar.
- **Gráficos primeiro, tabela a um clique:** juro real por ano (acima de zero = Selic ganhou), IPCA × Selic no mesmo
  período, Selic e IPCA mês a mês, dólar mês a mês. Ao passar o mouse aparecem os valores.
- **Mês em andamento não é chamado de fechamento:** o cartão e a tabela mostram "última cotação em dd/mm" e
  "variação no mês até dd/mm", e o ponto do gráfico fica vazado.
- **Qualidade e execução:** total processado, aprovados, rejeitados, taxa de aprovação, aviso de revisão rejeitada,
  status de cada tarefa e fontes e períodos de cada série.
- Sem internet e sem JavaScript (CSS + SVG), modo claro e escuro, cores das séries validadas para daltonismo.

- **Baixar:** no workspace, **Catalog → lakehouse_sgs → gold → relatorios → relatorio.html → Download**.
- **Ver sem rodar nada:** `docs/relatorio.html` (relatório real de uma execução), `docs/exemplo_relatorio.html`
  (dados **fictícios**, só para mostrar o layout) e `docs/index.html` (resumo do projeto).

## Mapa de evidências (exigência → onde ver)

| Exigência | Onde está no repositório | Evidência da execução real |
|---|---|---|
| API pública + pergunta de negócio | seções *A pergunta de negócio* e *Fonte dos dados* | — |
| Landing → Bronze parametrizada | `src/01_extracao_landing.py`, `src/02_bronze.py`, `resources/sgs_job.yml` | `docs/VALIDACAO.md`, seções 1 e 8.1 |
| Conferência landing × API | fim de `01_extracao_landing.py` (falha a tarefa se não bater) | `docs/VALIDACAO.md`, seções 1 e 8.1 |
| Silver com contrato, DQ e rejeitados rastreáveis | `src/03_silver.py`, `src/silver_regras.py` | `docs/VALIDACAO.md`, seção 8.2 |
| `MERGE` idempotente (2º run = 0 linhas) | `src/silver_regras.py` (`MERGE_SILVER`), `tests/test_delta_merge.py` | `docs/VALIDACAO.md`, seções 3 e 8.3 |
| Gold com `COMMENT`, juro real (Fisher) e conferência × Silver | `src/04_gold.py` | `docs/VALIDACAO.md`, seções 8.4 e 8.5 |
| Job em YAML (DAB) com auditoria | `databricks.yml`, `resources/sgs_job.yml`, `src/06_auditoria.py` | `docs/VALIDACAO.md`, seções 5, 8.6, 8.7 e 9.4 (falha registrada) |
| Revisão final (Selic por vigência, meta mensal, mês parcial, revisões rejeitadas) | `src/04_gold.py`, `src/03_silver.py`, `src/silver_regras.py` | `docs/VALIDACAO.md`, seção 9 |
| Testes por ambiente | `tests/`, `docs/TESTES.md` | CI do GitHub Actions |
| Auditoria técnica e plano de correção | `docs/AUDITORIA.md` | histórico do Git (um commit por etapa) |

> As evidências da execução real ficam em `docs/VALIDACAO.md`, com números, logs e prints do workspace.
> Os testes locais e do CI não substituem a execução no Databricks.

## Estrutura do repositório

```
databricks.yml            # bundle: variáveis e target dev
resources/sgs_job.yml     # Job: setup → extração e bronze por série → silver → gold → relatório → auditoria
src/
  00_setup.py             # catálogo, schemas bronze/silver/gold, volumes, tabela de auditoria
  01_extracao_landing.py  # API → volume, conferido contra a API; registra falha da API
  02_bronze.py            # landing → bronze (parametrizada)
  03_silver.py            # contrato, data quality, rejeitados, métricas, MERGE
  04_gold.py              # CREATE OR REPLACE TABLE ... COMMENT ... + conferência
  05_relatorio_html.py    # lê a Gold e grava o relatório HTML no volume gold.relatorios
  06_auditoria.py         # roda sempre: registra status, duração e erro de cada tarefa
  sgs_utils.py            # funções puras (download com tentativas, validação, caminhos)
  sgs_sql.py              # expressões de conversão da Silver
  silver_regras.py        # regras de DQ, faixas plausíveis, SQL dos MERGE e das tabelas de qualidade
  observabilidade.py      # tabela pipeline_execucoes e limpeza das mensagens de erro
  relatorio_html.py       # gerador do HTML (Python puro: CSS e gráficos SVG embutidos)
docs/
  AUDITORIA.md            # auditoria técnica feita antes das correções
  TESTES.md               # cenários de teste e onde cada um roda
  VALIDACAO.md            # evidências da execução real
  index.html              # página do projeto
  relatorio.html          # relatório REAL gerado pelo Job
  exemplo_relatorio.html  # exemplo do relatório com DADOS FICTÍCIOS
scripts/gerar_exemplo.py  # regenera docs/exemplo_relatorio.html
tests/                    # pytest: funções puras, Spark local e MERGE com Delta Lake
```

## Problemas comuns

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `extracao_*` falha com `ErroSGS ... falhou após 3 tentativas` | `api.bcb.gov.br` fora da lista de domínios do Free Edition, ou API fora do ar | A falha fica em `silver.pipeline_execucoes`. Teste num notebook: `requests.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados/ultimos/3?formato=json", timeout=30).text` |
| `ModuleNotFoundError: sgs_utils` | O notebook não enxerga a pasta `src/` | Publique com `bundle deploy` e rode pelo Job |
| `PERMISSION_DENIED` ao criar o catálogo | O usuário não pode criar catálogos | `--var catalogo=<nome>` no deploy e `--params catalogo=<nome>` no run |
| `Organization ... is not active yet (403)` no deploy | Conta nova do Free Edition ainda ativando | Abra o workspace no navegador e rode o deploy de novo |
| Silver falha em `R5` | Chave repetida depois da deduplicação | Veja `silver.dq_resultados` e a Bronze da série indicada |
| `auditoria` falha | Alguma tarefa anterior não terminou com sucesso (a falha é de propósito, para o Job não ficar verde) | Veja `mensagem_erro` em `silver.pipeline_execucoes`. A tarefa aparece com 2 tentativas porque o serverless repete o que falha |

## Limitações conhecidas

- **A landing guarda uma extração nova a cada execução.** A Silver fica com a mais recente de cada (série, data), então
  os números não se duplicam, mas a pasta cresce e a Bronze (reescrita inteira) cresce junto.
- **A API não informa data de atualização.** A versão do registro é o hash do valor: uma correção do BCB num valor
  antigo é detectada (o `MERGE` atualiza), mas não dá para saber *quando* o BCB corrigiu.
- **Meta Selic ≠ Selic efetiva.** O juro real é uma aproximação (ver *Metodologia*).
- **Os intervalos plausíveis (R4) são largos:** pegam o impossível, não anomalias sutis.
- **R9 guarda uma linha por cópia distinta:** duas cópias idênticas rejeitadas no mesmo arquivo viram uma linha em
  `silver.sgs_rejeitados` (mesma chave de rejeição).
- **Testes de Delta não rodam no Windows** sem o `winutils` do Hadoop; rodam no CI (Linux). Ver `docs/TESTES.md`.

## Possibilidades de evolução

- Gravar na landing só quando o conteúdo mudar (hash do arquivo) e tornar a Bronze incremental (Auto Loader).
- Comparar o juro real da meta (432) com o da **Selic efetiva acumulada no mês** (série 4390), nos mesmos meses do
  IPCA, para medir o tamanho da aproximação.
- Reduzir o reprocessamento: a cada execução a Bronze relê todas as extrações (na revisão final, 22.372 linhas na
  Bronze para 3.729 na Silver). Gravar na landing só quando o conteúdo mudar e ler só arquivos novos.
- Alertas: notificação do Job por e-mail ou webhook quando a `auditoria` falhar.
- Regras de anomalia estatística (variação diária fora de N desvios) além das faixas fixas.
- Ambiente `prod` no bundle, com *service principal* e agendamento diário.

## Testes locais (sem Databricks)

```bash
pip install -r requirements-dev.txt   # Java 17 no JAVA_HOME para os testes com Spark
ruff check .
python -m pytest -q
```

Cobrem as funções puras, o contrato do Job, as regras de qualidade e o juro real num Spark local, o `MERGE` com
Delta Lake (CI), a auditoria e o HTML. Detalhes e o que roda em cada ambiente: `docs/TESTES.md`.

## Segurança

A API do SGS não usa chave. O login no Databricks é feito pelo navegador (`databricks auth login`) e fica no perfil
local do CLI, fora do repositório; `.databricks/`, `.databrickscfg` e `.env` estão no `.gitignore`. As mensagens
gravadas na auditoria passam por uma limpeza que tira token, senha, e-mail e pasta de usuário. Se uma série futura
precisar de chave, ela vai em **Databricks Secrets** (`dbutils.secrets.get`), nunca neste repositório.
