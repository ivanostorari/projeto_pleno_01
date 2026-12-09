# Validação e evidências da execução

> Números e linhas de log copiados da execução real no workspace (saída dos notebooks exportada com
> `databricks jobs export-run` e consultas na Silver/Gold pelo SQL warehouse). Nada foi inventado.

- **Data da execução:** 09/12/2026
- **Workspace:** Databricks Free Edition (compute serverless)
- **Job:** `[dev programadordev41] sgs_lakehouse` (job_id `520076079106532`)
- **1ª execução:** `run_id = 826305854092693` · duração 2 min 29 s · tarefas 10/10 com sucesso
- **2ª execução (idempotência):** `run_id = 417422651543487` · duração 1 min 57 s · tarefas 10/10 com sucesso

![Tarefas do Job em verde](images/job_run.png)

*As 10 tarefas da 1ª execução (`run_id = 826305854092693`) terminaram em sucesso. A 2ª execução teve o mesmo
grafo e também 10/10 tarefas com sucesso.*

## 0. Teste de acesso à API (antes de rodar o Job)

O Databricks Free Edition acessou `api.bcb.gov.br` sem bloqueio: as três tarefas `extracao_*` baixaram os dados
de dentro do workspace (seção 1). Resultado da célula de teste rodada num notebook do workspace
(execução avulsa `run_id = 617570396608867`, SUCCESS), com
`requests.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados/ultimos/3?formato=json", timeout=30).text`:

```
[{"data":"01/08/2026","valor":"-0.32"},{"data":"01/09/2026","valor":"0.82"},{"data":"01/10/2026","valor":"0.14"}]
```

## 1. Landing e Bronze contra a API

1ª execução (landing vazia, um arquivo por série):

| Série | Registros que a API devolveu | Linhas no arquivo da landing | Linhas na Bronze | Bate? |
|---|---:|---:|---:|---|
| 1 · dolar_venda | 1489 | 1489 | 1489 | sim |
| 432 · selic_meta | 2169 | 2169 | 2169 | sim |
| 433 · ipca_mensal | 70 | 70 | 70 | sim |

Log das tarefas (1ª execução):

```
extracao_dolar_venda  OK · /Volumes/lakehouse_sgs/bronze/landing/sgs/serie=1/extracao=20261209T155026Z.jsonl
                           API: 1489 registros = volume: 1489 linhas
extracao_selic_meta   OK · /Volumes/lakehouse_sgs/bronze/landing/sgs/serie=432/extracao=20261209T155028Z.jsonl
                           API: 2169 registros = volume: 2169 linhas
extracao_ipca_mensal  OK · /Volumes/lakehouse_sgs/bronze/landing/sgs/serie=433/extracao=20261209T155028Z.jsonl
                           API: 70 registros = volume: 70 linhas
bronze_dolar_venda    OK · `lakehouse_sgs`.bronze.sgs_dolar_venda: 1489 linhas = landing (1 arquivo(s))
bronze_selic_meta     OK · `lakehouse_sgs`.bronze.sgs_selic_meta: 2169 linhas = landing (1 arquivo(s))
bronze_ipca_mensal    OK · `lakehouse_sgs`.bronze.sgs_ipca_mensal: 70 linhas = landing (1 arquivo(s))
```

Depois da 2ª execução a landing tem 2 arquivos por série e a Bronze tem o dobro (1489 × 2 = 2978,
2169 × 2 = 4338, 70 × 2 = 140), como previsto: a landing guarda todas as extrações e a Silver fica com a mais recente.

## 2. Silver contra a Bronze e Data Quality

Linhas impressas pela tarefa `silver`:

```
1ª execução:  bronze 3728 = 0 saíram por regra + 0 por repetição + 3728 na Silver
2ª execução:  bronze 7456 = 0 saíram por regra + 3728 por repetição + 3728 na Silver
              OK · `lakehouse_sgs`.silver.sgs_valores: 3728 linhas no total
```

Na 2ª execução as 3728 linhas "por repetição" são a extração anterior, que perde o desempate para a mais recente.

Resultado das regras (tabela `silver.dq_resultados`, mesmo resultado nas duas execuções):

| Regra | Série | Linhas violadoras | Decisão |
|---|---:|---:|---|
| R1 data válida | 1 · 432 · 433 | 0 · 0 · 0 | saem da Silver |
| R2 valor numérico | 1 · 432 · 433 | 0 · 0 · 0 | saem da Silver |
| R3 data não futura | 1 · 432 · 433 | 0 · 0 · 0 | saem da Silver |
| R4 valor plausível | 1 · 432 · 433 | 0 · 0 · 0 | ficam com marca |
| R5 chave sem repetição | — | 0 | o Job falha |

Intervalos plausíveis conferidos contra o perfil do dado (Silver, 01/2021 a 12/2026):

| Série | Linhas | Mínimo real | Máximo real | Intervalo plausível (R4) |
|---|---:|---:|---:|---|
| 1 · dolar_venda | 1489 | 4,6175 | 6,2086 | 0,5 a 20 |
| 432 · selic_meta | 2169 | 2,00 | 15,00 | 0 a 50 |
| 433 · ipca_mensal | 70 | −0,68 | 1,62 | −5 a 10 |

Todos os valores reais ficam dentro dos limites, com folga: a R4 pega só valor impossível, não oscilação normal.

## 3. Idempotência do `MERGE` (`DESCRIBE HISTORY`)

Linha impressa pela tarefa `silver`:

```
1ª execução:  MERGE: 3728 inseridas · 0 atualizadas · 3728 afetadas no total
2ª execução:  MERGE: 0 inseridas · 0 atualizadas · 0 afetadas no total
```

`DESCRIBE HISTORY lakehouse_sgs.silver.sgs_valores`:

| Versão | Operação | Execução | Horário (UTC) | Inseridas | Atualizadas |
|---:|---|---|---|---:|---:|
| 0 | `CREATE TABLE` | 1ª | 2026-12-09 15:51:15 | — | — |
| 1 | `MERGE` | 1ª | 2026-12-09 15:51:41 | 3728 | 0 |
| 2 | `MERGE` | 2ª | 2026-12-09 15:54:01 | **0** | **0** |

![Histórico Delta da Silver](images/silver_describe_history.png)

## 4. Gold contra a Silver

| Tabela Gold | Total na Gold | Total correspondente na Silver | Bate? |
|---|---:|---:|---|
| `gold.dolar_mensal` (soma de `n_cotacoes`) | 1489 | 1489 (série 1) | sim |
| `gold.juro_real_anual` (soma de `meses_ipca`) | 70 | 70 (série 433) | sim |
| `gold.juro_real_anual` (soma de `dias_selic`) | 2169 | 2169 (série 432) | sim |

Log da tarefa `gold` (igual nas duas execuções):

```
OK   dolar_mensal.n_cotacoes = silver (série 1): gold 1489 · silver 1489
OK   juro_real_anual.meses_ipca = silver (série 433): gold 70 · silver 70
OK   juro_real_anual.dias_selic = silver (série 432): gold 2169 · silver 2169
```

As duas tabelas Gold foram criadas com `COMMENT` (conferido em `information_schema.tables`).

## 5. Bundle

Databricks CLI v1.30.0, perfil `dev` autenticado pelo navegador (`databricks auth login`), sem token no repositório.

```
> databricks bundle validate -p dev
Name: lakehouse_sgs
Target: dev
Workspace:
  User: programadordev41@gmail.com
  Path: /Workspace/Users/programadordev41@gmail.com/.bundle/lakehouse_sgs/dev

Validation OK!

> databricks bundle deploy -p dev
Uploading bundle files to /Workspace/Users/programadordev41@gmail.com/.bundle/lakehouse_sgs/dev/files...
Created jobs.sgs_lakehouse
Resources: 1 created, 0 changed, 0 deleted, 0 unchanged

> databricks bundle run sgs_lakehouse -p dev
2026-12-09 11:49:50 "[dev programadordev41] sgs_lakehouse" QUEUED
2026-12-09 11:49:54 "[dev programadordev41] sgs_lakehouse" RUNNING
2026-12-09 11:52:27 "[dev programadordev41] sgs_lakehouse" TERMINATED SUCCESS
```

## 6. Resposta à pergunta de negócio

Tabela `gold.juro_real_anual`:

| Ano | IPCA acumulado | Selic meta média | Juro real aprox. |
|---:|---:|---:|---:|
| 2021 | 10,06% | 4,54% | **−5,02%** |
| 2022 | 5,78% | 12,55% | +6,39% |
| 2023 | 4,62% | 13,30% | +8,29% |
| 2024 | 4,83% | 10,94% | +5,83% |
| 2025 | 4,26% | 14,42% | +9,74% |
| 2026 (até out., parcial) | 4,10% | 14,36% | +9,86% |

**Os juros perderam da inflação só em 2021**: o IPCA de 10,06% ficou acima da Selic média de 4,54% (juro real de
cerca de −5%). De 2022 em diante a Selic subiu e ganhou da inflação todo ano, com juro real entre +5,8% e +9,9%.
O dólar (`gold.dolar_mensal`) oscilou entre R$ 4,62 e R$ 6,21 no período, sem seguir a inflação mês a mês.

O relatório HTML gerado pela tarefa `relatorio_html` nesta execução está em [`relatorio.html`](relatorio.html).

## 7. Onde travou e como foi resolvido

| Problema | Como foi resolvido |
|---|---|
| `bundle validate` falhava com "Unable to locate the bundle root" | O comando era rodado fora da pasta do projeto. Rodando na pasta que tem o `databricks.yml`, deu `Validation OK!` |
| A 1ª tentativa de `bundle deploy` falhou com `Organization ... has been cancelled or is not active yet (403 PERMISSION_DENIED)` | A conta do Free Edition ainda estava ativando. Depois de abrir o workspace no navegador, o mesmo `deploy` funcionou sem mudar nada no projeto |
| Teste local de segredos acusava arquivos de um `.venv` dentro do projeto | O teste passou a ignorar ambientes virtuais e caches (commit "Testes: varredura de segredos ignora ambientes virtuais e caches") |
| Testes Spark locais pulados no PC (Java 8; o PySpark 4 precisa de Java 17) | Rodam no CI do GitHub (Java 17), que passou |
