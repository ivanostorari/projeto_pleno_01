# Validação e evidências da execução

> Números e linhas de log copiados da execução real no workspace (saída dos notebooks exportada com
> `databricks jobs export-run` e consultas na Silver/Gold pelo SQL warehouse). Nada foi inventado.

- **Data das execuções:** 09/12/2026
- **Workspace:** Databricks Free Edition (compute serverless)
- **Job:** `[dev <usuário>] sgs_lakehouse` (job_id `520076079106532`)

| Rodada | Execução | `run_id` | Início | Duração | Resultado |
|---|---|---|---|---|---|
| Versão original | 1ª | `826305854092693` | 11:49 | 2 min 29 s | 10/10 tarefas com sucesso |
| Versão original | 2ª (idempotência) | `417422651543487` | 11:52 | 1 min 57 s | 10/10 tarefas com sucesso |
| **Após o plano de correção** | 1ª | `112465565197798` | 14:47 | 3 min 42 s | **11/11** tarefas com sucesso |
| **Após o plano de correção** | 2ª (idempotência) | `51724468635265` | 14:51 | 12 min 45 s | **11/11** tarefas com sucesso |
| Após o plano de correção | teste de falha (`anos_historico=0`) | `789233037245433` | 15:06 | — | falhou **de propósito**; falha registrada pela auditoria |
| Conferência geral | execução normal | `517994712837893` | 16:16 | 3 min 35 s | 11/11 tarefas com sucesso |
| **Revisão final** | execução com as correções | `102861400136664` | 16:50 | 3 min 42 s | **11/11** tarefas com sucesso |
| Revisão final | teste de falha (`anos_historico=0`) | `1080657430881285` | 16:55 | — | falhou **de propósito** |
| Revisão final | teste de falha, auditoria corrigida | `967976162155917` | 16:58 | — | falhou **de propósito**; 1 linha por tarefa |
| **Revisão final** | execução final | `813703092291546` | 17:06 | 7 min 51 s | **11/11** tarefas com sucesso |

Horários no fuso do computador que rodou os comandos (UTC−4); o `DESCRIBE HISTORY` mostra UTC. A seção **9** traz as evidências da revisão final (versão atual do código); a seção **8**, as
do plano de correção. As seções 0 a 7 são da versão original e continuam valendo como histórico. Os X vermelhos na
lista de execuções do Job são os testes de falha feitos de propósito.

![Tarefas do Job em verde](images/job_run.png)

*As 10 tarefas da 1ª execução da versão original (`run_id = 826305854092693`) terminaram em sucesso. Na versão
atual o grafo ganhou a 11ª tarefa, `auditoria`; os logs das execuções com 11/11 tarefas estão nas seções 8 e 9.*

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

A versão completa do histórico, até a versão 4, está na seção 8.3 e no print abaixo.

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
  User: <seu-email>
  Path: /Workspace/Users/<seu-email>/.bundle/lakehouse_sgs/dev

Validation OK!

> databricks bundle deploy -p dev
Uploading bundle files to /Workspace/Users/<seu-email>/.bundle/lakehouse_sgs/dev/files...
Created jobs.sgs_lakehouse
Resources: 1 created, 0 changed, 0 deleted, 0 unchanged

> databricks bundle run sgs_lakehouse -p dev
2026-12-09 11:49:50 "[dev <usuário>] sgs_lakehouse" QUEUED
2026-12-09 11:49:54 "[dev <usuário>] sgs_lakehouse" RUNNING
2026-12-09 11:52:27 "[dev <usuário>] sgs_lakehouse" TERMINATED SUCCESS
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

## 8. Execuções após o plano de correção (versão atual)

Mesmo Job, já com as correções: regras R1 a R9, tabela de rejeitados, métricas de qualidade, juro real pela
relação de Fisher, `gold.selic_ipca_mensal` e a tarefa `auditoria`. Comandos usados:

```
> databricks bundle validate -p dev
> databricks bundle deploy -p dev
> databricks bundle run sgs_lakehouse -p dev   (duas vezes)
```

### 8.1 Landing e Bronze

A API devolveu **1490** cotações do dólar, uma a mais que de manhã (entrou a cotação de 09/12). Selic e IPCA não
mudaram (2169 e 70). Log da tarefa `extracao_dolar_venda` na 1ª execução:

```
Série 1 (dolar_venda) de 2021-01-01 até 2026-12-09
OK · /Volumes/lakehouse_sgs/bronze/landing/sgs/serie=1/extracao=20261209T184814Z.jsonl
     API: 1490 registros = volume: 1490 linhas
```

A Bronze guarda todas as extrações (é histórico). Por isso ela cresce a cada execução:

| Série | Bronze após a 1ª | Bronze após a 2ª |
|---|---:|---:|
| 1 · dólar | 4468 (3 arquivos) | 5958 (4 arquivos) |
| 432 · Selic | 6507 | 8676 |
| 433 · IPCA | 210 | 280 |
| **Total** | **11185** | **14914** |

### 8.2 Silver: regras, rejeitados e métricas

Log da tarefa `silver` na 1ª execução (a 2ª é igual, com os números da coluna da direita acima):

```
Bronze: 11185 linhas em 3 série(s)
R7 integridade do código da série: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R1 chave sem nulo: data_ref válida: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R6 valor presente (não nulo nem vazio): 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R2 valor numérico: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R3 data_ref não está no futuro: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R8 mesma data com valores diferentes na mesma extração: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R9 cópia repetida da mesma data na mesma extração: 0 linha(s) violam -> saem da Silver e vão para silver.sgs_rejeitados
R4 valor no intervalo plausível: 0 linha(s) violam -> ficam com marca dq_valor_plausivel = false
Escopo: 11185 linhas na bronze
  - 0 saem por regra de qualidade (gravadas em `lakehouse_sgs`.silver.sgs_rejeitados)
  - 7456 saem por repetição (mesma série e data em extrações diferentes)
  = 3729 linhas candidatas à Silver
Rejeitados: 0 linha(s) nesta execução · 0 nova(s) em `lakehouse_sgs`.silver.sgs_rejeitados
Série 1: 4468 avaliadas · 4468 aprovadas · 0 rejeitadas · taxa de aprovação 100.00%
Série 432: 6507 avaliadas · 6507 aprovadas · 0 rejeitadas · taxa de aprovação 100.00%
Série 433: 210 avaliadas · 210 aprovadas · 0 rejeitadas · taxa de aprovação 100.00%
Silver contra a Bronze:
  bronze 11185 = 0 saíram por regra + 7456 por repetição + 3729 na Silver
OK · `lakehouse_sgs`.silver.sgs_valores: 3729 linhas no total
```

- A API do Banco Central não mandou nenhum dado ruim nessas execuções, então **nenhuma** linha foi rejeitada
  (`SELECT count(*) FROM lakehouse_sgs.silver.sgs_rejeitados` → `0`). As regras que rejeitam são provadas pelos
  testes com dados ruins de propósito (`tests/test_spark_local.py`, `tests/test_silver_regras.py`, rodados no CI).
- A 2ª execução teve 14914 = 0 + 11185 + 3729, com taxa de aprovação de 100,00% nas três séries
  (5958, 8676 e 280 linhas avaliadas).

### 8.3 Idempotência do `MERGE`

```
1ª execução (após correção):  MERGE: 1 inseridas · 0 atualizadas · 1 afetadas no total
2ª execução (após correção):  MERGE: 0 inseridas · 0 atualizadas · 0 afetadas no total
```

A 1ª inseriu **só** a cotação nova do dólar de 09/12. As 3728 linhas que já estavam na Silver não foram
reescritas, mesmo com o código novo. A 2ª, com os mesmos dados, não mexeu em nada.

`DESCRIBE HISTORY lakehouse_sgs.silver.sgs_valores` completo:

| Versão | Operação | Execução | Horário (UTC) | Inseridas | Atualizadas |
|---:|---|---|---|---:|---:|
| 0 | `CREATE TABLE` | original, 1ª | 2026-12-09 15:51:15 | — | — |
| 1 | `MERGE` | original, 1ª | 2026-12-09 15:51:41 | 3728 | 0 |
| 2 | `MERGE` | original, 2ª | 2026-12-09 15:54:01 | 0 | 0 |
| 3 | `MERGE` | corrigida, 1ª | 2026-12-09 18:49:49 | 1 | 0 |
| 4 | `MERGE` | corrigida, 2ª | 2026-12-09 18:53:03 | **0** | **0** |

![Histórico Delta da Silver](images/silver_describe_history.png)

*Saída da última célula da tarefa `silver` na 2ª execução corrigida (`run_id = 51724468635265`). A imagem foi
renderizada da exportação da saída da tarefa (`databricks jobs export-run`), sem nenhuma alteração nos dados.*

### 8.4 Gold contra a Silver

Log da tarefa `gold` (igual nas duas execuções):

```
OK   dolar_mensal.n_cotacoes = silver (série 1): gold 1490 · silver 1490
OK   juro_real_anual.meses_ipca = silver (série 433): gold 70 · silver 70
OK   juro_real_anual.dias_selic = silver (série 432): gold 2169 · silver 2169
OK   selic_ipca_mensal.meses_ipca = silver (série 433): gold 70 · silver 70
OK   selic_ipca_mensal.dias_selic = silver (série 432): gold 2169 · silver 2169
OK   juro_real_anual.dias_selic_periodo = dias corridos dos meses com IPCA: gold 2130 · silver 2130
```

As 8 tabelas de Silver e Gold têm `COMMENT` (conferido em `information_schema.tables`).

### 8.5 Juro real pela relação de Fisher

`gold.juro_real_anual`, com a Selic acumulada **só nos meses que já têm IPCA**:

| Ano | IPCA acumulado | Selic acumulada no período | **Juro real (Fisher)** | Cálculo antigo (Selic média − IPCA) |
|---:|---:|---:|---:|---:|
| 2021 | 10,06% | 4,51% | **−5,04%** | −5,02% |
| 2022 | 5,78% | 12,54% | **+6,38%** | +6,39% |
| 2023 | 4,62% | 13,29% | **+8,29%** | +8,29% |
| 2024 | 4,83% | 10,94% | **+5,83%** | +5,83% |
| 2025 | 4,26% | 14,41% | **+9,73%** | +9,74% |
| 2026 (01/01 a 31/10, parcial) | 4,10% | 11,89% | **+7,49%** | +9,86% |

Nos anos fechados os dois cálculos quase coincidem. Em 2026 o cálculo antigo **exagerava** o juro real
(+9,86% contra +7,49%): comparava a Selic de um ano inteiro com o IPCA de só 10 meses. A resposta à pergunta de
negócio não muda: a Selic perdeu da inflação só em 2021 e ganhou de 2022 em diante.

`gold.selic_ipca_mensal`, último mês com IPCA (out/2026): IPCA no mês 0,14%, IPCA em 12 meses 4,63%,
Selic meta no fim do mês 13,75%.

### 8.6 Auditoria (`silver.pipeline_execucoes`)

Cada tarefa grava a própria linha. A tarefa `auditoria` roda sempre no fim (`run_if: ALL_DONE`), confere pela API
de Jobs e grava as tarefas que não conseguiram se registrar. Linhas da 2ª execução (`run_id = 51724468635265`):

| Tarefa | Status | Duração (s) | Lidos | Gravados | Rejeitados |
|---|---|---:|---:|---:|---:|
| setup | SUCESSO | 3,1 | 0 | 0 | — |
| extracao_dolar_venda | SUCESSO | 9,8 | 1490 | 1490 | — |
| extracao_ipca_mensal | SUCESSO | 9,0 | 70 | 70 | — |
| extracao_selic_meta | SUCESSO | 4,9 | 2169 | 2169 | — |
| bronze_ipca_mensal | SUCESSO | 5,9 | 280 | 280 | — |
| bronze_selic_meta | SUCESSO | 8,0 | 8676 | 8676 | — |
| bronze_dolar_venda | SUCESSO | 6,2 | 5958 | 5958 | — |
| silver | SUCESSO | 39,8 | 14914 | 0 | 0 |
| gold | SUCESSO | 19,4 | 3729 | 150 | — |
| relatorio_html | SUCESSO | **607,3** | 103 | 1 | — |
| auditoria | SUCESSO | 3,0 | — | — | — |

```
11 tarefa(s) na execução 51724468635265 · 0 registrada(s) agora pela auditoria
OK · execução 51724468635265: todas as tarefas terminaram com sucesso
```

**Por que a 2ª execução levou 12 min 45 s:** só a tarefa `relatorio_html` demorou (607 s contra 7 s na 1ª). O
tempo inteiro ficou na célula que consulta a Gold. As mesmas consultas, rodadas no SQL warehouse, levam de 2 a
7 s cada, e o código não mudou entre as duas execuções. Foi lentidão pontual do serverless do Free Edition,
não erro do projeto. A auditoria registrou a duração, então fica visível.

### 8.7 Teste do caminho de falha

Para provar que uma falha fica registrada, rodei o Job com um parâmetro inválido:

```
> databricks bundle run sgs_lakehouse -p dev --params anos_historico=0
ValueError: anos_historico precisa ser pelo menos 1
Error: Task extracao_ipca_mensal failed!
```

Resultado em `silver.pipeline_execucoes` para o `run_id = 789233037245433`:

| Tarefa | Status | Quem registrou | Mensagem |
|---|---|---|---|
| setup | SUCESSO | a própria tarefa | — |
| extracao_dolar_venda, extracao_ipca_mensal, extracao_selic_meta | FALHA (3 tentativas cada) | auditoria | `Workload failed, see run output for details` |
| bronze_*, silver, gold, relatorio_html | PULADA | auditoria | `An upstream task failed.` |
| auditoria | FALHA (2 tentativas) | auditoria | `tarefas sem sucesso: bronze_dolar_venda, ...` |

- As tarefas que quebraram antes de conseguir gravar a própria linha foram registradas pela `auditoria`.
- A `auditoria` termina com erro de propósito quando alguma tarefa não teve sucesso, para o Job não aparecer
  verde.
- O Job não configura retentativas. As tentativas repetidas vieram do próprio Databricks serverless.
- Nenhuma tabela de dados foi alterada: a falha aconteceu antes da Bronze.

### 8.8 Onde travou (rodada de correção)

| Problema | Como foi resolvido |
|---|---|
| Testes Spark locais não abriam no Windows (`JAVA_GATEWAY_EXITED`) por causa do acento no caminho da pasta temporária | Rodar os testes com uma pasta temporária sem acento e o Java 17 |
| Testes com Delta precisam do `winutils` no Windows | Ficam pulados no PC e são **obrigatórios** no CI (Linux), com `EXIGIR_DELTA=1` |
| A máscara de segredos estragava o texto `<token>` dos exemplos | Corrigida a expressão regular e criado um teste para esse caso |
| `relatorio_html` levou 607 s na 2ª execução | Lentidão pontual do serverless (ver 8.6). Registrado, sem mudança no código |

## 9. Revisão final (versão atual)

Quatro pontos revistos: Selic acumulada pelos dias de vigência, meta vigente em todo mês de
`gold.selic_ipca_mensal`, integração da auditoria com o Job e, da análise técnica, o mês parcial do dólar e a
revisão rejeitada. Execução de referência: `run_id = 813703092291546` (11/11 tarefas com sucesso).

### 9.1 Selic acumulada pelos dias de vigência

O formato real da série 432 (consulta na Silver):

| Linhas | De | Até | Dias corridos no período | Buracos entre datas | Linhas em fim de semana | Mudanças de meta |
|---:|---|---|---:|---:|---:|---:|
| 2169 | 2021-01-01 | 2026-12-09 | 2169 | 0 | 620 | 31 |

A API manda uma linha por dia corrido. O cálculo antigo contava linhas, e só acertava por causa desse formato. O
novo calcula a vigência de cada meta (do dia em que aparece até a véspera da próxima) e soma os dias que caem
nos meses com IPCA. Antes de publicar, rodei o `SELECT` novo **só para leitura** no SQL warehouse e comparei com a
Gold que estava gravada:

| Ano | Dias no período | Selic no período | Juro real | Antes × depois |
|---:|---:|---:|---:|---|
| 2021 | 365 | 4,51% | −5,04% | igual |
| 2022 | 365 | 12,54% | +6,38% | igual |
| 2023 | 365 | 13,29% | +8,29% | igual |
| 2024 | 366 | 10,94% | +5,83% | igual |
| 2025 | 365 | 14,41% | +9,73% | igual |
| 2026 | 304 | 11,89% | +7,49% | igual |

Com os dados de hoje o resultado não muda. A correção protege contra dia faltando na API e contra uma série que
venha só com as datas de mudança. Os testes provam isso: a série só com as mudanças dá o mesmo juro que a série
diária, e o dia faltando continua coberto pela meta vigente.

### 9.2 Meta Selic vigente em todo mês

`gold.selic_ipca_mensal` agora tem um calendário de meses sem buraco. A meta de cada mês é a vigente no último dia
(no mês corrente, hoje), e a nova coluna `selic_meta_referencia` diz de que dia ela é. Na execução final:

| Mês | IPCA 12 meses | Meta vigente | Referência |
|---|---:|---:|---|
| 2026-12 | — | 13,75% | 2026-12-09 (mês em andamento) |
| 2026-11 | — | 13,75% | 2026-11-30 |
| 2026-10 | 4,63% | 13,75% | 2026-10-31 |

72 meses, 0 sem meta. Os 72 meses e as metas são iguais aos da Gold anterior (comparação de leitura no SQL
warehouse: 0 meses diferentes). Log da tarefa `gold`, com a conferência nova:

```
OK   dolar_mensal.n_cotacoes = silver (série 1): gold 1490 · silver 1490
OK   juro_real_anual.meses_ipca = silver (série 433): gold 70 · silver 70
OK   juro_real_anual.dias_selic = silver (série 432): gold 2169 · silver 2169
OK   selic_ipca_mensal.meses_ipca = silver (série 433): gold 70 · silver 70
OK   selic_ipca_mensal.dias_selic = silver (série 432): gold 2169 · silver 2169
OK   juro_real_anual.dias_selic_periodo = dias corridos dos meses com IPCA: gold 2130 · silver 2130
OK   selic_ipca_mensal: meses sem meta vigente depois da 1ª meta = 0: gold 0 · silver 0
```

### 9.3 Mês parcial do dólar e revisão rejeitada (análise técnica)

`gold.dolar_mensal` na execução final:

| Mês | Última cotação | Variação no mês | `ultima_cotacao_em` | `mes_completo` |
|---|---:|---:|---|---|
| 2026-12 | 5,6853 | +2,44% (até 09/12) | 2026-12-09 | **false** |
| 2026-11 | 5,5501 | +2,38% | 2026-11-30 | true |

O relatório mostra "Dólar · última cotação em 09/12" e "variação no mês até 09/12" no lugar de "fechamento". A
variação agora só compara meses vizinhos.

Revisão rejeitada: a tabela nova `silver.sgs_revisoes_rejeitadas` foi criada com `COMMENT` e ficou **vazia**
(`count(*) = 0`), porque a API não mandou nenhuma revisão inválida. Log da tarefa `silver`:

```
Revisões rejeitadas em uso: 0 data(s) com o valor anterior mantido (`lakehouse_sgs`.silver.sgs_revisoes_rejeitadas)
```

Os três passos de aceitação da análise (valor válido → revisão inválida → nova versão válida) são provados por
teste com Spark (`test_revisao_rejeitada_mantem_o_valor_anterior_e_fica_sinalizada`), não com dado real.

### 9.4 Auditoria e repetição automática do serverless

Na execução de teste de falha `1080657430881285`, a API de Jobs mostrou **2 tentativas** de cada extração e da
própria auditoria, sem retentativa configurada no YAML: o serverless do Free Edition repete sozinho o que falha. O
`max_retries: 0` que testei não teve efeito (0 é o valor padrão) e foi removido. A auditoria passou a usar a
última tentativa de cada tarefa e a não regravar a própria linha. Resultado em `967976162155917`:

| Tarefa | Linhas | Status | Mensagem |
|---|---:|---|---|
| setup | 1 | SUCESSO | — |
| extracao_dolar_venda, extracao_ipca_mensal, extracao_selic_meta | 1 cada | FALHA | `2 tentativas; a última: Workload failed, see run output for details` |
| bronze_*, silver, gold, relatorio_html | 1 cada | PULADA | `An upstream task failed.` |
| auditoria | **1** | FALHA | `tarefas sem sucesso: bronze_dolar_venda, bronze_ipca_mensal, …` (sem nomes repetidos) |

Na execução final `813703092291546`:

```
11 tarefa(s) (11 tentativa(s)) na execução 813703092291546 · 0 registrada(s) agora pela auditoria
```

`silver.pipeline_execucoes`: 11 linhas, todas `SUCESSO`.

### 9.5 Idempotência na versão final

`DESCRIBE HISTORY lakehouse_sgs.silver.sgs_valores`, últimas versões:

| Versão | Execução | Horário (UTC) | Inseridas | Atualizadas |
|---:|---|---|---:|---:|
| 5 | `517994712837893` | 2026-12-09 20:18:38 | 0 | 0 |
| 6 | `102861400136664` | 2026-12-09 20:53:22 | 0 | 0 |
| 7 | `813703092291546` | 2026-12-09 21:12:52 | 0 | 0 |

O código novo não reescreveu nenhuma linha da Silver: as 3729 continuam as mesmas.

### 9.6 Relatório

O relatório da execução final está em [`relatorio.html`](relatorio.html), com o visual novo: resposta no topo,
gráfico de juro real por ano e mês em andamento sinalizado.

A execução final levou 7 min 51 s, mais que as outras (3 min 35 s a 3 min 42 s). Pela auditoria, o tempo a mais
ficou em três tarefas que nas outras execuções levam cerca de 20 s: `extracao_selic_meta` (310,5 s),
`bronze_dolar_venda` (307,1 s) e `bronze_ipca_mensal` (307,0 s). O código dessas tarefas não mudou na revisão:
é a mesma lentidão pontual do serverless do Free Edition vista na seção 8.6.

### 9.7 Vínculo do workspace com o GitHub (Git Folder)

Criado um Git Folder no workspace apontando para este repositório (Databricks CLI, `repos create`):

```
> databricks repos create https://github.com/ivanostorari/projeto_pleno_01.git gitHub --path /Workspace/Users/<seu-email>/projeto_pleno_01
id 140661985814760 · branch main · head 8572c46 · https://github.com/ivanostorari/projeto_pleno_01.git
```

O commit do Git Folder (`8572c46`) é o mesmo do `main` no GitHub. O Job continua sendo publicado pelo bundle
(`databricks bundle deploy`); o Git Folder mostra no workspace qual versão do repositório está ligada.
