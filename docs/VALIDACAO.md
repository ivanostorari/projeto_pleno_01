# Validação e evidências da execução

> Números e linhas de log copiados da execução real no workspace (saída dos notebooks exportada com
> `databricks jobs export-run` e consultas na Silver/Gold pelo SQL warehouse). Nada foi inventado.

- **Data da execução:** 09/12/2026
- **Workspace:** Databricks Free Edition (compute serverless)
- **Job:** `[dev programadordev41] sgs_lakehouse` (job_id `520076079106532`)
- **1ª execução:** `run_id = 826305854092693` · duração 2 min 29 s · tarefas 10/10 com sucesso
- **2ª execução (idempotência):** `run_id = 417422651543487` · duração 1 min 57 s · tarefas 10/10 com sucesso

![Tarefas do Job em verde](images/job_run.png)

## 0. Teste de acesso à API (antes de rodar o Job)

O Databricks Free Edition acessou `api.bcb.gov.br` sem bloqueio: as três tarefas `extracao_*` baixaram os dados
de dentro do workspace (seção 1). Resultado da célula de teste num notebook
(`requests.get(".../bcdata.sgs.433/dados/ultimos/3?formato=json")`):

```
<cole aqui o JSON que a célula de teste devolveu no notebook>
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

Linha impressa pela tarefa `silver`:

```
bronze <n> = <n> saíram por regra + <n> por repetição + <n> na Silver
```

| Regra | Série | Linhas violadoras | Decisão |
|---|---:|---:|---|
| R1 data válida | `<cod>` | `<n>` | saem da Silver |
| R2 valor numérico | `<cod>` | `<n>` | saem da Silver |
| R3 data não futura | `<cod>` | `<n>` | saem da Silver |
| R4 valor plausível | `<cod>` | `<n>` | ficam com marca |
| R5 chave sem repetição | — | `<n>` | o Job falha |

Intervalos plausíveis conferidos contra o perfil do dado (mínimo e máximo reais por série): `<cole o resumo>`.

## 3. Idempotência do `MERGE` (`DESCRIBE HISTORY`)

| Versão | Operação | Execução | Inseridas | Atualizadas |
|---:|---|---|---:|---:|
| `<n>` | `MERGE` | 1ª | `<n>` | `<n>` |
| `<n>` | `MERGE` | 2ª | **0** | **0** |

![Histórico Delta da Silver](images/silver_describe_history.png)

## 4. Gold contra a Silver

| Tabela Gold | Total na Gold | Total correspondente na Silver | Bate? |
|---|---:|---:|---|
| `gold.dolar_mensal` (soma de `n_cotacoes`) | `<n>` | `<n>` | `<sim/não>` |
| `gold.juro_real_anual` (soma de `meses_ipca`) | `<n>` | `<n>` | `<sim/não>` |
| `gold.juro_real_anual` (soma de `dias_selic`) | `<n>` | `<n>` | `<sim/não>` |

## 5. Bundle

```
databricks bundle validate -p dev   →  <cole a saída>
databricks bundle deploy   -p dev   →  <cole a saída>
```

## 6. Resposta à pergunta de negócio

`<2 a 4 linhas: o que as tabelas Gold mostram sobre dólar, Selic e inflação, com os números reais>`

## 7. Onde travou e como foi resolvido

| Problema | Como foi resolvido |
|---|---|
| `<ex.: a API foi bloqueada no Free Edition>` | `<o que você fez>` |
