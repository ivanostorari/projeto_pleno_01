# Validação e evidências da execução

> **Modelo para preencher.** Este arquivo só vale depois que você rodar o Job no **seu** workspace. Troque cada
> `<...>` pelo número ou print real. Não deixe nada inventado: se um item não rodou, escreva que não rodou.

- **Data da execução:** `<dd/mm/aaaa>`
- **Workspace:** Databricks Free Edition (compute serverless)
- **Job:** `[dev <usuário>] sgs_lakehouse`
- **1ª execução:** `run_id = <número>` · duração `<min:s>` · tarefas `<n>/<n>` com sucesso
- **2ª execução (idempotência):** `run_id = <número>` · duração `<min:s>` · tarefas `<n>/<n>` com sucesso

![Tarefas do Job em verde](images/job_run.png)

## 0. Teste de acesso à API (antes de rodar o Job)

Resultado da célula de teste num notebook do Databricks (`requests.get(".../ultimos/3?formato=json")`):

```
<cole aqui o JSON que a API devolveu>
```

## 1. Landing e Bronze contra a API

| Série | Registros que a API devolveu | Linhas no arquivo da landing | Linhas na Bronze | Bate? |
|---|---:|---:|---:|---|
| 1 · dolar_venda | `<n>` | `<n>` | `<n>` | `<sim/não>` |
| 432 · selic_meta | `<n>` | `<n>` | `<n>` | `<sim/não>` |
| 433 · ipca_mensal | `<n>` | `<n>` | `<n>` | `<sim/não>` |

(Linhas `OK · ... API: N registros = volume: N linhas` do log das tarefas `extracao_*` e `bronze_*`.)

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
