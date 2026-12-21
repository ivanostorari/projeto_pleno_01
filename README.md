# Lakehouse SGS — Banco Central do Brasil

Pipeline de Engenharia de Dados no Databricks que extrai séries públicas da API SGS, aplica arquitetura medalhão e produz tabelas analíticas para responder:

> **O dólar e os juros estão acompanhando a inflação?**

## Resposta de negócio

A Gold compara dólar, meta Selic e IPCA no período disponível. O juro real anual é calculado pela relação de Fisher, alinhando Selic e IPCA aos mesmos meses publicados. O ano corrente é identificado como parcial. Os resultados atualizados devem ser consultados nas tabelas Gold e no relatório gerado pela execução mais recente — os números históricos estão documentados em [VALIDACAO.md](docs/VALIDACAO.md).

## Fonte e séries

Fonte: [API SGS do Banco Central](https://dadosabertos.bcb.gov.br/). API pública, sem chave.

| Código | Série | Frequência |
|---:|---|---|
| 1 | Dólar venda | Diária (dias úteis) |
| 432 | Meta Selic | Diária |
| 433 | IPCA mensal | Mensal |

## Arquitetura

```text
API SGS
  └─ 01_extracao_landing.py → Volume bronze.landing (JSONL imutável)
       └─ 02_bronze.py → Auto Loader + checkpoint → tabelas Bronze (append)
            └─ 03_silver.py → contrato + DQ + rejeitados + MERGE idempotente
                 └─ 04_gold.py → tabelas analíticas
                      └─ 05_relatorio_html.py → relatório
06_auditoria.py → auditoria das tarefas (run_if: ALL_DONE)
```

- **Landing:** preserva cada resposta da API em arquivo separado.
- **Bronze:** Auto Loader processa apenas arquivos ainda não vistos pelo checkpoint; append-only, schema explícito e sem `overwriteSchema`.
- **Silver:** tipagem, regras de qualidade, rastreabilidade de rejeições e `MERGE` por (série, data). Reexecutar dados idênticos não altera linhas.
- **Gold:** tabelas para dólar mensal, juro real anual e Selic/IPCA mensal.
- **Auditoria:** registra status, duração e volumes por tarefa.

## Decisões técnicas

1. **Ingestão incremental:** Auto Loader com `cloudFiles`, `availableNow` e checkpoint persistido em `bronze.checkpoints`. A primeira execução processa os arquivos já existentes; as seguintes processam apenas novos arquivos.
2. **Contrato Bronze:** schema explícito e `cloudFiles.schemaEvolutionMode=none`; mudanças inesperadas exigem revisão deliberada.
3. **Idempotência:** checkpoint impede reprocessamento de arquivos já reconhecidos na Bronze; MERGE da Silver evita atualizações sem mudança de conteúdo.
4. **Qualidade:** regras R1–R9, métricas por série/execução e armazenamento rastreável de rejeitados.
5. **Custo:** não há contagem/releitura integral da landing após cada ingestão; o trabalho da Bronze é proporcional aos arquivos novos.

## Como executar

Pré-requisitos: workspace Databricks com Unity Catalog, Databricks CLI e Git.

```bash
git clone https://github.com/ivanostorari/projeto_pleno_01.git
cd projeto_pleno_01
databricks auth login --host https://<workspace>.cloud.databricks.com --profile dev
databricks bundle validate -p dev
databricks bundle deploy -p dev
databricks bundle run sgs_lakehouse -p dev
```

Execute o Job novamente sem adicionar arquivos para conferir a ingestão incremental (Bronze deve gravar zero linhas novas) e a idempotência da Silver (MERGE sem inserções/atualizações).

Parâmetros do bundle: `catalogo`, `anos_historico` e `series`. Configuração das tarefas e dependências: [resources/sgs_job.yml](resources/sgs_job.yml).

## Estrutura principal

| Caminho | Responsabilidade |
|---|---|
| `src/01_extracao_landing.py` | API SGS → landing |
| `src/02_bronze.py` | Auto Loader → Bronze incremental |
| `src/03_silver.py` / `src/silver_regras.py` | contrato, DQ e MERGE |
| `src/04_gold.py` | tabelas analíticas |
| `src/06_auditoria.py` | auditoria do Job |
| `databricks.yml` | Databricks Asset Bundle |
| `resources/sgs_job.yml` | parâmetros, tarefas e dependências |
| `tests/` | testes unitários e de integração |

## Evidências e validação

Consulte [docs/VALIDACAO.md](docs/VALIDACAO.md). A documentação distingue resultados históricos da versão anterior dos testes que ainda precisam ser executados após a adoção do Auto Loader. Não considere a nova ingestão validada até concluir as duas execuções de aceitação no workspace.

## Segurança

A API SGS não exige chave. Credenciais de acesso ao Databricks são gerenciadas pelo perfil local da CLI e não devem ser armazenadas no repositório.
