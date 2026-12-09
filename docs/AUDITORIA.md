# Auditoria técnica (antes das correções)

Revisão do repositório feita **antes** de qualquer alteração, seguindo o plano de correção do projeto.
Base: commit `9748435` (branch `main`), execução real de 09/12/2026 descrita em [`VALIDACAO.md`](VALIDACAO.md).

## Problemas encontrados

| # | Problema | Arquivos | Gravidade |
|---|---|---|---|
| 1 | **Juro real com períodos diferentes.** A Gold já usa a relação de Fisher, mas compara a *média anual da meta Selic* (taxa ao ano) com o *IPCA acumulado nos meses disponíveis*. Em ano parcial isso distorce: em 2026 compara 10 meses de IPCA (4,10%) com uma taxa anual (14,36%) e mostra +9,86%. A metodologia e a limitação (meta ≠ taxa efetiva) não estão documentadas. | `src/04_gold.py`, `src/relatorio_html.py` | Alta |
| 2 | **Rejeitados não são guardados.** Linhas que saem da Silver por regra só são *contadas* em `silver.dq_resultados`; o valor original, o arquivo de origem e o motivo se perdem. | `src/03_silver.py` | Alta |
| 3 | **Data Quality incompleto.** Valor vazio é contado como "não numérico"; não há regra de integridade do código da série (pasta da landing × tabela); data repetida **dentro da mesma extração** é resolvida por `row_number()` sem critério (escolha arbitrária, pode alternar entre execuções); não há taxa de aprovação; a hora das regras vem de `datetime.now()` do driver, não de um relógio único. | `src/03_silver.py` | Alta |
| 4 | **Sem observabilidade.** Não existe tabela de execuções: duração, status, linhas lidas/gravadas/rejeitadas e mensagem de erro só aparecem na interface do Job. Falha de API não fica registrada em tabela. | todos os notebooks, `resources/sgs_job.yml` | Alta |
| 5 | **Testes sem MERGE.** O `MERGE` (inserção, atualização, reexecução sem mudança) só é verificado no Databricks; não há teste de rejeição com motivo nem de data repetida. O CI roda só em `main` e em pull request. | `tests/`, `.github/workflows/ci.yml` | Alta |
| 6 | **Documentação.** Falta diagrama, dicionário de dados, metodologia do juro real e possibilidades de evolução. | `README.md` | Média |
| 7 | **Relatório.** Não mostra total processado, aprovados, rejeitados, taxa de aprovação, status da execução, evolução mensal da Selic e do IPCA, nem o período de cada indicador. | `src/relatorio_html.py`, `src/05_relatorio_html.py` | Média |
| 8 | **Dado pessoal publicado.** `docs/VALIDACAO.md` traz o e-mail do usuário do workspace (saída do `bundle validate` e caminhos `/Workspace/Users/...`). Não há token, senha ou chave no repositório; `.databricks/` (que guarda host e e-mail localmente) já está no `.gitignore`. | `docs/VALIDACAO.md` | Alta |

## O que está correto e será preservado

Arquitetura medalhão (landing → bronze → silver → gold), extração parametrizada com novas tentativas, conferências
entre camadas (API × landing × bronze × silver × gold), `MERGE` por chave com versão por hash (idempotência comprovada:
2ª execução com 0 inseridas e 0 atualizadas), Job em YAML (DAB) e relatório HTML sem dependências externas.

## Ordem das correções e dependências

| Etapa | Correção | Depende de |
|---|---|---|
| 1 | Juro real no mesmo período (Fisher) e metodologia | — |
| 2 | Tabela `silver.sgs_rejeitados` | — |
| 3 | Novas regras de DQ e `silver.dq_metricas` (taxa de aprovação) | 2 (as rejeições alimentam as métricas) |
| 4 | Tabela `silver.pipeline_execucoes` e tarefa final de auditoria no Job | 2 e 3 (registra lidos, gravados e rejeitados) |
| 5 | Testes dos cenários críticos (MERGE com Delta no CI) | 1 a 4 |
| 6 e 7 | README e relatório | 1 a 4 |
| 8 | Retirar dado pessoal dos arquivos | — |
| 9 e 10 | Rodar o Job de novo e atualizar as evidências | todas |

## Riscos

- **Esquema da Silver não muda** (as regras novas só decidem o que entra), então o `MERGE` continua idempotente; as
  tabelas novas são criadas com `IF NOT EXISTS`.
- **Gold muda de colunas** (`CREATE OR REPLACE`): o relatório e os testes precisam acompanhar no mesmo commit.
- **Tarefa de auditoria com `run_if: ALL_DONE`:** precisa terminar com erro quando outra tarefa falhou, senão o Job
  apareceria como sucesso.
- **E-mail no histórico do Git:** retirar dos arquivos não apaga dos commits antigos; reescrever o histórico de `main`
  exige `push --force` e só deve ser feito com autorização explícita.
