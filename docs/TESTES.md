# Testes: o que roda em cada ambiente

Os testes locais e do CI **não substituem** a execução no Databricks: o que depende do Unity Catalog, dos volumes,
da API de Jobs e da API SGS só se confere lá. Nada aqui é declarado como sucesso sem o resultado da execução.

| Cenário do plano de correção | Onde é testado | Arquivo / evidência |
|---|---|---|
| Inserção de registro novo (uma vez só) | Delta Lake local (CI) | `tests/test_delta_merge.py` |
| Alteração de registro histórico (MERGE atualiza) | Delta Lake local (CI) | `tests/test_delta_merge.py` |
| Reexecução sem mudanças (0 inseridas, 0 atualizadas) | Delta Lake local (CI) e Databricks | `tests/test_delta_merge.py`; `DESCRIBE HISTORY` em `docs/VALIDACAO.md` |
| Registro duplicado (mesma data na mesma extração; extrações diferentes) | Spark local | `tests/test_spark_local.py` (R8, R9) |
| Valor inválido rejeitado com motivo | Spark local e Delta (CI) | `tests/test_spark_local.py`, `tests/test_delta_merge.py` |
| Data futura rejeitada | Spark local | `tests/test_spark_local.py` (R3) |
| API indisponível: falha controlada, log e mensagem clara | Python puro | `tests/test_sgs_utils.py` (novas tentativas e `ErroSGS`), `tests/test_observabilidade.py`, `tests/test_projeto.py` |
| Juro real (Fisher, mesmo período) | Spark local | `tests/test_spark_local.py` |
| Contrato do Job (parâmetros, dependências, auditoria `ALL_DONE`) | Python puro | `tests/test_projeto.py` |
| Relatório HTML (estrutura, escape, sem recursos externos) | Python puro | `tests/test_relatorio_html.py` |
| Pipeline completo, conferências entre camadas, auditoria | **Databricks** | `docs/VALIDACAO.md` |

## Ambientes

| Ambiente | Como roda | O que fica de fora |
|---|---|---|
| **CI (GitHub Actions, Ubuntu, Python 3.12, Java 17)** | `ruff check .` e `python -m pytest -q` a cada push em `main` e `melhoria/**` | Unity Catalog, volumes, API de Jobs, API SGS real |
| **Windows local** (Python 3.12, Java 17) | os mesmos comandos | os testes de Delta (`test_delta_merge.py`) são **pulados**: gravar tabela Delta no Windows exige o `winutils` do Hadoop |
| **Databricks Free Edition** | `databricks bundle run sgs_lakehouse -p dev`, duas vezes | — (é o teste de integração) |

Rodar localmente (Java 17 no `JAVA_HOME`; no Windows, a pasta do projeto e a `TEMP` sem acento):

```bash
pip install -r requirements-dev.txt
ruff check .
python -m pytest -q
```
