# Validação e evidências

Este documento é um **índice de aceitação**, não uma declaração de que a revisão incremental já foi executada no workspace. As evidências antigas abaixo são históricas e correspondem à implementação anterior da Bronze com leitura integral.

## 1. Mudanças desta revisão

- [x] Bronze alterada para Auto Loader (`cloudFiles`).
- [x] Checkpoint e schema location separados por código de série, em volume persistente.
- [x] Gravação Delta em `append`; removidos `overwrite` e `overwriteSchema`.
- [x] `availableNow` para processar arquivos pendentes e encerrar o Job.
- [x] Volume `bronze.checkpoints` criado no setup.
- [ ] Validar bundle no workspace.
- [ ] Executar Job com landing já populada e conferir ingestão inicial.
- [ ] Executar Job novamente sem arquivo novo: Bronze deve registrar **0 linhas novas**.
- [ ] Adicionar/gerar um novo arquivo de landing e executar: somente o novo arquivo deve ser ingerido.
- [ ] Confirmar que a Silver mantém o MERGE idempotente (0 inseridas e 0 atualizadas na repetição).
- [ ] Confirmar auditoria e tabelas Gold após as execuções.

## 2. Comandos de validação

```bash
databricks bundle validate -p dev
databricks bundle deploy -p dev
databricks bundle run sgs_lakehouse -p dev
databricks bundle run sgs_lakehouse -p dev
```

Na segunda execução, sem novos arquivos na landing, conferir a saída de cada tarefa Bronze: `0 linha(s) nova(s)`. A contagem de linhas totais na Bronze não deve ser comparada com a landing inteira, pois a Bronze agora é incremental e append-only.

## 3. Critérios técnicos

| Área | Critério de aceite |
|---|---|
| Auto Loader | Lê arquivos existentes na primeira execução e arquivos novos nas seguintes |
| Checkpoint | Estado persistido por série; não apagar entre execuções normais |
| Bronze | Append-only; sem overwrite integral e sem evolução automática do schema |
| Silver | MERGE por chave; repetição idêntica sem inserções/atualizações |
| Data quality | Regras, métricas e rejeitados continuam operacionais |
| Gold | Tabelas e contagens reconciliadas com Silver |
| Job | Dependências e auditoria `ALL_DONE` preservadas |
| Segurança | Nenhuma credencial no código, commits ou documentação |

## 4. Histórico anterior (não representa validação do Auto Loader)

A versão anterior foi executada em 09/12/2026 no Databricks Free Edition. O Job `sgs_lakehouse` concluiu 11/11 tarefas na execução `813703092291546`. A Silver registrou MERGE sem alterações em execuções repetidas e a auditoria registrou o resultado das tarefas.

Esses dados comprovam o comportamento da versão anterior, mas **não comprovam** a ingestão incremental desta revisão. Os números de Bronze e os tempos anteriores não devem ser usados como evidência de custo da nova implementação.

## 5. Evidências a anexar após a execução

1. Saída da primeira execução com arquivos processados pelo Auto Loader.
2. Saída da segunda execução mostrando zero linhas novas na Bronze.
3. Histórico Delta da Silver mostrando zero inserções e atualizações na repetição.
4. Consulta das tabelas Gold e da auditoria.
5. Saída de `databricks bundle validate -p dev` e estado final do Job.

