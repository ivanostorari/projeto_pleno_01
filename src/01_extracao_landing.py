# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração para a landing
# MAGIC Baixa **uma série** da API SGS e grava o JSON no volume `landing`, em uma pasta que sai do código da série.
# MAGIC Depois **confere** o arquivo do volume contra o que a API devolveu: se não bater, a tarefa falha.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("serie_codigo", "433")
dbutils.widgets.text("serie_nome", "ipca_mensal")
dbutils.widgets.text("anos_historico", "5")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "extracao")

# COMMAND ----------

import os
from datetime import UTC, datetime

from observabilidade import agora_utc, linha, registrar
from sgs_utils import ErroSGS, baixar, caminho_landing, janela_de_datas, para_jsonl, validar

catalogo = dbutils.widgets.get("catalogo")
codigo = int(dbutils.widgets.get("serie_codigo"))
nome = dbutils.widgets.get("serie_nome")
anos = int(dbutils.widgets.get("anos_historico"))
job_run_id, tarefa = dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa")
t_inicio = agora_utc()

inicio, fim = janela_de_datas(anos)
print(f"Série {codigo} ({nome}) de {inicio} até {fim}")

# COMMAND ----------

# API fora do ar ou resposta fora do formato: a falha fica registrada, com mensagem clara, e a tarefa para.
try:
    registros = baixar(codigo, inicio, fim)
    n_api = validar(registros, codigo)
except ErroSGS as erro:
    registrar(spark, catalogo, [linha(job_run_id, tarefa, t_inicio, agora_utc(), "FALHA", serie_codigo=codigo,
                                      lidos=0, gravados=0, erro=f"API SGS indisponível ou inválida: {erro}")])
    raise

pasta, arquivo = caminho_landing(catalogo, codigo, datetime.now(UTC))
os.makedirs(pasta, exist_ok=True)
caminho = f"{pasta}/{arquivo}"
with open(caminho, "w", encoding="utf-8") as f:
    f.write(para_jsonl(registros))

# COMMAND ----------

# Conferência contra a API: o que está no volume tem que ser o que a API devolveu.
n_volume = spark.read.text(caminho).filter("trim(value) <> ''").count()
if n_volume != n_api:
    raise ValueError(f"Série {codigo}: a API devolveu {n_api} registros, mas o arquivo tem {n_volume}")
print(f"OK · {caminho}\n     API: {n_api} registros = volume: {n_volume} linhas")
registrar(spark, catalogo, [linha(job_run_id, tarefa, t_inicio, agora_utc(), "SUCESSO", serie_codigo=codigo,
                                  lidos=n_api, gravados=n_volume)])
