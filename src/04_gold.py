# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC Três tabelas, cada uma responde a uma pergunta, e cada uma é **conferida contra a Silver** (a soma tem que bater).
# MAGIC 1. `gold.dolar_mensal`: **como o dólar variou mês a mês?** No mês em andamento, `fechamento` é só a última
# MAGIC    cotação (data em `ultima_cotacao_em`, `mes_completo = false`); a variação só compara meses vizinhos.
# MAGIC 2. `gold.juro_real_anual`: **a Selic ganhou da inflação em cada ano?**
# MAGIC 3. `gold.selic_ipca_mensal`: **como a Selic e a inflação evoluíram mês a mês?**
# MAGIC
# MAGIC Só entram linhas com `dq_valor_plausivel = true`.
# MAGIC
# MAGIC **Metodologia do juro real (relação de Fisher), sempre no mesmo período:**
# MAGIC `juro_real_pct = ((1 + Selic_período / 100) / (1 + IPCA_período / 100) - 1) × 100`
# MAGIC - **Período:** os meses do ano que têm IPCA publicado (`periodo_inicio` a `periodo_fim`). Ano completo = 12 meses.
# MAGIC - **IPCA_período:** variações mensais compostas: `Π(1 + ipca_mês/100) - 1`.
# MAGIC - **Selic_período:** cada meta Selic (taxa ao ano) pesa pelos **dias em que ficou vigente** dentro desse período:
# MAGIC   `Π(1 + meta/100)^(dias_vigentes/dias_do_ano) - 1`. A vigência vai do dia em que a meta aparece até a véspera
# MAGIC   da próxima (a última vale até hoje). O resultado é o mesmo se a API mandar uma linha por dia ou só as datas
# MAGIC   de mudança. Exemplo: meta de 12% o ano todo e IPCA de 5% → juro real de 6,67%.
# MAGIC - **Limitação:** a série 432 é a **meta** definida pelo Copom, não a taxa efetivamente praticada (Selic over),
# MAGIC   que costuma ficar alguns centésimos abaixo; o resultado é uma aproximação do juro real realizado.
# MAGIC - `juro_real_aprox_pct` (média anual da meta × IPCA acumulado) fica só como referência: em ano parcial compara
# MAGIC   uma taxa de 12 meses com inflação de menos meses e **não** deve ser usado para concluir.

# COMMAND ----------

dbutils.widgets.text("catalogo", "lakehouse_sgs")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("tarefa", "gold")
catalogo = dbutils.widgets.get("catalogo")
S = f"`{catalogo}`.silver.sgs_valores"

from observabilidade import agora_utc, linha, registrar  # noqa: E402

t_inicio = agora_utc()


# COMMAND ----------

# MAGIC %md ### Tabela 1: como o dólar variou mês a mês?

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalogo}`.gold.dolar_mensal
COMMENT 'Pergunta: como o dólar (venda, R$) variou mês a mês? Uma linha por mês, a partir da Silver (série 1). fechamento = última cotação do mês, que só é fechamento de fato quando mes_completo = true; no mês em andamento é a última cotação em ultima_cotacao_em. A variação compara com o mês imediatamente anterior e fica nula se esse mês faltar.'
AS
WITH mensal AS (
  SELECT CAST(date_trunc('MONTH', data_ref) AS DATE) AS mes,
         count(*)                      AS n_cotacoes,
         avg(valor)                    AS media,
         min(valor)                    AS minimo,
         max(valor)                    AS maximo,
         max_by(valor, data_ref)       AS fechamento,
         max(data_ref)                 AS ultima_cotacao_em
  FROM {S}
  WHERE serie_codigo = 1 AND dq_valor_plausivel
  GROUP BY date_trunc('MONTH', data_ref)
), com_anterior AS (
  SELECT *, lag(mes) OVER (ORDER BY mes) AS mes_anterior, lag(fechamento) OVER (ORDER BY mes) AS fechamento_anterior
  FROM mensal
)
SELECT mes, n_cotacoes,
       CAST(media AS DECIMAL(18,4)) AS media, minimo, maximo, fechamento,
       -- Só compara com o mês anterior se ele for o mês imediatamente antes (sem buraco no meio).
       CASE WHEN mes_anterior = add_months(mes, -1)
            THEN CAST(round((fechamento / fechamento_anterior - 1) * 100, 2) AS DECIMAL(10,2))
       END AS variacao_pct_fechamento_mes,
       ultima_cotacao_em,
       last_day(mes) < current_date() AS mes_completo
FROM com_anterior
""")

# COMMAND ----------

# MAGIC %md ### Tabela 2: a Selic ganhou da inflação em cada ano?

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalogo}`.gold.juro_real_anual
COMMENT 'Pergunta: a Selic ganhou da inflação em cada ano? Uma linha por ano. juro_real_pct = Fisher entre a meta Selic capitalizada dia a dia e o IPCA acumulado, ambos nos meses com IPCA publicado (periodo_inicio a periodo_fim). juro_real_aprox_pct (média anual da meta) é só referência. Anos com menos de 12 meses de IPCA são parciais (ano_completo = false).'
AS
WITH ipca AS (
  SELECT year(data_ref) AS ano, count(*) AS meses_ipca,
         min(data_ref) AS ipca_de, max(data_ref) AS ipca_ate,
         (exp(sum(ln(1 + valor / 100))) - 1) * 100 AS ipca_acumulado_pct
  FROM {S} WHERE serie_codigo = 433 AND dq_valor_plausivel GROUP BY year(data_ref)
), meses_com_ipca AS (
  SELECT DISTINCT CAST(date_trunc('MONTH', data_ref) AS DATE) AS mes
  FROM {S} WHERE serie_codigo = 433 AND dq_valor_plausivel
), selic AS (
  SELECT year(data_ref) AS ano, count(*) AS dias_selic,
         avg(valor) AS selic_meta_media_pct, max_by(valor, data_ref) AS selic_meta_fim_pct
  FROM {S} WHERE serie_codigo = 432 AND dq_valor_plausivel GROUP BY year(data_ref)
), vigencias AS (
  -- Cada meta vale do dia em que aparece até a véspera da próxima; a última vale até hoje.
  SELECT valor, data_ref AS vigente_de,
         coalesce(date_sub(lead(data_ref) OVER (ORDER BY data_ref), 1), greatest(data_ref, current_date()))
           AS vigente_ate
  FROM {S} WHERE serie_codigo = 432 AND dq_valor_plausivel
), vigencia_por_mes AS (
  -- Pedaço de cada vigência que cai em cada mês com IPCA: dias em que aquela meta realmente valeu.
  SELECT m.mes, v.valor,
         datediff(least(v.vigente_ate, last_day(m.mes)), greatest(v.vigente_de, m.mes)) + 1 AS dias
  FROM meses_com_ipca m JOIN vigencias v ON v.vigente_de <= last_day(m.mes) AND v.vigente_ate >= m.mes
), selic_periodo AS (
  SELECT year(mes) AS ano, sum(dias) AS dias_selic_periodo,
         (exp(sum(dias * ln(1 + valor / 100) / dayofyear(make_date(year(mes), 12, 31)))) - 1) * 100
           AS selic_acumulada_periodo_pct
  FROM vigencia_por_mes GROUP BY year(mes)
)
SELECT coalesce(i.ano, s.ano) AS ano,
       coalesce(i.meses_ipca, 0) AS meses_ipca,
       coalesce(s.dias_selic, 0) AS dias_selic,
       coalesce(p.dias_selic_periodo, 0) AS dias_selic_periodo,
       CAST(i.ipca_de AS DATE) AS periodo_inicio,
       last_day(i.ipca_ate) AS periodo_fim,
       CAST(i.ipca_acumulado_pct AS DECIMAL(10,2)) AS ipca_acumulado_pct,
       CAST(p.selic_acumulada_periodo_pct AS DECIMAL(10,2)) AS selic_acumulada_periodo_pct,
       CAST(((1 + p.selic_acumulada_periodo_pct / 100) / (1 + i.ipca_acumulado_pct / 100) - 1) * 100 AS DECIMAL(10,2))
         AS juro_real_pct,
       CAST(s.selic_meta_media_pct AS DECIMAL(10,2)) AS selic_meta_media_pct,
       s.selic_meta_fim_pct,
       CAST(((1 + s.selic_meta_media_pct / 100) / (1 + i.ipca_acumulado_pct / 100) - 1) * 100 AS DECIMAL(10,2))
         AS juro_real_aprox_pct,
       coalesce(i.meses_ipca, 0) = 12 AS ano_completo
FROM ipca i FULL OUTER JOIN selic s ON i.ano = s.ano
LEFT JOIN selic_periodo p ON p.ano = coalesce(i.ano, s.ano)
""")

# COMMAND ----------

# MAGIC %md ### Tabela 3: como a Selic e a inflação evoluíram mês a mês?
# MAGIC Uma linha por mês do calendário (sem buraco): IPCA do mês, IPCA acumulado em 12 meses (só quando há os 12
# MAGIC meses) e a **meta Selic vigente** no último dia do mês. Mês sem linha de Selic recebe a última meta decidida
# MAGIC antes; no mês corrente vale a meta de hoje. A data usada fica em `selic_meta_referencia`.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalogo}`.gold.selic_ipca_mensal
COMMENT 'Pergunta: como a Selic e a inflação evoluíram mês a mês? Uma linha por mês do calendário: IPCA do mês, IPCA acumulado em 12 meses (nulo sem 12 meses de dado) e a meta Selic vigente no fim do mês (ou na data de hoje, no mês corrente; data em selic_meta_referencia), a partir da Silver (séries 432 e 433).'
AS
WITH ipca AS (
  SELECT CAST(date_trunc('MONTH', data_ref) AS DATE) AS mes, valor AS ipca_mensal_pct
  FROM {S} WHERE serie_codigo = 433 AND dq_valor_plausivel
), selic AS (
  SELECT CAST(date_trunc('MONTH', data_ref) AS DATE) AS mes, count(*) AS dias_selic
  FROM {S} WHERE serie_codigo = 432 AND dq_valor_plausivel
  GROUP BY date_trunc('MONTH', data_ref)
), vigencias AS (
  -- Cada meta vale do dia em que aparece até a véspera da próxima; a última vale até hoje.
  SELECT valor, data_ref AS vigente_de,
         coalesce(date_sub(lead(data_ref) OVER (ORDER BY data_ref), 1), greatest(data_ref, current_date()))
           AS vigente_ate
  FROM {S} WHERE serie_codigo = 432 AND dq_valor_plausivel
), meses AS (
  -- Calendário sem buraco: todo mês entre o primeiro e o último dado de qualquer das duas séries.
  SELECT explode(sequence(min(mes), max(mes), INTERVAL 1 MONTH)) AS mes
  FROM (SELECT mes FROM ipca UNION ALL SELECT mes FROM selic)
), juntos AS (
  SELECT m.mes, i.ipca_mensal_pct,
         v.valor AS selic_meta_fim_mes_pct,
         CASE WHEN v.valor IS NOT NULL THEN least(last_day(m.mes), current_date()) END AS selic_meta_referencia,
         CASE WHEN i.mes IS NULL THEN 0 ELSE 1 END AS meses_ipca, coalesce(s.dias_selic, 0) AS dias_selic
  FROM meses m
  LEFT JOIN ipca i ON i.mes = m.mes
  LEFT JOIN selic s ON s.mes = m.mes
  -- Meta vigente no fim do mês (no mês corrente, hoje): a última decisão do Copom até essa data.
  LEFT JOIN vigencias v
    ON least(last_day(m.mes), current_date()) BETWEEN v.vigente_de AND v.vigente_ate
)
SELECT mes, ipca_mensal_pct,
       CASE WHEN count(ipca_mensal_pct) OVER doze_meses = 12
            THEN CAST((exp(sum(ln(1 + ipca_mensal_pct / 100)) OVER doze_meses) - 1) * 100 AS DECIMAL(10,2))
       END AS ipca_12m_pct,
       selic_meta_fim_mes_pct, selic_meta_referencia, meses_ipca, dias_selic
FROM juntos
WINDOW doze_meses AS (ORDER BY mes RANGE BETWEEN INTERVAL 11 MONTHS PRECEDING AND CURRENT ROW)
""")

# COMMAND ----------

# Conferência da soma contra a Silver: nada se perde nem se repete na Gold.
def contar_silver(codigo: int) -> int:
    return spark.sql(f"SELECT count(*) FROM {S} WHERE serie_codigo = {codigo} AND dq_valor_plausivel").collect()[0][0]

def somar_gold(sql: str) -> int:
    return int(spark.sql(sql).collect()[0][0] or 0)

conferencias = {
    "dolar_mensal.n_cotacoes = silver (série 1)": (
        somar_gold(f"SELECT sum(n_cotacoes) FROM `{catalogo}`.gold.dolar_mensal"), contar_silver(1)),
    "juro_real_anual.meses_ipca = silver (série 433)": (
        somar_gold(f"SELECT sum(meses_ipca) FROM `{catalogo}`.gold.juro_real_anual"), contar_silver(433)),
    "juro_real_anual.dias_selic = silver (série 432)": (
        somar_gold(f"SELECT sum(dias_selic) FROM `{catalogo}`.gold.juro_real_anual"), contar_silver(432)),
    "selic_ipca_mensal.meses_ipca = silver (série 433)": (
        somar_gold(f"SELECT sum(meses_ipca) FROM `{catalogo}`.gold.selic_ipca_mensal"), contar_silver(433)),
    "selic_ipca_mensal.dias_selic = silver (série 432)": (
        somar_gold(f"SELECT sum(dias_selic) FROM `{catalogo}`.gold.selic_ipca_mensal"), contar_silver(432)),
}
# A vigência das metas tem que cobrir TODOS os dias dos meses com IPCA. Só não cobre se o histórico da Selic
# começar depois do primeiro mês com IPCA; aí a Selic acumulada sairia menor que a real e o juro real ficaria errado.
dias_do_periodo = spark.sql(f"""
    SELECT sum(day(last_day(mes))) FROM (
      SELECT DISTINCT date_trunc('MONTH', data_ref) AS mes FROM {S} WHERE serie_codigo = 433 AND dq_valor_plausivel)
""").collect()[0][0] or 0
conferencias["juro_real_anual.dias_selic_periodo = dias corridos dos meses com IPCA"] = (
    somar_gold(f"SELECT sum(dias_selic_periodo) FROM `{catalogo}`.gold.juro_real_anual"), int(dias_do_periodo))
# Depois da primeira meta Selic, todo mês tem que ter a meta vigente preenchida.
conferencias["selic_ipca_mensal: meses sem meta vigente depois da 1ª meta = 0"] = (
    somar_gold(f"""SELECT count(*) FROM `{catalogo}`.gold.selic_ipca_mensal
                   WHERE selic_meta_fim_mes_pct IS NULL
                     AND mes >= (SELECT date_trunc('MONTH', min(data_ref)) FROM {S}
                                 WHERE serie_codigo = 432 AND dq_valor_plausivel)"""), 0)

erros = []
for nome, (gold, silver) in conferencias.items():
    print(f"{'OK  ' if gold == silver else 'ERRO'} {nome}: gold {gold} · silver {silver}")
    if gold != silver:
        erros.append(nome)
if erros:
    raise ValueError(f"A Gold não bate com a Silver: {erros}")

lidas = spark.sql(f"SELECT count(*) FROM {S} WHERE dq_valor_plausivel").collect()[0][0]
gravadas = sum(spark.table(f"`{catalogo}`.gold.{t}").count() for t in ("dolar_mensal", "juro_real_anual", "selic_ipca_mensal"))
registrar(spark, catalogo, [linha(dbutils.widgets.get("job_run_id"), dbutils.widgets.get("tarefa"), t_inicio,
                                  agora_utc(), "SUCESSO", lidos=int(lidas), gravados=int(gravadas))])

# COMMAND ----------

display(spark.table(f"`{catalogo}`.gold.dolar_mensal").orderBy("mes", ascending=False).limit(12))
display(spark.table(f"`{catalogo}`.gold.juro_real_anual").orderBy("ano", ascending=False))
display(spark.table(f"`{catalogo}`.gold.selic_ipca_mensal").orderBy("mes", ascending=False).limit(12))
