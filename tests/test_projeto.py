"""Confere o que o professor exige e que só dá para checar lendo os arquivos do projeto."""
import re
from pathlib import Path

import yaml

RAIZ = Path(__file__).resolve().parent.parent
JOB = yaml.safe_load((RAIZ / "resources" / "sgs_job.yml").read_text(encoding="utf-8"))["resources"]["jobs"][
    "sgs_lakehouse"
]
TAREFAS = {t["task_key"]: t for t in JOB["tasks"]}


def test_bundle_valido_e_sem_host_nem_segredo():
    bundle = yaml.safe_load((RAIZ / "databricks.yml").read_text(encoding="utf-8"))
    assert bundle["bundle"]["name"] == "lakehouse_sgs"
    assert "host" not in bundle["targets"]["dev"].get("workspace", {})


def test_todo_notebook_do_job_existe():
    for tarefa in TAREFAS.values():
        assert (RAIZ / "resources" / tarefa["notebook_task"]["notebook_path"]).resolve().exists()


def test_dependencias_apontam_para_tarefas_existentes_e_sem_ciclo():
    visitadas = {}

    def ok(chave, pilha=()):
        assert chave not in pilha, f"ciclo em {chave}"
        if chave in visitadas:
            return
        for dep in TAREFAS[chave].get("depends_on", []):
            assert dep["task_key"] in TAREFAS
            ok(dep["task_key"], pilha + (chave,))
        visitadas[chave] = True

    for chave in TAREFAS:
        ok(chave)


def test_parametros_do_job_batem_com_widgets_dos_notebooks():
    for chave, tarefa in TAREFAS.items():
        caminho = (RAIZ / "resources" / tarefa["notebook_task"]["notebook_path"]).resolve()
        widgets = set(re.findall(r'dbutils\.widgets\.text\("(\w+)"', caminho.read_text(encoding="utf-8")))
        enviados = set(tarefa["notebook_task"].get("base_parameters", {}))
        assert enviados == widgets, f"{chave}: enviados {sorted(enviados)} x widgets {sorted(widgets)}"


def test_uma_extracao_e_uma_bronze_por_serie_com_mesmo_codigo():
    for nome in ("dolar_venda", "selic_meta", "ipca_mensal"):
        ext = TAREFAS[f"extracao_{nome}"]["notebook_task"]["base_parameters"]
        bro = TAREFAS[f"bronze_{nome}"]["notebook_task"]["base_parameters"]
        assert ext["serie_codigo"] == bro["serie_codigo"] and ext["serie_nome"] == bro["serie_nome"] == nome


def test_silver_depende_das_tres_bronzes_e_gold_da_silver():
    deps = {d["task_key"] for d in TAREFAS["silver"]["depends_on"]}
    assert deps == {"bronze_dolar_venda", "bronze_selic_meta", "bronze_ipca_mensal"}
    assert [d["task_key"] for d in TAREFAS["gold"]["depends_on"]] == ["silver"]
    assert [d["task_key"] for d in TAREFAS["relatorio_html"]["depends_on"]] == ["gold"]


def test_series_do_job_e_da_silver_sao_as_mesmas():
    """O texto padrão de `series` tem que listar exatamente as séries que o Job extrai."""
    bundle = yaml.safe_load((RAIZ / "databricks.yml").read_text(encoding="utf-8"))
    padrao = {p.split(":")[0] for p in bundle["variables"]["series"]["default"].split(",")}
    no_job = {
        t["notebook_task"]["base_parameters"]["serie_codigo"] for k, t in TAREFAS.items() if k.startswith("extracao_")
    }
    assert padrao == no_job


def test_silver_tem_contrato_comentarios_regras_de_dq_rejeitados_e_metricas():
    silver = (RAIZ / "src" / "03_silver.py").read_text(encoding="utf-8")
    regras = (RAIZ / "src" / "silver_regras.py").read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS {SILVER}" in silver and "COMMENT" in silver
    assert "MERGE INTO" in regras and "MERGE_SILVER.format(tabela=SILVER" in silver   # o SQL testado é o executado
    for regra in ("R1 chave sem nulo", "R4 valor no intervalo plausível", "R5 chave sem repetição"):
        assert regra in regras
    for tabela in ("silver.sgs_rejeitados", "silver.dq_metricas", "silver.dq_resultados",
                   "silver.sgs_revisoes_rejeitadas"):
        assert tabela in silver
    assert "datetime.now()" not in silver          # um relógio só (current_timestamp do Spark) por execução


def test_gold_tem_tres_tabelas_com_create_e_comment_em_sql():
    gold = (RAIZ / "src" / "04_gold.py").read_text(encoding="utf-8")
    assert gold.count("CREATE OR REPLACE TABLE") == 3
    assert "gold.dolar_mensal" in gold and "gold.juro_real_anual" in gold and "gold.selic_ipca_mensal" in gold
    assert gold.count("COMMENT '") == 3


SEGREDO = re.compile(r"(api[_-]?key|token|secret|senha|password)\s*[:=]\s*['\"]?[A-Za-z0-9_\-]{12,}", re.I)


PASTAS_FORA_DO_PROJETO = {".git", ".venv", "venv", "env", "__pycache__", ".pytest_cache", ".ruff_cache"}


def test_nenhum_arquivo_do_projeto_tem_cara_de_segredo():
    for arquivo in RAIZ.rglob("*"):
        texto = arquivo.suffix in {".py", ".yml", ".md", ".toml", ".txt"}
        fora = PASTAS_FORA_DO_PROJETO.intersection(arquivo.relative_to(RAIZ).parts)
        if arquivo.is_file() and texto and not fora:
            assert not SEGREDO.search(arquivo.read_text(encoding="utf-8")), arquivo


def test_modelo_de_validacao_existe_e_readme_aponta_para_ele():
    validacao = (RAIZ / "docs" / "VALIDACAO.md").read_text(encoding="utf-8")
    readme = (RAIZ / "README.md").read_text(encoding="utf-8")
    for secao in ("## 1.", "## 2.", "## 3.", "## 4.", "## 5."):
        assert secao in validacao
    assert "docs/VALIDACAO.md" in readme and "## Mapa de evidências" in readme and "## Limitações conhecidas" in readme
    assert (RAIZ / "LICENSE").exists() and (RAIZ / ".gitattributes").exists()


def test_silver_desempata_extracoes_pela_hora_do_arquivo_e_mostra_describe_history():
    silver = (RAIZ / "src" / "03_silver.py").read_text(encoding="utf-8")
    bronze = (RAIZ / "src" / "02_bronze.py").read_text(encoding="utf-8")
    assert 'orderBy(F.col("_extracao_ts").desc())' in silver and "_ingestao_ts" not in silver
    assert "EXPR_EXTRACAO_TS" in bronze
    assert "DESCRIBE HISTORY" in silver


def test_toda_tarefa_registra_a_execucao_e_a_auditoria_roda_sempre_no_fim():
    for chave, tarefa in TAREFAS.items():
        params = tarefa["notebook_task"]["base_parameters"]
        assert params["job_run_id"] == "{{job.run_id}}" and params["tarefa"] == "{{task.name}}", chave
        if chave != "auditoria":
            notebook = (RAIZ / "resources" / tarefa["notebook_task"]["notebook_path"]).resolve()
            assert "registrar(spark, catalogo" in notebook.read_text(encoding="utf-8"), chave
    auditoria = TAREFAS["auditoria"]
    assert auditoria["run_if"] == "ALL_DONE"
    assert {d["task_key"] for d in auditoria["depends_on"]} == set(TAREFAS) - {"auditoria"}
    notebook = (RAIZ / "src" / "06_auditoria.py").read_text(encoding="utf-8")
    assert '"attempt_number"' in notebook and "tarefas_com_problema(tarefas_api" in notebook
    # O serverless repete a auditoria quando ela falha: a repetição não pode gravar a própria linha de novo.
    assert "if tarefa not in ja_registradas:" in notebook


def test_extracao_registra_falha_da_api_antes_de_parar():
    extracao = (RAIZ / "src" / "01_extracao_landing.py").read_text(encoding="utf-8")
    assert "except ErroSGS" in extracao and '"FALHA"' in extracao and "raise\n" in extracao


EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+\.[A-Za-z.]{2,}")
HOST_WORKSPACE = re.compile(r"(dbc-[0-9a-f]{8}-[0-9a-f]{4}|adb-\d{6,})\.", re.I)
EMAILS_FICTICIOS = {"fulano@empresa.com"}          # usados de propósito no teste da limpeza de mensagens


def test_nenhum_arquivo_publica_email_ou_endereco_do_workspace():
    for arquivo in RAIZ.rglob("*"):
        texto = arquivo.suffix in {".py", ".yml", ".md", ".toml", ".txt", ".html", ".json"}
        fora = PASTAS_FORA_DO_PROJETO.intersection(arquivo.relative_to(RAIZ).parts) or ".databricks" in arquivo.parts
        if arquivo.is_file() and texto and not fora:
            conteudo = arquivo.read_text(encoding="utf-8")
            assert set(EMAIL.findall(conteudo)) <= EMAILS_FICTICIOS, arquivo
            assert not HOST_WORKSPACE.search(conteudo), arquivo
