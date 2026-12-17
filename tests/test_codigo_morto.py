"""
CÓDIGO MORTO COMPROVADO — o que a MR-C removeu e o que ela não pode quebrar.

Achados do inventário (mapa arquitetural, frente C), revalidados na main
bf85e1a: definição única, nenhuma referência por AST (nome, atributo,
import, texto) nem por texto em qualquer arquivo rastreado, fora da
própria definição e da reexportação que só existia para ela.

  F01  logger._ts_str                          (sem uso desde 01/10)
  F02  database_manutencao._db_count_links     (+ reexportação em database)
  F03  database_comentarios.db_comentario_de_post  (sem uso desde que nasceu)

Ficaram FORA, por decisão do dono: F04–F07 (contrato da fachada
pipeline.assunto; F05/F07 carregam o vocabulário de calendário comercial
documentado como regra) e F08–F10 (publicação, saída e afiliação do ML).

  M01  os símbolos removidos não existem mais (nem pela fachada database)
  M02  todo consumidor dos módulos tocados — `from X import Y`,
       `import X [as y]` + `y.atributo` — resolve no módulo real, em todo
       o repositório (inclusive caminhos que os testes não exercitam)

LIMPEZA DE 16/12/2026 (decisão do dono, depois da separação dos canais):
  · o ESPELHO do canal de cupons — a cópia do post de cupom, o modo anterior
    (CANAIS_SEPARADOS=0) e a manutenção das cópias dos posts de antes da
    separação: pipeline.espelho_cupons fica só com a classificação da
    natureza e a configuração do canal; database_espelho e as tabelas
    espelho_post/espelho_apagando saem do código;
  · o que só o espelho usava: canais.cupons_ligado, o logger mudo e o
    `destino=` explícito da edição em pipeline.saida;
  · F04–F10 (o dono liberou em 16/12): a fachada pipeline.assunto perde
    eh_lista_cupons, eh_post_evento, extrair_pct_cashback e
    buscar_calendario_comercial; saem publicacao_estado._foi_processado,
    saida.editar_por_id e mercadolivre.cliente.estado_disjuntor.
  M01/M02 cobrem os módulos dessa limpeza também, e:
  M03  as tabelas do espelho não nascem num banco novo, e nenhum arquivo
       rastreado fala delas em SQL; o módulo database_espelho não existe
  M04  ninguém mais lê CANAIS_SEPARADOS (o modo anterior não volta calado)
"""
import ast
import importlib
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, preparar, rodar  # noqa: E402

preparar()

TOCADOS = ("logger", "database", "database_manutencao", "database_comentarios",
           # limpeza de 16/12/2026
           "pipeline.espelho_cupons", "pipeline.canais", "pipeline.saida",
           "pipeline.publicacao_estado", "pipeline.assunto", "pipeline.assunto_especie",
           "plataformas.mercadolivre.cliente", "database_posts")
_ESPELHO_DB = ("db_espelho_apagando", "db_espelho_apagando_geracoes",
               "db_espelho_apagando_pendentes", "db_espelho_apagou", "db_espelho_ausentar",
               "db_espelho_del", "db_espelho_geracao", "db_espelho_get", "db_espelho_mover",
               "db_espelho_nao_apagou", "db_espelho_set", "db_espelho_sumiu")
_ESPELHO = ("publicar_junto", "publicar_depois", "vincular", "abortar", "edicao_junto",
            "conferir", "conteudo", "substituido", "removido", "responder", "copia_apagada",
            "reconciliar_intencoes", "tem_copia", "vai_para_cupons", "encerrar", "_io",
            "_cadeia", "_tarefas", "_EM_CURSO", "_aberto", "CopiaNoAr")
_F04_F07 = ("eh_lista_cupons", "eh_post_evento", "extrair_pct_cashback",
            "buscar_calendario_comercial")
REMOVIDOS = ((("logger", "_ts_str"), ("database_manutencao", "_db_count_links"),
              ("database", "_db_count_links"), ("database_comentarios", "db_comentario_de_post"))
             + tuple(("database", n) for n in _ESPELHO_DB)
             + tuple(("pipeline.espelho_cupons", n) for n in _ESPELHO)
             + (("pipeline.canais", "cupons_ligado"), ("pipeline.saida", "editar_por_id"),
                ("pipeline.saida", "_SEM_LOG"), ("pipeline.saida", "_Mudo"),
                ("pipeline.publicacao_estado", "_foi_processado"),
                ("plataformas.mercadolivre.cliente", "estado_disjuntor"))
             + tuple(("pipeline.assunto", n) for n in _F04_F07)
             + tuple(("pipeline.assunto_especie", n) for n in _F04_F07
                     + ("_eh_post_evento", "_extrair_pct_cashback", "_RE_CALENDARIO_COMERCIAL",
                        "_RE_PCT")))
MODULOS = {m: importlib.import_module(m) for m in TOCADOS}


def test_M01_removidos_ausentes(r):
    presentes = [f"{m}.{n}" for m, n in REMOVIDOS if hasattr(MODULOS[m], n)]
    r.check(not presentes, "M01.removidos_ausentes", str(presentes))


def _arquivos_py():
    for raiz, dirs, arqs in os.walk(RAIZ):
        dirs[:] = [d for d in dirs if d not in (".git", "__pycache__", ".cache", "venv", ".venv")]
        for a in arqs:
            if a.endswith(".py"):
                yield os.path.join(raiz, a)


def _referencias():
    """[(arquivo, linha, módulo, nome)] de todo uso dos módulos TOCADOS."""
    out = []
    for p in _arquivos_py():
        try:
            arv = ast.parse(open(p, encoding="utf-8").read())
        except SyntaxError:
            continue
        rel = os.path.relpath(p, RAIZ)
        apelidos = {}
        for n in ast.walk(arv):
            if isinstance(n, ast.ImportFrom) and n.module in TOCADOS and not n.level:
                for a in n.names:
                    if a.name != "*":
                        out.append((rel, n.lineno, n.module, a.name))
            elif isinstance(n, ast.ImportFrom) and n.module and not n.level:
                for a in n.names:                  # `from pipeline import saida [as s]`
                    if f"{n.module}.{a.name}" in TOCADOS:
                        apelidos[a.asname or a.name] = f"{n.module}.{a.name}"
            elif isinstance(n, ast.Import):
                for a in n.names:
                    if a.name in TOCADOS:
                        apelidos[a.asname or a.name] = a.name
        if apelidos:
            for n in ast.walk(arv):
                if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id in apelidos:
                    out.append((rel, n.lineno, apelidos[n.value.id], n.attr))
    return out


def test_M02_consumidores_resolvem(r):
    refs = _referencias()
    quebrados = sorted({f"{a}:{l} {m}.{n}" for a, l, m, n in refs if not hasattr(MODULOS[m], n)})
    r.check(not quebrados, "M02.consumidores_resolvem", str(quebrados[:10]))
    por_modulo = {m: sum(1 for x in refs if x[2] == m) for m in TOCADOS}
    r.check(all(v > 0 for v in por_modulo.values()) and len(refs) > 100, "M02.varredura_nao_vazia",
            str(por_modulo))


def _producao_py():
    """Os .py de produção (fora de tests/ e testes_ml/), pela árvore — sem
    depender do git (as mutações rodam numa cópia sem .git)."""
    for p in _arquivos_py():
        rel = os.path.relpath(p, RAIZ)
        if not rel.startswith(("tests" + os.sep, "testes_ml" + os.sep)):
            yield rel


def test_M03_tabelas_do_espelho_fora_do_codigo(r):
    import importlib.util
    import database_conexao
    if database_conexao._db_conn is None:
        database_conexao._init_db()
    with database_conexao._db() as db:
        tabelas = {t for (t,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    r.check(not {"espelho_post", "espelho_apagando"} & tabelas and "post_estado" in tabelas,
            "M03.banco_novo_sem_as_tabelas", str(sorted(tabelas)))
    citam = []
    for rel in _producao_py():
        txt = open(os.path.join(RAIZ, rel), encoding="utf-8").read()
        if "espelho_post" in txt or "espelho_apagando" in txt:
            citam.append(rel)
    r.check(citam == [], "M03.nenhum_sql_do_espelho_na_producao", str(citam))
    r.check(sum(1 for _ in _producao_py()) > 100, "M03.varredura_nao_vazia")
    r.check(importlib.util.find_spec("database_espelho") is None, "M03.modulo_sumiu")


def test_M04_ninguem_le_canais_separados(r):
    leem = []
    for rel in _producao_py():
        arv = ast.parse(open(os.path.join(RAIZ, rel), encoding="utf-8").read())
        for n in ast.walk(arv):
            if isinstance(n, ast.Constant) and n.value == "CANAIS_SEPARADOS":
                leem.append(f"{rel}:{n.lineno}")
    r.check(leem == [], "M04.sem_leitura_da_variavel", str(leem))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CÓDIGO MORTO COMPROVADO · F01–F10 e o espelho removidos, "
                              "consumidores intactos"))
