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
  M02  todo consumidor dos quatro módulos tocados — `from X import Y`,
       `import X [as y]` + `y.atributo` — resolve no módulo real, em todo
       o repositório (inclusive caminhos que os testes não exercitam)
"""
import ast
import importlib
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, preparar, rodar  # noqa: E402

preparar()

TOCADOS = ("logger", "database", "database_manutencao", "database_comentarios")
REMOVIDOS = (("logger", "_ts_str"), ("database_manutencao", "_db_count_links"),
             ("database", "_db_count_links"), ("database_comentarios", "db_comentario_de_post"))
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


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CÓDIGO MORTO COMPROVADO · F01–F03 removidos, consumidores intactos"))
