"""
FRONTEIRA DO SCORE — o cálculo de conteúdo e a escala de comparação.

pipeline/score.py QUANTIFICA o conteúdo de um post (calcular_score). A
escala em que dois scores se comparam (V_LEGADO, V_CONTEUDO,
score_na_escala) e o predicado de mídia por grupo de origem (midia_ruim)
moram em pipeline/score_escala.py (frente S3). As duas partes não têm
nenhum nome em comum, e nenhum módulo da produção usa as duas.

O problema que esta frente resolve (reprodução na main e7e1fc9): a
decisão (pura, CLAUDE.md §3), a política de imagem e os aplicadores da
publicação importavam o módulo do CÁLCULO só para ter a escala e o
predicado de mídia. Por ele, dependiam de todo o cálculo de conteúdo e da
classificação que ele consulta (natureza, assunto, assunto_especie,
assunto_oferta, utils.cupom, o contrato da normalização). E o módulo cuja
docstring diz "NÃO participam do score: origem/grupo, qualidade da mídia"
era justamente o que lia o grupo de origem.

  E01  na produção, só pipeline/enriquecimento.py importa pipeline.score,
       em qualquer forma (from/import, `from pipeline import`, relativo,
       importlib, dentro de função)
  E02  decisao, midia_politica e publicacao_aplicadores importam da escala
       os nomes que usam, e os objetos são os MESMOS de pipeline.score
  E03  o contrato público do score continua: calcular_score, midia_ruim,
       V_LEGADO, V_CONTEUDO e score_na_escala por pipeline.score, e as
       versões gravadas em post_estado.score_versao não mudam (1 e 2)
  E04  score.py não define a escala nem lê o grupo de origem, e o
       cálculo não volta a pesar mídia (FASE 4)
  E05  a escala não depende do cálculo: na produção, ela só importa
       config e pipeline.identidade
  E06  importados sozinhos, decisao, midia_politica, publicacao_aplicadores
       e a escala não carregam o score; decisao, midia_politica e a escala
       também não carregam o que só o cálculo usa
  E07  no processo da produção (import main), score, decisao,
       midia_politica e publicacao_aplicadores veem a MESMA escala

Na main e7e1fc9 falham E01, E02, E04.score_nao_define_a_escala,
E04.score_nao_le_o_grupo_de_origem, E05 e E06 (a necessidade). E03,
E04.calculo_sem_peso_de_midia e E07 valem nas duas: são a preservação (o
comportamento não muda).
"""
import ast
import importlib
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

from pipeline import decisao, midia_politica, publicacao_aplicadores, score  # noqa: E402

CALCULO = "pipeline.score"
ESCALA = "pipeline.score_escala"
CLIENTE_UNICO = {"pipeline/enriquecimento.py"}
NOMES_DA_ESCALA = ("midia_ruim", "V_LEGADO", "V_CONTEUDO", "score_na_escala")
DEFINIDOS_NA_ESCALA = NOMES_DA_ESCALA + ("_peso_midia",)
# Quem usa a escala, e o quê (o mesmo que importava do score em e7e1fc9).
CONSUMIDORES = {
    "decisao": ("pipeline/decisao.py", {"V_LEGADO", "score_na_escala"}),
    "midia_politica": ("pipeline/midia_politica.py", {"midia_ruim"}),
    "publicacao_aplicadores": ("pipeline/publicacao_aplicadores.py", {"V_CONTEUDO"}),
}
# Versões gravadas em post_estado.score_versao: valor persistido no banco.
VERSOES_GRAVADAS = {"V_LEGADO": 1, "V_CONTEUDO": 2}
# O grupo de origem e o peso da mídia por ele: a política, não o cálculo.
POLITICA_DE_ORIGEM = ("_GRUPOS_IMG_RUIM", "_SCORE_MIDIA_RUIM", "_SCORE_MIDIA_NORMAL",
                      "username_de")
# O que a escala pode importar do projeto.
ESCALA_IMPORTA = {"config", "pipeline.identidade"}
# O que só o cálculo usa (e o que ele consulta) — fora da escala.
SO_DO_CALCULO = ("pipeline.score", "pipeline.natureza", "pipeline.mensagem_normalizada",
                 "pipeline.assunto", "pipeline.assunto_especie", "pipeline.assunto_oferta",
                 "utils.cupom")
SEM_O_CALCULO = ("pipeline.decisao", "pipeline.midia_politica", ESCALA)
SEM_O_SCORE = ("pipeline.decisao", "pipeline.midia_politica",
               "pipeline.publicacao_aplicadores", ESCALA)

_FORA = ("tests", "testes_ml", ".git", ".cache", "venv", ".venv")


def _curto(modulo: str) -> str:
    return modulo.rpartition(".")[2]


def _escala():
    """O módulo da escala, ou None se ele não existe (a main antes da S3).
    A ausência é falha das checagens que dependem dele, não exceção."""
    try:
        return importlib.import_module(ESCALA)
    except ImportError:
        return None


def _arquivos_da_producao() -> list:
    rels = []
    for raiz, dirs, arqs in os.walk(RAIZ):
        rel_dir = os.path.relpath(raiz, RAIZ)
        if rel_dir.split(os.sep)[0] in _FORA:
            dirs[:] = []
            continue
        for a in arqs:
            if a.endswith(".py"):
                rels.append(os.path.normpath(os.path.join(rel_dir, a)).replace(os.sep, "/"))
    return sorted(rels)


def _modulos_importados(rel: str) -> list:
    """(linha, módulo) de cada import de `rel`, em qualquer forma e em
    qualquer lugar do arquivo. `from pacote import nome` conta também como
    import de `pacote.nome` (pode ser um submódulo)."""
    pacote = ".".join(rel.split("/")[:-1])
    out = []
    for n in ast.walk(ast.parse(ler_fonte(rel))):
        if isinstance(n, ast.Import):
            out += [(n.lineno, a.name) for a in n.names]
        elif isinstance(n, ast.ImportFrom):
            if n.level:
                base = pacote.split(".") if pacote else []
                base = base[:len(base) - (n.level - 1)] if n.level > 1 else base
                modulo = ".".join(base + ([n.module] if n.module else []))
            else:
                modulo = n.module or ""
            if modulo:
                out.append((n.lineno, modulo))
            out += [(n.lineno, f"{modulo}.{a.name}" if modulo else a.name) for a in n.names]
        elif isinstance(n, ast.Call):
            alvo = n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")
            if alvo in ("import_module", "__import__"):
                out += [(n.lineno, a.value) for a in n.args
                        if isinstance(a, ast.Constant) and isinstance(a.value, str)]
    return out


def _importa(rel: str, alvo: str) -> list:
    return sorted({ln for ln, m in _modulos_importados(rel)
                   if m == alvo or m.startswith(alvo + ".")})


def _do_projeto(modulo: str) -> bool:
    """`modulo` é um arquivo .py do projeto (o nome do pacote sozinho, como
    `pipeline` em `from pipeline import x`, não conta: conta o `pipeline.x`)."""
    return os.path.isfile(os.path.join(RAIZ, *modulo.split(".")) + ".py")


def _importa_sozinho(modulo: str) -> tuple:
    """Importa SÓ `modulo` num processo novo, no ambiente da suíte (os
    stubs do harness para o que não estiver instalado). Devolve
    (rc, módulos novos | None, stderr)."""
    cod = (
        "import importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "antes = set(sys.modules)\n"
        "importlib.import_module(sys.argv[2])\n"
        "print(json.dumps(sorted(set(sys.modules) - antes)))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_score_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo],
                           capture_output=True, text=True, timeout=120, env=env, cwd=tmp)
    novos = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    return p.returncode, novos, p.stderr[-400:]


def _carregados(novos, proibidos) -> list:
    return sorted({x for x in proibidos for m in (novos or [])
                   if m == x or m.startswith(x + ".")})


def test_E01_so_o_enriquecimento_importa_o_score(r):
    importadores = {rel for rel in _arquivos_da_producao()
                    if rel != "pipeline/score.py" and _importa(rel, CALCULO)}
    r.check(importadores == CLIENTE_UNICO, "E01.so_o_enriquecimento_importa_o_score",
            f"importam {CALCULO}: {sorted(importadores)}")


def test_E02_consumidores_usam_a_escala(r):
    for nome, (rel, nomes) in CONSUMIDORES.items():
        da_escala = set()
        for n in ast.walk(ast.parse(ler_fonte(rel))):
            if isinstance(n, ast.ImportFrom) and n.module == ESCALA and not n.level:
                da_escala |= {a.name for a in n.names}
        r.check(da_escala == nomes and not _importa(rel, CALCULO),
                f"E02.{nome}_usa_a_escala",
                f"da escala: {sorted(da_escala)} (esperado {sorted(nomes)}); "
                f"pelo score, linhas {_importa(rel, CALCULO)}")
    esc = _escala()
    # getattr: um nome ausente é falha DESTA checagem, não exceção.
    vistos = {}
    for nome in NOMES_DA_ESCALA:
        original = getattr(esc, nome, None) if esc else None
        lados = {"score": getattr(score, nome, None)}
        for mod_nome, (_rel, nomes) in CONSUMIDORES.items():
            if nome in nomes:
                lados[mod_nome] = getattr(sys.modules[f"pipeline.{mod_nome}"], nome, None)
        vistos[nome] = original is not None and all(v is original for v in lados.values())
    r.check(esc is not None and all(vistos.values()), "E02.mesmo_objeto_da_escala",
            f"escala={'presente' if esc else 'ausente'} {vistos}")


def test_E03_contrato_publico_do_score(r):
    faltam = [n for n in ("calcular_score",) + NOMES_DA_ESCALA if not hasattr(score, n)]
    r.check(not faltam and callable(getattr(score, "calcular_score", None))
            and callable(getattr(score, "midia_ruim", None))
            and callable(getattr(score, "score_na_escala", None)),
            "E03.contrato_publico_do_score", f"faltam em pipeline.score: {faltam}")
    valores = {n: getattr(score, n, None) for n in VERSOES_GRAVADAS}
    r.check(valores == VERSOES_GRAVADAS, "E03.versoes_gravadas_no_banco",
            f"post_estado.score_versao: {valores} (esperado {VERSOES_GRAVADAS})")


def test_E04_score_so_calcula_o_conteudo(r):
    arv = ast.parse(ler_fonte("pipeline/score.py"))
    definidos = []
    for n in arv.body:
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            definidos.append(n.name)
        elif isinstance(n, (ast.Assign, ast.AnnAssign)):
            alvos = n.targets if isinstance(n, ast.Assign) else [n.target]
            definidos += [x.id for t in alvos for x in ast.walk(t) if isinstance(x, ast.Name)]
    escala_aqui = sorted(set(definidos) & set(DEFINIDOS_NA_ESCALA))
    r.check(not escala_aqui, "E04.score_nao_define_a_escala",
            f"pipeline/score.py define: {escala_aqui}")
    origem = sorted({x.attr if isinstance(x, ast.Attribute) else
                     x.id if isinstance(x, ast.Name) else x.name
                     for x in ast.walk(arv)
                     if (isinstance(x, ast.Attribute) and x.attr in POLITICA_DE_ORIGEM)
                     or (isinstance(x, ast.Name) and x.id in POLITICA_DE_ORIGEM)
                     or (isinstance(x, ast.alias) and x.name in POLITICA_DE_ORIGEM)})
    r.check(not origem, "E04.score_nao_le_o_grupo_de_origem",
            f"pipeline/score.py lê: {origem}")
    # FASE 4: o peso de mídia saiu do score. Nenhuma função do cálculo usa
    # a escala nem o predicado de mídia (eles seguem reexportados, então o
    # nome está ao alcance: é isto que trava a volta).
    usos = sorted({f"{f.name}→{x.id}" for f in arv.body
                   if isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef))
                   and f.name not in DEFINIDOS_NA_ESCALA
                   for x in ast.walk(f) if isinstance(x, ast.Name) and x.id in DEFINIDOS_NA_ESCALA})
    r.check(not usos, "E04.calculo_sem_peso_de_midia", f"usos: {usos}")


def test_E05_escala_nao_depende_do_calculo(r):
    rel = "pipeline/score_escala.py"
    if not os.path.isfile(os.path.join(RAIZ, rel)):
        r.check(False, "E05.escala_so_importa_config_e_identidade", f"{rel} não existe")
        return
    do_projeto = sorted({m for _ln, m in _modulos_importados(rel) if _do_projeto(m)})
    r.check(set(do_projeto) <= ESCALA_IMPORTA,
            "E05.escala_so_importa_config_e_identidade",
            f"importa do projeto: {do_projeto} (permitido {sorted(ESCALA_IMPORTA)})")


def test_E06_importados_sozinhos(r):
    for modulo in SEM_O_SCORE:
        rc, novos, err = _importa_sozinho(modulo)
        ruins = _carregados(novos, SO_DO_CALCULO if modulo in SEM_O_CALCULO else (CALCULO,))
        r.check(novos is not None and modulo in novos and not ruins,
                f"E06.{_curto(modulo)}_sem_o_calculo", f"rc={rc} carregou={ruins} {err}")


def test_E07_producao_ve_a_mesma_escala(r):
    """O mesmo processo da produção: telethon e aiohttp REAIS quando
    instalados (como no CI e na Railway), o resto como a suíte prepara."""
    cod = (
        "import importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "for lib in ('telethon', 'aiohttp'):\n"
        "    try:\n"
        "        importlib.import_module(lib)\n"
        "    except ImportError:\n"
        "        pass\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "importlib.import_module('main')\n"
        "m = sys.modules\n"
        "sc, de = m.get('pipeline.score'), m.get('pipeline.decisao')\n"
        "mp, ap = m.get('pipeline.midia_politica'), m.get('pipeline.publicacao_aplicadores')\n"
        "en = m.get('pipeline.enriquecimento')\n"
        "print(json.dumps({\n"
        "  'carregados': all((sc, de, mp, ap, en)),\n"
        "  'score_na_escala': bool(sc and de and de.score_na_escala is sc.score_na_escala),\n"
        "  'midia_ruim': bool(sc and mp and mp.midia_ruim is sc.midia_ruim),\n"
        "  'versoes': [getattr(de, 'V_LEGADO', None), getattr(ap, 'V_CONTEUDO', None)],\n"
        "  'calcular_score': bool(sc and en and en.calcular_score is sc.calcular_score)}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_score_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ], capture_output=True, text=True,
                           timeout=180, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    esperado = {"carregados": True, "score_na_escala": True, "midia_ruim": True,
                "versoes": [1, 2], "calcular_score": True}
    r.check(estado == esperado, "E07.main_ve_a_mesma_escala",
            f"rc={p.returncode} {estado} {p.stderr[-400:]}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DO SCORE · o cálculo do conteúdo e a escala de comparação"))
