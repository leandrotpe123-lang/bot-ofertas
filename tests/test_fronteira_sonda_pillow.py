"""
FRONTEIRA DA SONDA DO PILLOW — o config não carrega o Pillow; a sonda mora
no seu único consumidor, o main.

config.py é a configuração central (variáveis de ambiente, constantes,
grupos) e a folha que quase todo módulo do projeto importa. A sonda do
Pillow (`try: from PIL import Image` → `_PIL_OK`) não é configuração: diz
se o Pillow importa neste processo, e só serve à linha do health check do
main (`PIL=OK/OFF`). O Telethon usa o Pillow, se instalado, para
redimensionar fotos no upload; sem ele, envia a foto como veio.

O problema que esta frente resolve (reprodução na main ba97f714, import
isolado executado com as dependências reais): os 65 módulos que carregam
o config carregavam o Pillow (o `import config` sozinho carregava 40
módulos a mais: 11 PIL*, 3 defusedxml* e 26 da biblioteca padrão), e 50
deles não carregam o Telethon, ou seja, recebiam o Pillow SÓ pelo config
— entre eles a pipeline.decisao, toda a camada database_* e os plugins.
Não é quebra de invariante: o CLAUDE.md §3 pede config folha do grafo do
PROJETO e sem I/O no import. O import do Pillow só carrega código: o
importador do Python abre os .py/.pyc/.so do pacote (e lista os
diretórios dele) e o carregador dinâmico abre as bibliotecas nativas do
PIL._imaging (libjpeg, libtiff, libz...). Carregar código não é I/O de
aplicação. Medido em 08/12 com audit hook (PEP 578) e strace: nenhum
arquivo de dados, nenhum socket, nenhum processo. É responsabilidade no
lugar errado e peso de import. No processo da produção (import main)
nada muda: o Telethon já carrega o Pillow antes do config, e a ordem e o
conjunto dos módulos carregados são os mesmos.

  P01  o config não importa o Pillow (em nenhuma forma, nem dentro de
       função) e não define a sonda
  P02  a sonda tem UM dono na produção: só o main importa o Pillow e só
       o main define _PIL_OK
  P03  ninguém lê a sonda de outro módulo (from/import, atributo,
       getattr), na produção e nos diagnósticos de testes_ml/
  P04  importados sozinhos (processo novo, ambiente da suíte), o config
       carrega só a biblioteca padrão, e módulos que recebiam o Pillow só
       pelo config não o carregam nem executam import dele; importada a
       produção inteira num processo (menos o main, que é o dono), nenhum
       módulo carrega o Pillow nem executa import dele
  P05  a sonda é a de ba97f714: com o Pillow, OK; sem o pacote, OFF; com
       o pacote mas sem PIL.Image, OFF; erro que não é ImportError não é
       engolido
  P06  o health check lê a sonda como antes: a linha `PIL=` usa
       `'OK' if _PIL_OK else 'OFF'`; o main liga _PIL_OK uma vez só; e,
       importado com as dependências reais, main._PIL_OK é True

P02 é deliberadamente estrito: hoje a única importação do Pillow na
produção é a sonda. Outro uso do Pillow, se vier, é decisão de outra
frente e muda P02 junto, à vista. P04 executa a produção sob o harness
(Telethon e aiohttp falsos): o heartbeat_sessao não importa ali e fica
só com a leitura estática (P02); a lista dele é fechada.

Na main ba97f714 falham P01, P02, P03 e P04 (a necessidade). P05 e P06
valem nas duas: são a preservação. P05 acha a sonda onde ela estiver
(config em ba97f714, main depois da S7), então roda igual nas duas
árvores.

    python tests/test_fronteira_sonda_pillow.py
"""
import ast
import importlib
import importlib.abc
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

SONDA = "_PIL_OK"
DONO = "main.py"
# Medido com as dependências reais (import isolado executado) em ba97f714:
# estes módulos carregavam o Pillow SÓ pelo config (não carregam o
# Telethon). A lista completa (50) fica na medição da MR; aqui, um de cada
# camada que importa sob o harness: a decisão (pura), o score, a política
# de mídia, o banco, a resolução de URL e um plugin.
SEM_PILLOW = ("pipeline.decisao", "pipeline.score", "pipeline.midia_politica",
              "database", "utils.url_resolver", "plataformas.amazon")
# Módulos da produção que NÃO importam sob o harness (o Telethon falso não
# tem `errors`/`functions`): ficam fora da checagem executada da produção
# inteira e só a leitura estática (P02) os cobre. A checagem exige que as
# falhas de import sejam um SUBCONJUNTO desta lista: a cobertura executada
# não encolhe em silêncio.
NAO_IMPORTAM_SOB_O_HARNESS = {"heartbeat_sessao"}

_FORA = ("tests", "testes_ml", ".git", ".cache", "venv", ".venv")


def _curto(modulo: str) -> str:
    return modulo.rpartition(".")[2]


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


def _arquivos_de_diagnostico() -> list:
    base = os.path.join(RAIZ, "testes_ml")
    return sorted(f"testes_ml/{a}" for a in os.listdir(base) if a.endswith(".py"))


# ── analisador de imports e referências (mesma regra do H03 da S5 e da S6) ──
def _texto(v):
    return v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else None


def _argumento_texto(chamada: ast.Call, pos: int, chave: str):
    v = chamada.args[pos] if len(chamada.args) > pos else next(
        (k.value for k in chamada.keywords if k.arg == chave), None)
    return _texto(v)


_IMPORTADORES = ("import_module", "__import__")


def _importador(chamado: ast.AST, aliases: dict) -> str:
    if isinstance(chamado, ast.NamedExpr):
        return _importador(chamado.value, aliases)
    if isinstance(chamado, ast.Attribute):
        return chamado.attr if chamado.attr in _IMPORTADORES else ""
    if isinstance(chamado, ast.Name):
        return chamado.id if chamado.id in _IMPORTADORES else aliases.get(chamado.id, "")
    return ""


def _ligacoes(arvore: ast.AST) -> list:
    out = []
    for n in ast.walk(arvore):
        if isinstance(n, (ast.Assign, ast.AnnAssign, ast.NamedExpr)) and n.value is not None:
            for t in (n.targets if isinstance(n, ast.Assign) else [n.target]):
                if isinstance(t, ast.Name):
                    out.append((t.id, n.value))
                elif (isinstance(t, (ast.Tuple, ast.List)) and isinstance(n.value, (ast.Tuple, ast.List))
                      and len(t.elts) == len(n.value.elts)):
                    out += [(a.id, v) for a, v in zip(t.elts, n.value.elts) if isinstance(a, ast.Name)]
    return out


def _aliases_de_importador(arvore: ast.AST) -> dict:
    aliases = {}
    for n in ast.walk(arvore):
        if isinstance(n, ast.ImportFrom):
            for a in n.names:
                if a.name in _IMPORTADORES:
                    aliases.setdefault(a.asname or a.name, a.name)
    ligacoes = _ligacoes(arvore)
    mudou = True
    while mudou:
        mudou = False
        for nome, valor in ligacoes:
            canonico = _importador(valor, aliases)
            if canonico and nome not in aliases:
                aliases[nome] = canonico
                mudou = True
    return aliases


def _modulo_importado(no: ast.AST, importadores: dict):
    if not isinstance(no, ast.Call):
        return None
    alvo = _importador(no.func, importadores)
    if not alvo:
        return None
    nome = _argumento_texto(no, 0, "name")
    ancora = _argumento_texto(no, 1, "package")
    if nome and nome.startswith(".") and alvo == "import_module" and ancora:
        try:
            nome = importlib.util.resolve_name(nome, ancora)
        except (ImportError, ValueError):
            pass
    return nome


def _modulos_importados(rel: str) -> list:
    """(linha, módulo) de cada import de `rel`, em qualquer forma e lugar."""
    pacote = ".".join(rel.split("/")[:-1])
    arvore = ast.parse(ler_fonte(rel))
    importadores = _aliases_de_importador(arvore)
    out = []
    for n in ast.walk(arvore):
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
        else:
            m = _modulo_importado(n, importadores)
            if m:
                out.append((n.lineno, m))
    return out


def _nomes_de_modulo(arvore: ast.AST) -> tuple:
    importadores = _aliases_de_importador(arvore)
    nomes = {}
    for n in ast.walk(arvore):
        if isinstance(n, ast.Import):
            for a in n.names:
                if a.asname:
                    nomes[a.asname] = a.name
                else:
                    nomes[a.name.split(".")[0]] = a.name.split(".")[0]
    ligacoes = _ligacoes(arvore)
    mudou = True
    while mudou:
        mudou = False
        for nome, valor in ligacoes:
            alvo = _modulo_importado(valor, importadores)
            if alvo is None and isinstance(valor, ast.Name):
                alvo = nomes.get(valor.id)
            if alvo and nomes.get(nome) != alvo and nome not in nomes:
                nomes[nome] = alvo
                mudou = True
    return nomes, importadores


def _leituras_da_sonda(rel: str) -> list:
    """(linha, módulo de onde vem) de toda leitura de _PIL_OK em `rel` que
    vem de OUTRO módulo: `from m import _PIL_OK` (também dentro de função),
    `x._PIL_OK` com x ligado a um módulo, `getattr(x, "_PIL_OK")` e
    `import_module("m")._PIL_OK`."""
    arvore = ast.parse(ler_fonte(rel))
    nomes, importadores = _nomes_de_modulo(arvore)
    out = []
    for n in ast.walk(arvore):
        if isinstance(n, ast.ImportFrom) and any(a.name == SONDA for a in n.names):
            out.append((n.lineno, ("." * n.level) + (n.module or "")))
        elif isinstance(n, ast.Attribute) and n.attr == SONDA:
            if isinstance(n.value, ast.Name) and n.value.id in nomes:
                out.append((n.lineno, nomes[n.value.id]))
            else:
                m = _modulo_importado(n.value, importadores)
                if m:
                    out.append((n.lineno, m))
        elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "getattr"
              and len(n.args) >= 2 and _texto(n.args[1]) == SONDA):
            alvo = n.args[0]
            m = nomes.get(alvo.id) if isinstance(alvo, ast.Name) else _modulo_importado(alvo, importadores)
            out.append((n.lineno, m or "?"))
    return out


def _instrucoes_de_modulo(corpo: list):
    """As instruções que rodam no import do módulo: o corpo e o que está
    dentro de try/if/with/for/while de topo; nunca o corpo de função ou classe."""
    for n in corpo:
        yield n
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        for campo in ("body", "orelse", "finalbody"):
            yield from _instrucoes_de_modulo(getattr(n, campo, None) or [])
        for h in getattr(n, "handlers", None) or []:
            yield from _instrucoes_de_modulo(h.body)


def _alvos(n: ast.AST) -> set:
    if isinstance(n, ast.Assign):
        ts = n.targets
    elif isinstance(n, (ast.AnnAssign, ast.AugAssign)):
        ts = [n.target]
    else:
        return set()
    return {x.id for t in ts for x in ast.walk(t) if isinstance(x, ast.Name)}


def _define_no_modulo(rel: str) -> set:
    nomes = set()
    for n in _instrucoes_de_modulo(ast.parse(ler_fonte(rel)).body):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            nomes.add(n.name)
        nomes |= _alvos(n)
    return nomes


def _eh_pillow(modulo: str) -> bool:
    return modulo == "PIL" or modulo.startswith("PIL.")


def _sondas(arvore: ast.Module) -> list:
    """Os `try` do topo do módulo cujo corpo liga _PIL_OK: a sonda."""
    return [n for n in _instrucoes_de_modulo(arvore.body)
            if isinstance(n, ast.Try) and any(SONDA in _alvos(x) for x in n.body)]


def _importa_sozinho(modulo: str) -> dict:
    """Importa SÓ `modulo` num processo novo, no ambiente da suíte, e
    registra todo import do Pillow que o CÓDIGO DO PROJETO executar no
    caminho (`import`, `from`, importlib), os módulos PIL* carregados e os
    pacotes que não são da biblioteca padrão nem o próprio módulo."""
    cod = (
        "import builtins, importlib, json, os, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "quem = set()\n"
        "def _pil(nome):\n"
        "    return nome == 'PIL' or nome.startswith('PIL.')\n"
        "_imp = builtins.__import__\n"
        "def _rastreia(nome, glob=None, loc=None, fromlist=(), level=0):\n"
        "    if level == 0 and _pil(nome):\n"
        "        quem.add((glob or {}).get('__name__', '?'))\n"
        "    return _imp(nome, glob, loc, fromlist, level)\n"
        "builtins.__import__ = _rastreia\n"
        "_im = importlib.import_module\n"
        "def _rastreia_im(nome, package=None):\n"
        "    if _pil(nome):\n"
        "        quem.add(sys._getframe(1).f_globals.get('__name__', '?'))\n"
        "    return _im(nome, package)\n"
        "importlib.import_module = _rastreia_im\n"
        "proprios = {n[:-3] if n.endswith('.py') else n for n in os.listdir(raiz)}\n"
        "antes = set(sys.modules)\n"
        "_im(sys.argv[2])\n"
        "novos = set(sys.modules) - antes\n"
        "topo = {m.split('.')[0] for m in novos}\n"
        "print(json.dumps({'novo': sys.argv[2] in novos, 'quem': sorted(quem),\n"
        "    'pil': sorted(m for m in novos if _pil(m)),\n"
        "    'terceiros': sorted(t for t in topo if t not in sys.stdlib_module_names\n"
        "                        and not t.startswith('_') and t not in proprios),\n"
        "    'projeto': sorted(m for m in novos if m.split('.')[0] in proprios and m != sys.argv[2])}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_sonda_pillow_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo],
                           capture_output=True, text=True, timeout=120, env=env, cwd=tmp)
    if p.returncode or not p.stdout.strip():
        return {"rc": p.returncode, "erro": p.stderr[-400:]}
    estado = json.loads(p.stdout)
    estado["rc"] = 0
    return estado


def test_P01_config_sem_pillow(r):
    pil = sorted({(ln, m) for ln, m in _modulos_importados("config.py") if _eh_pillow(m)})
    definidos = sorted(_define_no_modulo("config.py") & {SONDA})
    r.check(not pil and not definidos, "P01.config_sem_pillow",
            f"config importa {pil}; define {definidos}")


def test_P02_um_dono_da_sonda(r):
    producao = _arquivos_da_producao()
    importam = sorted(rel for rel in producao
                      if any(_eh_pillow(m) for _, m in _modulos_importados(rel)))
    r.check(importam == [DONO], "P02.so_o_main_importa_o_pillow",
            f"importam o Pillow: {importam} (esperado {[DONO]})")
    definem = sorted(rel for rel in producao if SONDA in _define_no_modulo(rel))
    r.check(definem == [DONO], "P02.so_o_main_define_a_sonda",
            f"definem {SONDA}: {definem} (esperado {[DONO]})")


def test_P03_sonda_nao_vem_de_outro_modulo(r):
    de_fora = []
    for rel in _arquivos_da_producao() + _arquivos_de_diagnostico():
        de_fora += [f"{rel}:{ln} {m}.{SONDA}" for ln, m in _leituras_da_sonda(rel)]
    r.check(not de_fora, "P03.sonda_nao_vem_de_outro_modulo",
            f"leituras de {SONDA} que vêm de outro módulo: {de_fora}")


def _modulo_de(rel: str) -> str:
    nome = rel[:-3].replace("/", ".")
    return nome[:-len(".__init__")] if nome.endswith(".__init__") else nome


def _importa_a_producao(modulos: list) -> dict:
    """Importa, num processo novo e no ambiente da suíte, todos os
    `modulos` em sequência; registra quem executou import do Pillow, os
    PIL* carregados e os módulos que não importaram."""
    cod = (
        "import builtins, importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "quem = set()\n"
        "def _pil(nome):\n"
        "    return nome == 'PIL' or nome.startswith('PIL.')\n"
        "_imp = builtins.__import__\n"
        "def _rastreia(nome, glob=None, loc=None, fromlist=(), level=0):\n"
        "    if level == 0 and _pil(nome):\n"
        "        quem.add((glob or {}).get('__name__', '?'))\n"
        "    return _imp(nome, glob, loc, fromlist, level)\n"
        "builtins.__import__ = _rastreia\n"
        "_im = importlib.import_module\n"
        "def _rastreia_im(nome, package=None):\n"
        "    if _pil(nome):\n"
        "        quem.add(sys._getframe(1).f_globals.get('__name__', '?'))\n"
        "    return _im(nome, package)\n"
        "importlib.import_module = _rastreia_im\n"
        "falhas = {}\n"
        "for m in json.loads(sys.argv[2]):\n"
        "    try:\n"
        "        _im(m)\n"
        "    except BaseException as e:\n"
        "        falhas[m] = f'{type(e).__name__}: {str(e)[:80]}'\n"
        "print(json.dumps({'quem': sorted(quem), 'falhas': falhas,\n"
        "    'pil': sorted(m for m in sys.modules if _pil(m))}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_sonda_pillow_todos_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, json.dumps(modulos)],
                           capture_output=True, text=True, timeout=180, env=env, cwd=tmp)
    if p.returncode or not p.stdout.strip():
        return {"rc": p.returncode, "erro": p.stderr[-400:]}
    estado = json.loads(p.stdout)
    estado["rc"] = 0
    return estado


def test_P04_importados_sozinhos(r):
    e = _importa_sozinho("config")
    r.check(e["rc"] == 0 and e["novo"] and not e["quem"] and not e["pil"] and not e["terceiros"]
            and not e["projeto"], "P04.config_folha_so_biblioteca_padrao",
            f"{e}")
    for modulo in SEM_PILLOW:
        e = _importa_sozinho(modulo)
        r.check(e["rc"] == 0 and e["novo"] and not e["quem"] and not e["pil"],
                f"P04.{_curto(modulo)}_sem_pillow",
                f"rc={e['rc']} carregou={e.get('novo')} importaram o Pillow: {e.get('quem')} "
                f"PIL*: {e.get('pil')} {e.get('erro', '')}")
    modulos = sorted(_modulo_de(rel) for rel in _arquivos_da_producao() if rel != DONO)
    e = _importa_a_producao(modulos)
    fora = sorted(set(e.get("falhas", {})) - NAO_IMPORTAM_SOB_O_HARNESS)
    r.check(e["rc"] == 0 and not e["quem"] and not e["pil"] and not fora,
            "P04.producao_sem_pillow",
            f"rc={e['rc']} de {len(modulos)} módulos, importaram o Pillow: {e.get('quem')} "
            f"PIL*: {e.get('pil')} falharam fora da lista: "
            f"{ {m: e['falhas'][m] for m in fora} if fora else []} {e.get('erro', '')}")


# ── P05: a sonda, onde estiver, executada isolada em cenários controlados ──
class _Proibido(importlib.abc.MetaPathFinder):
    """Faz o import do Pillow levantar um erro que NÃO é ImportError."""

    def find_spec(self, nome, caminho=None, alvo=None):
        if nome == "PIL" or nome.startswith("PIL."):
            raise RuntimeError("Pillow quebrado de um jeito que não é ImportError")
        return None


def _executa_sonda(no: ast.Try, cenario: str) -> dict:
    """Roda SÓ o `try` da sonda num namespace novo, com o Pillow no estado
    do cenário, e devolve o namespace. sys.modules e meta_path voltam como
    estavam. No cenário "real" o Pillow já carregado fica onde está."""
    salvos = {k: v for k, v in sys.modules.items() if k == "PIL" or k.startswith("PIL.")}
    if cenario != "real":
        for k in salvos:
            del sys.modules[k]
    finder = None
    try:
        if cenario == "sem_pacote":
            sys.modules["PIL"] = None
        elif cenario == "sem_image":
            falso = types.ModuleType("PIL")
            falso.__path__ = []
            sys.modules["PIL"] = falso
            sys.modules["PIL.Image"] = None
        elif cenario == "outro_erro":
            finder = _Proibido()
            sys.meta_path.insert(0, finder)
        ns = {"__name__": "sonda_isolada"}
        exec(compile(ast.Module(body=[no], type_ignores=[]), "<sonda>", "exec"), ns)
        return ns
    finally:
        if finder is not None:
            sys.meta_path.remove(finder)
        if cenario != "real":
            for k in [k for k in sys.modules if k == "PIL" or k.startswith("PIL.")]:
                del sys.modules[k]
            sys.modules.update(salvos)


def test_P05_sonda_preservada(r):
    donos = {rel: _sondas(ast.parse(ler_fonte(rel))) for rel in _arquivos_da_producao()}
    donos = {rel: s for rel, s in donos.items() if s}
    nomes = ("P05.com_pillow_ok", "P05.sem_pacote_off", "P05.sem_pil_image_off",
             "P05.outro_erro_nao_e_engolido")
    if sum(len(s) for s in donos.values()) != 1:
        for nome in nomes:
            r.check(False, nome, f"esperada uma sonda na produção; achadas: "
                                 f"{ {k: len(v) for k, v in donos.items()} }")
        return
    (rel, (no,)), = donos.items()

    def roda(nome, cenario, aceita):
        try:
            ns = _executa_sonda(no, cenario)
            ok, detalhe = aceita(ns, None), f"{rel}: {SONDA}={ns.get(SONDA)!r}"
        except Exception as e:                               # noqa: BLE001
            ok, detalhe = aceita(None, e), f"{rel}: levantou {type(e).__name__}: {e}"
        r.check(ok, nome, detalhe)

    import PIL.Image as imagem_real
    roda(nomes[0], "real",
         lambda ns, e: e is None and ns[SONDA] is True and ns.get("Image") is imagem_real)
    roda(nomes[1], "sem_pacote", lambda ns, e: e is None and ns[SONDA] is False)
    roda(nomes[2], "sem_image", lambda ns, e: e is None and ns[SONDA] is False)
    roda(nomes[3], "outro_erro", lambda ns, e: isinstance(e, RuntimeError))


# ── P06: o health check lê a sonda como antes ──
def _health_check(arvore: ast.Module):
    return next((n for n in arvore.body
                 if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == "_health_check"), None)


def _le_a_sonda_na_linha(fn) -> bool:
    for j in (n for n in ast.walk(fn) if isinstance(n, ast.JoinedStr)):
        partes = j.values
        for i, v in enumerate(partes):
            if (isinstance(v, ast.FormattedValue) and isinstance(v.value, ast.IfExp)
                    and isinstance(v.value.test, ast.Name) and v.value.test.id == SONDA
                    and _texto(v.value.body) == "OK" and _texto(v.value.orelse) == "OFF"
                    and i > 0 and (_texto(partes[i - 1]) or "").endswith("PIL=")):
                return True
    return False


def test_P06_health_check_le_a_sonda(r):
    arvore = ast.parse(ler_fonte(DONO))
    fn = _health_check(arvore)
    r.check(fn is not None and _le_a_sonda_na_linha(fn), "P06.linha_do_health_check",
            "_health_check do main não monta `PIL={'OK' if _PIL_OK else 'OFF'}`")
    sondas = _sondas(arvore)
    por_import = [n.lineno for n in _instrucoes_de_modulo(arvore.body)
                  if isinstance(n, ast.ImportFrom) and any((a.asname or a.name) == SONDA for a in n.names)]
    dentro_da_sonda = {id(x) for s in sondas for x in ast.walk(s)}
    outras = [n.lineno for n in ast.walk(arvore) if SONDA in _alvos(n) and id(n) not in dentro_da_sonda]
    globais = [n.lineno for n in ast.walk(arvore) if isinstance(n, ast.Global) and SONDA in n.names]
    r.check(len(sondas) + len(por_import) == 1 and not outras and not globais,
            "P06.uma_ligacao_no_main",
            f"sondas={len(sondas)} imports={por_import} outras ligações={outras} global={globais}")
    cod = ("import json, sys; sys.path.insert(0, sys.argv[1]); import main\n"
           "print(json.dumps({'tipo': type(main._PIL_OK).__name__, 'valor': main._PIL_OK,\n"
           "                  'pil': 'PIL.Image' in sys.modules}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_sonda_pillow_main_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ], capture_output=True, text=True,
                           timeout=180, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    r.check(estado == {"tipo": "bool", "valor": True, "pil": True}, "P06.main_importado_ve_ok",
            f"rc={p.returncode} {estado} {p.stderr[-300:]}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DA SONDA DO PILLOW · o config não carrega o Pillow"))
