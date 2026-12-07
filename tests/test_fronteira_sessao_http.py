"""
FRONTEIRA DA SESSÃO HTTP — o estado do processo não faz HTTP.

globals.py guarda o estado do PROCESSO: fila e workers do orquestrador,
memória de claim da deduplicação, locks e memórias de mídia e de texto
(os caches de URL moram em cache_urls.py desde a frente S6). A sessão
HTTP comum (aiohttp: conector, timeouts, User-Agent) é um recurso de
I/O, o par de client.py (o cliente do Telegram), e mora em
cliente_http.py (frente S5). _init_globals continua sendo o ponto único
de (re)inicialização e recria também o lock dela.

O problema que esta frente resolve (reprodução na main 7cfb5de):
globals.py importava aiohttp no topo só para a sessão. Todo módulo que
importa o estado do processo carregava o cliente HTTP junto — entre eles
deduplicacao, deduplicacao_claim, esquecimento, exclusao,
publicacao_estado, completude, reinjecao, sucessao e utils.cache_links,
que não fazem HTTP.

  H01  globals não faz HTTP: não importa aiohttp e não define a sessão
  H02  a sessão comum tem UM dono na produção: cliente_http
  H03  todo uso da sessão (pedir, fechar, o lock) vem do cliente_http,
       em qualquer forma (from/import, alias, importlib, getattr) — na
       produção e nos diagnósticos manuais de testes_ml/, que importam o
       código real (fora da suíte: um uso velho só quebraria na mão do
       dono, com AttributeError)
  H04  importados sozinhos, o estado do processo e os módulos que só
       chegavam ao aiohttp por ele não levam o projeto a importar aiohttp
  H05  a sessão é a de 7cfb5de: mesma configuração (conector, timeouts,
       User-Agent), singleton, recriada depois de fechada
  H06  _init_globals recria o lock da sessão a cada chamada
  H07  quem cria é quem é fechado: a sessão que normalizacao_links e
       curadoria pedem é a que main._encerrar fecha

Na main 7cfb5de falham H01, H02, H03 e H04 (a necessidade). H05, H06 e
H07 valem nas duas: são a preservação (o comportamento não muda).
"""
import ast
import asyncio
import importlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

import config  # noqa: E402
import globals as g  # noqa: E402
from pipeline import normalizacao_links as nl  # noqa: E402

DONO = "cliente_http"
SESSAO = ("_get_session", "_http_session", "_session_lock")
# Medido com as dependências reais (import isolado executado): estes
# módulos carregavam aiohttp em 7cfb5de SÓ pelo globals.
# Diagnósticos manuais (testes_ml/) que pedem a sessão de produção em
# 7cfb5de (g._get_session): têm de continuar achando-a.
DIAGNOSTICOS = ("testes_ml/sonda_canonica.py", "testes_ml/teste_ml_container.py",
                "testes_ml/teste_ml_desencurtador.py", "testes_ml/teste_ml_forense.py",
                "testes_ml/teste_ml_lista.py")
SEM_AIOHTTP = ("globals", "pipeline.completude", "pipeline.deduplicacao",
               "pipeline.deduplicacao_claim", "pipeline.esquecimento", "pipeline.exclusao",
               "pipeline.publicacao_estado", "pipeline.reinjecao", "pipeline.sucessao",
               "utils.cache_links")
# A configuração de 7cfb5de (globals._get_session).
CONECTOR_7CFB5DE = {"limit": 50, "ttl_dns_cache": 300, "ssl": False}
TIMEOUT_7CFB5DE = {"total": 40, "connect": 8}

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


def _texto(v):
    return v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else None


def _argumento_texto(chamada: ast.Call, pos: int, chave: str):
    v = chamada.args[pos] if len(chamada.args) > pos else next(
        (k.value for k in chamada.keywords if k.arg == chave), None)
    return _texto(v)


_IMPORTADORES = ("import_module", "__import__")


def _importador(chamado: ast.AST, aliases: dict) -> str:
    """"import_module" ou "__import__" se `chamado` é um deles (atributo,
    nome literal ou alias no arquivo); senão "". Mesma regra do M01."""
    if isinstance(chamado, ast.NamedExpr):
        return _importador(chamado.value, aliases)
    if isinstance(chamado, ast.Attribute):
        return chamado.attr if chamado.attr in _IMPORTADORES else ""
    if isinstance(chamado, ast.Name):
        return chamado.id if chamado.id in _IMPORTADORES else aliases.get(chamado.id, "")
    return ""


def _ligacoes(arvore: ast.AST) -> list:
    """(nome, valor) de toda atribuição simples, anotada, := e
    desempacotamento de mesmo tamanho, em qualquer escopo."""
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
    """Nome do módulo se `no` é `import_module("m")`/`__import__("m")`
    (literal, inclusive relativo com pacote literal); senão None."""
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


def _nomes_de_modulo(arvore: ast.AST) -> dict:
    """nome local → módulo, para todo nome ligado a um módulo do topo:
    `import m`, `import m as x`, `x = importlib.import_module("m")`,
    `x = __import__("m")` (e alias desses importadores), e cadeias `y = x`."""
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


def _referencias_da_sessao(rel: str) -> list:
    """(linha, módulo de onde vem, nome) de todo uso de _get_session,
    _http_session e _session_lock em `rel`: `from m import nome`,
    `x.nome` com x ligado a um módulo, `getattr(x, "nome")` e
    `import_module("m").nome`. Um nome solto (sem módulo) que não veio de
    um import é definição local, não uso de outro módulo."""
    arvore = ast.parse(ler_fonte(rel))
    nomes, importadores = _nomes_de_modulo(arvore)
    out = []
    for n in ast.walk(arvore):
        if isinstance(n, ast.ImportFrom) and not n.level:
            out += [(n.lineno, n.module or "", a.name) for a in n.names if a.name in SESSAO]
        elif isinstance(n, ast.Attribute) and n.attr in SESSAO:
            if isinstance(n.value, ast.Name) and n.value.id in nomes:
                out.append((n.lineno, nomes[n.value.id], n.attr))
            else:
                m = _modulo_importado(n.value, importadores)
                if m:
                    out.append((n.lineno, m, n.attr))
        elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "getattr"
              and len(n.args) >= 2 and _texto(n.args[1]) in SESSAO):
            alvo = n.args[0]
            m = nomes.get(alvo.id) if isinstance(alvo, ast.Name) else _modulo_importado(alvo, importadores)
            out.append((n.lineno, m or "?", _texto(n.args[1])))
    return out


def _definicoes_de_topo(rel: str) -> set:
    nomes = set()
    for n in ast.parse(ler_fonte(rel)).body:
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            nomes.add(n.name)
        elif isinstance(n, (ast.Assign, ast.AnnAssign)):
            for t in (n.targets if isinstance(n, ast.Assign) else [n.target]):
                nomes |= {x.id for x in ast.walk(t) if isinstance(x, ast.Name)}
    return nomes


def _importa_sozinho(modulo: str) -> tuple:
    """Importa SÓ `modulo` num processo novo, no ambiente da suíte, e
    registra todo `import aiohttp` (ou `aiohttp.x`) que o CÓDIGO DO
    PROJETO executar no caminho — real ou o stub do harness, tanto faz:
    conta o import, não a biblioteca. Devolve (rc, carregou o módulo,
    módulos do projeto que importaram aiohttp | None, stderr)."""
    cod = (
        "import builtins, importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "quem = set()\n"
        "def _http(nome):\n"
        "    return nome == 'aiohttp' or nome.startswith('aiohttp.')\n"
        "_imp = builtins.__import__\n"
        "def _rastreia(nome, glob=None, loc=None, fromlist=(), level=0):\n"
        "    if level == 0 and _http(nome):\n"
        "        quem.add((glob or {}).get('__name__', '?'))\n"
        "    return _imp(nome, glob, loc, fromlist, level)\n"
        "builtins.__import__ = _rastreia\n"
        "_im = importlib.import_module\n"
        "def _rastreia_im(nome, package=None):\n"
        "    if _http(nome):\n"
        "        quem.add(sys._getframe(1).f_globals.get('__name__', '?'))\n"
        "    return _im(nome, package)\n"
        "importlib.import_module = _rastreia_im\n"
        "antes = set(sys.modules)\n"
        "_im(sys.argv[2])\n"
        "print(json.dumps({'novo': sys.argv[2] in set(sys.modules) - antes,\n"
        "                  'quem': sorted(quem)}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_sessao_http_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo],
                           capture_output=True, text=True, timeout=120, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    if estado is None:
        return p.returncode, False, None, p.stderr[-400:]
    return p.returncode, estado["novo"], estado["quem"], p.stderr[-400:]


def _dono():
    """O módulo que define a função que normalizacao_links pede."""
    return sys.modules.get(getattr(nl._get_session, "__module__", ""), None)


class _Sessao:
    def __init__(self, **k):
        self.k = k
        self.closed = False

    async def close(self):
        self.closed = True


class _Aiohttp:
    """Fica no lugar do aiohttp DO DONO durante a checagem: registra o que
    a sessão recebe, sem rede."""

    def __init__(self):
        self.sessoes = []

    def TCPConnector(self, **k):  # noqa: N802 — o nome da API do aiohttp
        return ("conector", k)

    def ClientTimeout(self, **k):  # noqa: N802
        return ("timeout", k)

    def ClientSession(self, **k):  # noqa: N802
        s = _Sessao(**k)
        self.sessoes.append(s)
        return s


def test_H01_globals_nao_faz_http(r):
    http = sorted({(ln, m) for ln, m in _modulos_importados("globals.py")
                   if m == "aiohttp" or m.startswith("aiohttp.")})
    definidos = sorted(_definicoes_de_topo("globals.py") & set(SESSAO))
    r.check(not http and not definidos, "H01.globals_nao_faz_http",
            f"globals importa aiohttp em {http}; define {definidos}")


def test_H02_um_dono_da_sessao(r):
    donos = sorted(rel for rel in _arquivos_da_producao()
                   if {"_get_session", "_http_session"} & _definicoes_de_topo(rel))
    r.check(donos == [f"{DONO}.py"], "H02.um_dono_da_sessao",
            f"definem a sessão comum: {donos} (esperado {[DONO + '.py']})")


def test_H03_sessao_vem_do_cliente_http(r):
    fora = []
    for rel in _arquivos_da_producao():
        if rel == f"{DONO}.py":
            continue
        fora += [f"{rel}:{ln} {m}.{nome}" for ln, m, nome in _referencias_da_sessao(rel) if m != DONO]
    usam = sorted(rel for rel in _arquivos_da_producao()
                  if rel != f"{DONO}.py" and _referencias_da_sessao(rel))
    r.check(not fora and {"main.py", "pipeline/curadoria.py", "pipeline/normalizacao_links.py"} <= set(usam),
            "H03.sessao_vem_do_cliente_http",
            f"de outro módulo: {fora}; quem usa: {usam}")
    diag, usam_diag = [], []
    for rel in _arquivos_de_diagnostico():
        refs = _referencias_da_sessao(rel)
        diag += [f"{rel}:{ln} {m}.{nome}" for ln, m, nome in refs if m != DONO]
        usam_diag += [rel] if refs else []
    existentes = {d for d in DIAGNOSTICOS if os.path.exists(os.path.join(RAIZ, d))}
    r.check(not diag and existentes <= set(usam_diag),
            "H03.diagnosticos_usam_o_cliente_http",
            f"de outro módulo: {diag}; usam a sessão: {usam_diag}; esperados: {sorted(existentes)}")


def test_H04_importados_sozinhos(r):
    for modulo in SEM_AIOHTTP:
        rc, novo, quem, err = _importa_sozinho(modulo)
        r.check(novo and quem == [], f"H04.{_curto(modulo)}_sem_aiohttp",
                f"rc={rc} carregou={novo} importaram aiohttp: {quem} {err}")


def test_H05_sessao_preservada(r):
    dono = _dono()
    if dono is None:
        r.check(False, "H05.configuracao_da_sessao", "normalizacao_links._get_session sem módulo")
        return
    falso = _Aiohttp()
    antes = (dono.aiohttp, dono._http_session, dono._session_lock)
    dono.aiohttp, dono._http_session, dono._session_lock = falso, None, None

    async def cenario():
        s1 = await nl._get_session()
        s2 = await nl._get_session()
        varias = await asyncio.gather(*(nl._get_session() for _ in range(5)))
        criadas_juntas = len(falso.sessoes)
        s1.closed = True
        s3 = await nl._get_session()
        return s1, s2, varias, criadas_juntas, s3

    try:
        s1, s2, varias, criadas_juntas, s3 = asyncio.run(cenario())
    finally:
        dono.aiohttp, dono._http_session, dono._session_lock = antes
    k = s1.k
    r.check(k.get("connector") == ("conector", CONECTOR_7CFB5DE)
            and k.get("timeout") == ("timeout", TIMEOUT_7CFB5DE)
            and set(k) == {"connector", "timeout", "headers"}
            and set(k["headers"]) == {"User-Agent"}
            and k["headers"]["User-Agent"] in config.USER_AGENTS,
            "H05.configuracao_da_sessao", f"dono={dono.__name__} kwargs={k}")
    r.check(s2 is s1 and all(v is s1 for v in varias) and criadas_juntas == 1,
            "H05.singleton", f"criadas={criadas_juntas}")
    r.check(s3 is not s1 and len(falso.sessoes) == 2 and not s3.closed,
            "H05.recria_depois_de_fechada", f"criadas={len(falso.sessoes)}")


def test_H06_init_recria_o_lock(r):
    dono = _dono()
    g._init_globals()
    a = getattr(dono, "_session_lock", None)
    g._init_globals()
    b = getattr(dono, "_session_lock", None)
    r.check(isinstance(a, asyncio.Lock) and isinstance(b, asyncio.Lock) and a is not b,
            "H06.init_recria_o_lock", f"dono={getattr(dono, '__name__', None)} {a!r} {b!r}")


def test_H07_quem_cria_e_quem_fecha(r):
    dono = getattr(_dono(), "__name__", None)
    # curadoria: o módulo de onde vem o _get_session que ela chama
    cur = ast.parse(ler_fonte("pipeline/curadoria.py"))
    nomes_cur, _ = _nomes_de_modulo(cur)
    pedidos = set()
    for n in ast.walk(cur):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) \
                and n.func.attr == "_get_session" and isinstance(n.func.value, ast.Name):
            pedidos.add(nomes_cur.get(n.func.value.id, "?"))
        elif isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "_get_session":
            pedidos |= {i.module for i in ast.walk(cur) if isinstance(i, ast.ImportFrom)
                        and any(a.name == "_get_session" and not a.asname for a in i.names)}
    mesma = all(getattr(importlib.import_module(m), "_get_session", None) is nl._get_session
                for m in pedidos if m != "?")
    # main._encerrar: o módulo cujo _http_session é fechado
    arv = ast.parse(ler_fonte("main.py"))
    nomes_main, _ = _nomes_de_modulo(arv)
    enc = next((n for n in ast.walk(arv)
                if isinstance(n, ast.AsyncFunctionDef) and n.name == "_encerrar"), None)
    fechados = set()
    for n in ast.walk(enc) if enc else ():
        f = n.func if isinstance(n, ast.Call) else None
        if (isinstance(f, ast.Attribute) and f.attr == "close" and isinstance(f.value, ast.Attribute)
                and f.value.attr == "_http_session" and isinstance(f.value.value, ast.Name)):
            fechados.add(nomes_main.get(f.value.value.id, "?"))
    r.check(dono is not None and pedidos == {dono} and mesma and fechados == {dono},
            "H07.quem_cria_e_quem_fecha",
            f"normalizacao_links pede de {dono}; curadoria pede de {sorted(pedidos)} "
            f"(mesma função: {mesma}); main fecha a de {sorted(fechados)}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DA SESSÃO HTTP · o estado do processo não faz HTTP"))
