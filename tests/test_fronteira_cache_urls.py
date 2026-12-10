"""
FRONTEIRA DOS CACHES DE URL — o estado do processo não guarda os caches
de URL nem conhece as plataformas.

globals.py guarda o estado do PROCESSO: fila e workers do orquestrador,
claim da deduplicação, locks e memórias de mídia e de texto. Os caches
de URL em memória são outro assunto, com outros consumidores:
_raw_cache (a URL expandida, de utils.url_resolver) e _final_cache (a
Afiliacao convertida, camada em memória de utils.cache_links), com o
lock de thread, o limite e os cinco acessores. Moram em cache_urls.py
(frente S6). A poda periódica também é do dono (cache_urls._aparar, sob o
mesmo lock — frente C1); database_manutencao.db_limpar a chama a cada
varredura.

O problema que esta frente resolve (reprodução na main 7d357074): os
consumidores não se cruzam. Na produção, url_resolver, cache_links e
database_manutencao usavam do globals SÓ os caches; os outros 19
importadores usavam SÓ o estado. Mas globals.py importava
plataformas.contrato no topo só para anotar o _final_cache, e com isso
todo módulo que importa o estado do processo carregava o pacote
plataformas (__init__, registry e contrato) — globals, heartbeat_sessao,
completude, deduplicacao, deduplicacao_claim, esquecimento, exclusao,
publicacao_estado, reinjecao e sucessao. E todo plugin de plataforma
carregava o estado do processo só para ler o cache de links.

  U01  globals não guarda os caches de URL e não importa o pacote
       plataformas (em nenhuma forma, nem dentro de função)
  U02  os caches têm UM dono na produção: cache_urls
  U03  nenhum uso dos caches vem do globals, em qualquer forma
       (from/import, alias, importlib, __import__, getattr), na produção
       e nos diagnósticos de testes_ml/; os três consumidores pedem ao
       cache_urls
  U04  importados sozinhos, o estado do processo e quem só chegava às
       plataformas por ele não importam o pacote plataformas (nove
       módulos; o heartbeat_sessao não importa sob o falso do Telethon)
  U05  os caches são os de 7d357074: os consumidores ligam os MESMOS
       objetos do dono; chave por utils.urls._cache_key; limite 5000;
       gravar leva ao fim e o excedente sai pelo mais antigo; ler não
       reordena; _del_final apaga pela chave; os cinco acessores tomam o
       lock de thread do dono
  U06  db_limpar apara os caches dos acessores: acima de 3000, saem os
       1000 mais antigos, nos dois (com prazo: uma trava vira falha
       explícita em segundos, não um processo parado)
  U07  ciclo de vida: _init_globals não zera os caches (nunca zerou)
  U08  a poda é do dono e toma o lock dele: com o lock do dono seguro por
       outra thread, db_limpar pede ESSE lock, faz toda mutação dos
       caches segurando-o e termina quando ele é solto
  U09  fora do dono, só os acessores: nenhum módulo da produção nem
       diagnóstico de testes_ml/ toca as estruturas (_raw_cache,
       _final_cache, _cache_lock, _CACHE_LIMIT) — import, atributo,
       getattr ou o nome em texto
  U10  o lock do dono não é reentrante: dentro de `with _cache_lock`, no
       cache_urls, nada chama função do próprio módulo nem toma o lock de
       novo (a thread travaria nela mesma — e, no laço único da produção,
       o bot inteiro pararia)

Na main 7d357074 falham U01, U02, U03 e U04 (a necessidade). U05, U06 e
U07 valem nas duas: são a preservação (o comportamento não muda). Elas
acham o dono pelo acessor que url_resolver liga, então rodam igual nas
duas árvores.

Frente C1 (reprodução na main 3bc8ff50): db_limpar aparava os caches por
fora do dono, apagando direto nas estruturas, sem o lock que os cinco
acessores tomam. Na produção de hoje não há corrida (um laço só,
db_limpar síncrono, nenhuma thread no processo), mas o lock do dono não
protegia o que dizia proteger, e o inventário do T02
(tests/test_tarefas_de_fundo.py), que fecharia a porta da thread nova,
não via a chamada escrita com alias. Na 3bc8ff50 falham U08 e U09. U06
vale nas duas: a regra da poda (acima de 3000, os 1000 mais antigos, na
mesma varredura) não muda. U10 guarda o risco que a correção cria: a
poda passa a tomar o lock.

    python tests/test_fronteira_cache_urls.py
"""
import ast
import importlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from collections import OrderedDict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

DONO = "cache_urls"
# O que só o dono toca (U09) e o que os outros pedem a ele.
ESTRUTURAS = ("_raw_cache", "_final_cache", "_cache_lock", "_CACHE_LIMIT")
ACESSORES = ("_set_raw", "_get_raw", "_set_final", "_get_final", "_del_final", "_aparar")
CACHE = ESTRUTURAS + ACESSORES
CONSUMIDORES = ("utils/url_resolver.py", "utils/cache_links.py", "database_manutencao.py")
# Medido com as dependências reais (import isolado executado) em 7d357074:
# estes módulos carregavam o pacote plataformas SÓ pelo globals. O
# heartbeat_sessao também, mas ele não importa sob o falso do Telethon do
# harness (from telethon import functions); fica só na medição da MR.
SEM_PLATAFORMAS = ("globals", "pipeline.completude",
                   "pipeline.deduplicacao", "pipeline.deduplicacao_claim",
                   "pipeline.esquecimento", "pipeline.exclusao",
                   "pipeline.publicacao_estado", "pipeline.reinjecao", "pipeline.sucessao")
LIMITE_7D357074 = 5000
ESPERA_LOCK_S = 0.5
ESPERA_PODA_S = 10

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


# ── analisador de imports e referências (mesma regra do H03 da S5) ──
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


def _referencias_dos_caches(rel: str) -> list:
    """(linha, módulo de onde vem, nome) de todo uso dos nomes de CACHE em
    `rel`: `from m import nome` (também dentro de função), `x.nome` com x
    ligado a um módulo, `getattr(x, "nome")` e `import_module("m").nome`."""
    arvore = ast.parse(ler_fonte(rel))
    nomes, importadores = _nomes_de_modulo(arvore)
    out = []
    for n in ast.walk(arvore):
        if isinstance(n, ast.ImportFrom) and not n.level:
            out += [(n.lineno, n.module or "", a.name) for a in n.names if a.name in CACHE]
        elif isinstance(n, ast.Attribute) and n.attr in CACHE:
            if isinstance(n.value, ast.Name) and n.value.id in nomes:
                out.append((n.lineno, nomes[n.value.id], n.attr))
            else:
                m = _modulo_importado(n.value, importadores)
                if m:
                    out.append((n.lineno, m, n.attr))
        elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "getattr"
              and len(n.args) >= 2 and _texto(n.args[1]) in CACHE):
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


def _eh_plataformas(modulo: str) -> bool:
    return modulo == "plataformas" or modulo.startswith("plataformas.")


def _importa_sozinho(modulo: str) -> tuple:
    """Importa SÓ `modulo` num processo novo, no ambiente da suíte, e
    registra todo import do pacote plataformas que o CÓDIGO DO PROJETO
    executar no caminho (`import`, `from`, importlib). Devolve (rc,
    carregou o módulo, quem importou plataformas | None, módulos
    plataformas* carregados, stderr)."""
    cod = (
        "import builtins, importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "import _harness_e5; _harness_e5.preparar()\n"
        "quem = set()\n"
        "def _plat(nome):\n"
        "    return nome == 'plataformas' or nome.startswith('plataformas.')\n"
        "_imp = builtins.__import__\n"
        "def _rastreia(nome, glob=None, loc=None, fromlist=(), level=0):\n"
        "    if level == 0 and _plat(nome):\n"
        "        quem.add((glob or {}).get('__name__', '?'))\n"
        "    return _imp(nome, glob, loc, fromlist, level)\n"
        "builtins.__import__ = _rastreia\n"
        "_im = importlib.import_module\n"
        "def _rastreia_im(nome, package=None):\n"
        "    if _plat(nome):\n"
        "        quem.add(sys._getframe(1).f_globals.get('__name__', '?'))\n"
        "    return _im(nome, package)\n"
        "importlib.import_module = _rastreia_im\n"
        "antes = set(sys.modules)\n"
        "_im(sys.argv[2])\n"
        "novos = set(sys.modules) - antes\n"
        "print(json.dumps({'novo': sys.argv[2] in novos, 'quem': sorted(quem),\n"
        "                  'carregados': sorted(m for m in novos if _plat(m))}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_cache_urls_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo],
                           capture_output=True, text=True, timeout=120, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    if estado is None:
        return p.returncode, False, None, None, p.stderr[-400:]
    return p.returncode, estado["novo"], estado["quem"], estado["carregados"], p.stderr[-400:]


def _consumidores():
    """(url_resolver, cache_links, database_manutencao, dono). O dono é o
    módulo que define o acessor que url_resolver liga: globals em
    7d357074, cache_urls depois da S6. Levanta se algum não importa."""
    from utils import url_resolver, cache_links
    import database_manutencao
    dono = sys.modules[url_resolver._get_raw.__module__]
    return url_resolver, cache_links, database_manutencao, dono


def _limpar(dono) -> None:
    # Com prazo: um lock do dono preso (trava) vira falha explícita, não um
    # processo parado — TIMEOUT nunca conta como detecção.
    if not dono._cache_lock.acquire(timeout=ESPERA_PODA_S):
        raise RuntimeError(f"lock do dono preso há {ESPERA_PODA_S}s (trava)")
    try:
        dono._raw_cache.clear()
        dono._final_cache.clear()
    finally:
        dono._cache_lock.release()


def _no_prazo(funcao) -> bool:
    """Roda `funcao` numa thread daemon e espera até ESPERA_PODA_S: devolve
    se terminou. Uma trava vira falha explícita em segundos."""
    t = threading.Thread(target=funcao, daemon=True, name="no_prazo")
    t.start()
    t.join(ESPERA_PODA_S)
    return not t.is_alive()


def _afiliacao(i):
    from plataformas.contrato import Afiliacao
    return Afiliacao(publicada=f"https://nosso.exemplo/{i}", canonica=f"https://loja.exemplo/p/{i}")


def test_U01_globals_sem_caches_e_sem_plataformas(r):
    plat = sorted({(ln, m) for ln, m in _modulos_importados("globals.py") if _eh_plataformas(m)})
    definidos = sorted(_definicoes_de_topo("globals.py") & set(CACHE))
    r.check(not plat and not definidos, "U01.globals_sem_caches_e_sem_plataformas",
            f"globals importa {plat}; define {definidos}")


def test_U02_um_dono_dos_caches(r):
    donos = sorted(rel for rel in _arquivos_da_producao() if set(CACHE) & _definicoes_de_topo(rel))
    r.check(donos == [f"{DONO}.py"], "U02.um_dono_dos_caches",
            f"definem nomes dos caches: {donos} (esperado {[DONO + '.py']})")


def test_U03_caches_vem_do_cache_urls(r):
    do_globals = []
    for rel in _arquivos_da_producao() + _arquivos_de_diagnostico():
        if rel == f"{DONO}.py":
            continue
        do_globals += [f"{rel}:{ln} {m}.{nome}" for ln, m, nome in _referencias_dos_caches(rel)
                       if m != DONO]
    r.check(not do_globals, "U03.nada_vem_de_outro_modulo",
            f"usos dos caches que não vêm do {DONO}: {do_globals}")
    pedem = {}
    for rel in CONSUMIDORES:
        refs = _referencias_dos_caches(rel)
        pedem[rel] = sorted({m for _, m, _ in refs})
    r.check(all(v == [DONO] for v in pedem.values()), "U03.consumidores_pedem_ao_cache_urls",
            f"de onde cada consumidor pede: {pedem}")


def test_U04_importados_sozinhos(r):
    for modulo in SEM_PLATAFORMAS:
        rc, novo, quem, carregados, err = _importa_sozinho(modulo)
        r.check(novo and quem == [] and carregados == [], f"U04.{_curto(modulo)}_sem_plataformas",
                f"rc={rc} carregou={novo} importaram plataformas: {quem} carregados: {carregados} {err}")


def _guardado(r, nome: str, bloco) -> None:
    """Roda `bloco()`; exceção vira falha NA checagem `nome` (o runner
    descartaria as checagens já feitas se ela subisse)."""
    try:
        bloco()
    except Exception as e:                                   # noqa: BLE001
        r.check(False, nome, f"exceção: {type(e).__name__}: {e}")


def test_U05_caches_preservados(r):
    try:
        url_resolver, cache_links, _manut, dono = _consumidores()
    except Exception as e:                                   # noqa: BLE001
        r.check(False, "U05.mesmos_objetos", f"consumidores não importam: {type(e).__name__}: {e}")
        return
    from utils.urls import _cache_key

    def objetos():
        ligados = {"url_resolver._get_raw": url_resolver._get_raw is dono._get_raw,
                   "url_resolver._set_raw": url_resolver._set_raw is dono._set_raw,
                   "cache_links._get_final": cache_links._get_final is dono._get_final,
                   "cache_links._set_final": cache_links._set_final is dono._set_final,
                   "cache_links._del_final": cache_links._del_final is dono._del_final}
        tipos = (type(dono._raw_cache) is OrderedDict, type(dono._final_cache) is OrderedDict,
                 type(dono._cache_lock) is type(threading.Lock()))
        r.check(all(ligados.values()) and all(tipos), "U05.mesmos_objetos",
                f"dono={dono.__name__} ligados={ligados} tipos={tipos}")
        r.check(dono._CACHE_LIMIT == LIMITE_7D357074, "U05.limite", f"{dono._CACHE_LIMIT}")

    def chave_e_remocao():
        # chave canônica: host em minúsculas, sem barra final, sem rastreamento
        a = "https://Exemplo.com.br/p/1/?utm_source=x&a=1"
        b = "https://exemplo.com.br/p/1?a=1&utm_medium=y"
        _limpar(dono)
        dono._set_raw(a, "expandida")
        dono._set_final(a, _afiliacao(1))
        r.check(_cache_key(a) == _cache_key(b) and list(dono._raw_cache) == [_cache_key(a)]
                and dono._get_raw(b) == "expandida"
                and getattr(dono._get_final(b), "publicada", None) == "https://nosso.exemplo/1",
                "U05.chave_normalizada",
                f"chaves raw={list(dono._raw_cache)} final={list(dono._final_cache)}")
        dono._del_final(b)
        dono._del_final("https://nunca.gravada.exemplo/x")
        r.check(dono._get_final(a) is None and len(dono._final_cache) == 0
                and dono._get_raw(a) == "expandida", "U05.del_final",
                f"final={list(dono._final_cache)} raw={list(dono._raw_cache)}")

    def lru(gravar, ler, cache_de, valor, nome):
        # gravar leva ao fim; o excedente sai pelo mais antigo; ler não reordena
        _limpar(dono)
        url = [f"https://exemplo.com.br/item/{i}" for i in range(LIMITE_7D357074 + 3)]
        for i in range(LIMITE_7D357074):
            gravar(url[i], valor(i))
        cheio = len(cache_de())
        gravar(url[0], valor(0))                       # regravar: vai para o fim
        gravar(url[LIMITE_7D357074], valor(-1))        # excedente: sai o mais antigo (item 1)
        ler(url[2])                                    # ler: não salva o item 2
        gravar(url[LIMITE_7D357074 + 1], valor(-2))    # excedente: sai o item 2
        cache = cache_de()
        chaves = list(cache)
        r.check(cheio == LIMITE_7D357074 and len(chaves) == LIMITE_7D357074
                and _cache_key(url[1]) not in cache and _cache_key(url[2]) not in cache
                and chaves[0] == _cache_key(url[3])
                and chaves[-3:] == [_cache_key(url[0]), _cache_key(url[LIMITE_7D357074]),
                                    _cache_key(url[LIMITE_7D357074 + 1])],
                nome, f"cheio={cheio} tamanho={len(chaves)} primeiros={chaves[:2]} últimos={chaves[-3:]}")

    def lock(nome, chamada):
        comecou, terminou, erro = threading.Event(), threading.Event(), []

        def alvo():
            comecou.set()
            try:
                chamada()
            except Exception as e:                       # noqa: BLE001
                erro.append(f"{type(e).__name__}: {e}")
            terminou.set()
        dono._cache_lock.acquire()
        try:
            t = threading.Thread(target=alvo, daemon=True)
            t.start()
            comecou.wait(5)
            esperou = not terminou.wait(ESPERA_LOCK_S)
        finally:
            dono._cache_lock.release()
        acabou = terminou.wait(5)
        t.join(5)
        r.check(esperou and acabou and not erro, f"U05.lock_{nome}",
                f"esperou o lock={esperou} terminou depois={acabou} erro={erro}")

    _guardado(r, "U05.mesmos_objetos", objetos)
    _guardado(r, "U05.chave_normalizada", chave_e_remocao)
    _guardado(r, "U05.lru_raw", lambda: lru(dono._set_raw, dono._get_raw, lambda: dono._raw_cache,
                                            lambda i: f"v{i}", "U05.lru_raw"))
    _guardado(r, "U05.lru_final", lambda: lru(dono._set_final, dono._get_final,
                                              lambda: dono._final_cache, _afiliacao, "U05.lru_final"))
    _limpar(dono)
    u = "https://exemplo.com.br/lock"
    for nome, chamada in (("_set_raw", lambda: dono._set_raw(u, "v")),
                          ("_get_raw", lambda: dono._get_raw(u)),
                          ("_set_final", lambda: dono._set_final(u, _afiliacao(0))),
                          ("_get_final", lambda: dono._get_final(u)),
                          ("_del_final", lambda: dono._del_final(u))):
        _guardado(r, f"U05.lock_{nome}", lambda nome=nome, chamada=chamada: lock(nome, chamada))
    _limpar(dono)


def test_U06_db_limpar_apara_os_caches(r):
    try:
        _url_resolver, _cache_links, manutencao, dono = _consumidores()
        from database import _init_db
        _init_db()
    except Exception as e:                                   # noqa: BLE001
        r.check(False, "U06.db_limpar_apara_os_caches", f"preparo: {type(e).__name__}: {e}")
        return
    from utils.urls import _cache_key

    def apara():
        _limpar(dono)
        url = [f"https://exemplo.com.br/limpeza/{i}" for i in range(3001)]
        for i, u in enumerate(url):
            dono._set_raw(u, f"v{i}")
            dono._set_final(u, _afiliacao(i))
        terminou = _no_prazo(manutencao.db_limpar)
        esperado = [_cache_key(u) for u in url[1000:]]
        r.check(terminou and list(dono._raw_cache) == esperado and list(dono._final_cache) == esperado,
                "U06.db_limpar_apara_os_caches",
                f"terminou={terminou} raw={len(dono._raw_cache)} final={len(dono._final_cache)} "
                f"primeiro raw={next(iter(dono._raw_cache), None)}")
    _guardado(r, "U06.db_limpar_apara_os_caches", apara)
    _limpar(dono)


def test_U07_init_globals_nao_zera(r):
    try:
        _url_resolver, _cache_links, _manut, dono = _consumidores()
        import globals as g
    except Exception as e:                                   # noqa: BLE001
        r.check(False, "U07.init_globals_nao_zera", f"preparo: {type(e).__name__}: {e}")
        return
    u = "https://exemplo.com.br/vida"

    def vida():
        _limpar(dono)
        dono._set_raw(u, "expandida")
        dono._set_final(u, _afiliacao(7))
        g._init_globals()
        r.check(dono._get_raw(u) == "expandida" and dono._get_final(u) is not None,
                "U07.init_globals_nao_zera",
                f"raw={list(dono._raw_cache)} final={list(dono._final_cache)}")
    _guardado(r, "U07.init_globals_nao_zera", vida)
    _limpar(dono)


# ── U08: a poda é do dono e toma o lock dele ─────────────────────────
class _LockVigiado:
    """Um Lock de verdade que anota quem o pediu e quem o segura agora."""

    def __init__(self):
        self.real, self.dono, self.quem_pediu = threading.Lock(), None, set()

    def acquire(self, blocking=True, timeout=-1):
        self.quem_pediu.add(threading.get_ident())
        ok = self.real.acquire(blocking, timeout)
        if ok:
            self.dono = threading.get_ident()
        return ok

    def release(self):
        self.dono = None
        self.real.release()

    def locked(self):
        return self.real.locked()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *_):
        self.release()
        return False


class _CacheVigiado(OrderedDict):
    """OrderedDict que anota toda mutação feita sem segurar o lock vigiado."""

    def __init__(self, lock):
        self._lock, self.fora = lock, []
        super().__init__()

    def _anota(self, op):
        if self._lock.dono != threading.get_ident():
            self.fora.append(f"{op} na thread {threading.current_thread().name}")

    def __setitem__(self, k, v):
        self._anota("set")
        super().__setitem__(k, v)

    def __delitem__(self, k):
        self._anota("del")
        super().__delitem__(k)

    def pop(self, *a):
        self._anota("pop")
        return super().pop(*a)

    def popitem(self, last=True):
        self._anota("popitem")
        return super().popitem(last=last)

    def move_to_end(self, k, last=True):
        self._anota("move_to_end")
        super().move_to_end(k, last=last)

    def clear(self):
        self._anota("clear")
        super().clear()

    def update(self, *a, **kw):
        self._anota("update")
        super().update(*a, **kw)

    def setdefault(self, k, padrao=None):
        self._anota("setdefault")
        return super().setdefault(k, padrao)


def test_U08_a_poda_toma_o_lock_do_dono(r):
    try:
        _url_resolver, _cache_links, manutencao, dono = _consumidores()
        from database import _init_db
        _init_db()
    except Exception as e:                                   # noqa: BLE001
        r.check(False, "U08.poda_pede_o_lock_do_dono", f"preparo: {type(e).__name__}: {e}")
        return
    # O dono passa a ter, durante o teste, um lock e caches VIGIADOS (os
    # acessores e a poda leem os globais do módulo na hora da chamada). Um
    # lock novo: uma trava aqui não prende o lock real dos outros testes.
    originais = (dono._cache_lock, dono._raw_cache, dono._final_cache)
    lock = _LockVigiado()
    raw, final = _CacheVigiado(lock), _CacheVigiado(lock)
    dono._cache_lock, dono._raw_cache, dono._final_cache = lock, raw, final

    def poda_com_o_lock_de_outro():
        for i in range(3001):
            u = f"https://exemplo.com.br/poda/{i}"
            dono._set_raw(u, f"v{i}")
            dono._set_final(u, _afiliacao(i))
        lock.acquire()                    # outra thread segura o lock do dono
        try:
            t = threading.Thread(target=manutencao.db_limpar, daemon=True, name="poda")
            t.start()
            limite = time.monotonic() + ESPERA_PODA_S
            while t.is_alive() and t.ident not in lock.quem_pediu and time.monotonic() < limite:
                time.sleep(0.005)
            pediu = t.ident in lock.quem_pediu
            antes_de_soltar = (len(raw), len(final))
        finally:
            lock.release()
        t.join(ESPERA_PODA_S)
        terminou = not t.is_alive()
        fora = raw.fora + final.fora
        r.check(pediu, "U08.poda_pede_o_lock_do_dono",
                f"a thread da poda não pediu o lock do dono; com ele seguro por outra, "
                f"os caches ficaram {antes_de_soltar} (eram 3001/3001); terminou={terminou}")
        r.check(not fora, "U08.poda_toda_sob_o_lock",
                f"{len(fora)} mutações sem segurar o lock do dono: {fora[:3]}")
        r.check(terminou, "U08.poda_termina",
                f"a poda não terminou {ESPERA_PODA_S}s depois de o lock ser solto (trava?)")
    try:
        _guardado(r, "U08.poda_pede_o_lock_do_dono", poda_com_o_lock_de_outro)
    finally:
        dono._cache_lock, dono._raw_cache, dono._final_cache = originais


# ── U09: fora do dono, só os acessores ───────────────────────────────
def _toques_nas_estruturas(rel: str) -> list:
    """Todo toque nas ESTRUTURAS do dono em `rel`, em qualquer forma: o que
    _referencias_dos_caches resolve (from/import, alias, getattr,
    import_module), mais qualquer atributo com o nome delas, seja qual for a
    base, e o nome delas como texto inteiro (getattr, vars(), __dict__[...])."""
    achados = {f"{rel}:{ln} {m}.{nome}" for ln, m, nome in _referencias_dos_caches(rel)
               if nome in ESTRUTURAS}
    for n in ast.walk(ast.parse(ler_fonte(rel))):
        if isinstance(n, ast.Attribute) and n.attr in ESTRUTURAS:
            achados.add(f"{rel}:{n.lineno} .{n.attr}")
        elif isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value in ESTRUTURAS:
            achados.add(f"{rel}:{n.lineno} '{n.value}'")
    return sorted(achados)


def test_U09_fora_do_dono_so_os_acessores(r):
    tocam = []
    for rel in _arquivos_da_producao() + _arquivos_de_diagnostico():
        if rel != f"{DONO}.py":
            tocam += _toques_nas_estruturas(rel)
    r.check(not tocam, "U09.fora_do_dono_so_os_acessores",
            f"tocam as estruturas do {DONO} por fora dos acessores: {tocam}")


# ── U10: nada sob o lock do dono toma o lock de novo ─────────────────
def _eh_o_lock(no: ast.AST) -> bool:
    return isinstance(no, ast.Name) and no.id == "_cache_lock"


def _sob_o_lock(rel: str) -> tuple:
    """(blocos `with _cache_lock`, achados): dentro deles, chamada a função
    do próprio módulo (todas tomam o lock), `with _cache_lock` aninhado ou
    `_cache_lock.acquire()`."""
    arvore = ast.parse(ler_fonte(rel))
    proprias = {n.name for n in arvore.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    blocos, achados = 0, []
    for w in ast.walk(arvore):
        if not (isinstance(w, (ast.With, ast.AsyncWith)) and any(_eh_o_lock(i.context_expr) for i in w.items)):
            continue
        blocos += 1
        for corpo in w.body:
            for n in ast.walk(corpo):
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in proprias:
                    achados.append(f"{rel}:{n.lineno} chama {n.func.id}() com o lock tomado")
                elif isinstance(n, (ast.With, ast.AsyncWith)) and any(_eh_o_lock(i.context_expr) for i in n.items):
                    achados.append(f"{rel}:{n.lineno} toma o lock de novo (with)")
                elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                      and n.func.attr == "acquire" and _eh_o_lock(n.func.value)):
                    achados.append(f"{rel}:{n.lineno} toma o lock de novo (acquire)")
    return blocos, achados


def test_U10_nada_sob_o_lock_toma_o_lock(r):
    blocos, achados = _sob_o_lock(f"{DONO}.py")
    r.check(blocos > 0 and not achados, "U10.nada_sob_o_lock_toma_o_lock",
            f"blocos `with _cache_lock`={blocos}; {achados}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DOS CACHES DE URL · o estado do processo não guarda os caches"))
