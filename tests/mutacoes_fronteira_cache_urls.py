"""
Mutações da FRONTEIRA DOS CACHES DE URL (o estado do processo não guarda
os caches de URL nem conhece as plataformas): relatório reproduzível das
garantias de tests/test_fronteira_cache_urls.py.

Cada sabotagem quebra UMA garantia: globals não guarda os caches nem
importa o pacote plataformas (no topo, dentro de função ou por
importlib); os caches têm um dono só na produção (nem um consumidor
cria outro com o mesmo nome); nenhum uso dos caches vem do globals em
qualquer forma (`from`, `from` dentro de função, getattr, __import__),
também nos diagnósticos de testes_ml/, e os três consumidores pedem ao
cache_urls; importados sozinhos, o estado do processo e quem só chegava
às plataformas por ele não importam o pacote (direto, por importlib ou
pelo cache_urls); os caches são os de 7d357074 (mesmos objetos nos
consumidores, limite, chave canônica, LRU, ler sem reordenar, remoção,
o lock nos acessores); db_limpar apara os caches dos acessores; e
_init_globals não os zera. Frente C1: a poda é do dono e toma o lock dele
(sem o lock, pedindo e podando fora dele, travando num acessor), fora do
dono só os acessores (import, atributo, getattr com texto, diagnóstico) e
nada sob o lock toma o lock de novo. Cada uma roda
tests/test_fronteira_cache_urls.py, que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_cache_urls.py

Saída 0 = âncoras únicas, base verde e todas em GARANTIA; 1 = alguma
OUTRA_CHECAGEM, VIVA, TIMEOUT ou ERRO, ou âncora que não existe mais (ou
repete); 2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GL = "globals.py"
CU = "cache_urls.py"
UR = "utils/url_resolver.py"
CL = "utils/cache_links.py"
MN = "database_manutencao.py"
T = "tests/test_fronteira_cache_urls.py"
_LOG_GL = "from logger import log_db\n"
_CLI_GL = "    import cliente_http  # dentro da função: importar globals não carrega aiohttp\n"
_PEDE_UR = "from cache_urls import _get_raw, _set_raw\n"
_PEDE_CL = "from cache_urls import _del_final, _get_final, _set_final\n"
_PEDE_MN = "    from cache_urls import _aparar\n"
_CHAMA_PODA = "        _aparar()\n"
_PODA = "    with _cache_lock:\n        if len(_raw_cache) > 3000:\n"
_APARA_FINAL = ("        if len(_final_cache) > 3000:\n"
                "            for k in list(_final_cache.keys())[:1000]:\n"
                "                del _final_cache[k]\n")
_GRAVA_RAW = "    with _cache_lock:\n        _raw_cache[key] = valor\n        _raw_cache.move_to_end(key)\n"
_LE_RAW = "        return _raw_cache.get(_cache_key(url))\n"
_LE_FINAL = "    with _cache_lock:\n        return _final_cache.get(_cache_key(url))\n"
_PEDE_DIAG = "    sessao = await cliente_http._get_session()\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── U01: globals não guarda os caches nem conhece as plataformas
    (GL, _LOG_GL, _LOG_GL + "from plataformas.contrato import Afiliacao  # noqa: F401\n",
     T, ":: U01.globals_sem_caches_e_sem_plataformas ::", "globals volta a importar o contrato"),
    (GL, _LOG_GL, _LOG_GL + "\n_raw_cache = {}\n",
     T, ":: U01.globals_sem_caches_e_sem_plataformas ::", "globals volta a guardar um cache"),
    (GL, _CLI_GL, _CLI_GL + "    import plataformas  # noqa: F401\n",
     T, ":: U01.globals_sem_caches_e_sem_plataformas ::", "globals importa plataformas em função"),
    (GL, _LOG_GL, _LOG_GL + 'import importlib\n_CONTRATO = importlib.import_module("plataformas.contrato")\n',
     T, ":: U01.globals_sem_caches_e_sem_plataformas ::", "globals, importlib.import_module"),
    # ── U02: um dono
    (CL, _PEDE_CL, _PEDE_CL + "\n_final_cache: dict = {}\n",
     T, ":: U02.um_dono_dos_caches ::", "cache_links cria o próprio _final_cache"),
    (UR, _PEDE_UR, _PEDE_UR + "\n\ndef _get_raw(url):\n    return None\n",
     T, ":: U02.um_dono_dos_caches ::", "url_resolver redefine _get_raw"),
    # ── U03: nada vem do globals; os consumidores pedem ao cache_urls
    (UR, _PEDE_UR, "from globals import _get_raw, _set_raw\n",
     T, ":: U03.consumidores_pedem_ao_cache_urls ::", "url_resolver volta a pedir ao globals"),
    (CL, _PEDE_CL,
     'import globals as _g\n_get_final = getattr(_g, "_get_final")\n'
     "from cache_urls import _del_final, _set_final\n",
     T, ":: U03.nada_vem_de_outro_modulo ::", "cache_links pede ao globals (getattr)"),
    (MN, _PEDE_MN, "    from globals import _aparar\n",
     T, ":: U03.consumidores_pedem_ao_cache_urls ::", "db_limpar, `from globals` em função"),
    (MN, _PEDE_MN, '    _aparar = __import__("globals")._aparar\n',
     T, ":: U03.nada_vem_de_outro_modulo ::", "db_limpar pede ao globals (__import__)"),
    ("testes_ml/teste_ml_lista.py", _PEDE_DIAG, "    _ = g._raw_cache\n" + _PEDE_DIAG,
     T, ":: U03.nada_vem_de_outro_modulo ::", "diagnóstico lê o cache pelo globals"),
    # ── U04: importados sozinhos, sem o pacote plataformas
    (GL, _LOG_GL, _LOG_GL + "import cache_urls  # noqa: F401\n",
     T, ":: U04.globals_sem_plataformas ::", "globals importa o cache_urls no topo"),
    ("pipeline/exclusao.py", "import globals as g\nfrom logger import log_sys\n",
     "import globals as g\nfrom logger import log_sys\nfrom plataformas import registry  # noqa: F401\n",
     T, ":: U04.exclusao_sem_plataformas ::", "exclusao importa o registry"),
    ("pipeline/deduplicacao_claim.py", "import globals as g\n",
     "import globals as g\nimport cache_urls  # noqa: F401\n",
     T, ":: U04.deduplicacao_claim_sem_plataformas ::", "deduplicacao_claim importa o cache_urls"),
    ("pipeline/sucessao.py", "from logger import log_out\n",
     "from logger import log_out\nimport importlib\n"
     '_CONTRATO = importlib.import_module("plataformas.contrato")\n',
     T, ":: U04.sucessao_sem_plataformas ::", "sucessao, importlib.import_module"),
    # ── U05: os caches são os de 7d357074
    (UR, _PEDE_UR, _PEDE_UR + "_set_raw = (lambda f: (lambda url, valor: f(url, valor)))(_set_raw)\n",
     T, ":: U05.mesmos_objetos ::", "url_resolver liga um invólucro, não o acessor"),
    (CU, "_CACHE_LIMIT = 5000\n", "_CACHE_LIMIT = 4999\n",
     T, ":: U05.limite ::", "limite 5000 → 4999"),
    (CU, "        return _final_cache.get(_cache_key(url))\n", "        return _final_cache.get(url)\n",
     T, ":: U05.chave_normalizada ::", "_get_final sem a chave canônica"),
    (CU, "        _final_cache.pop(_cache_key(url), None)\n", "        _final_cache.get(_cache_key(url), None)\n",
     T, ":: U05.del_final ::", "_del_final não apaga"),
    (CU, _GRAVA_RAW, "    with _cache_lock:\n        _raw_cache[key] = valor\n",
     T, ":: U05.lru_raw ::", "_set_raw não leva ao fim"),
    (CU, _LE_RAW,
     "        k = _cache_key(url)\n        if k in _raw_cache:\n            _raw_cache.move_to_end(k)\n"
     "        return _raw_cache.get(k)\n",
     T, ":: U05.lru_raw ::", "_get_raw reordena"),
    (CU, "            _final_cache.popitem(last=False)\n", "            _final_cache.popitem(last=True)\n",
     T, ":: U05.lru_final ::", "_set_final descarta o mais novo"),
    (CU, _GRAVA_RAW, "    if True:\n        _raw_cache[key] = valor\n        _raw_cache.move_to_end(key)\n",
     T, ":: U05.lock__set_raw ::", "_set_raw sem o lock"),
    (CU, _LE_FINAL, "    if True:\n        return _final_cache.get(_cache_key(url))\n",
     T, ":: U05.lock__get_final ::", "_get_final sem o lock"),
    # ── U06: db_limpar apara os caches dos acessores (a poda mora no dono)
    (CU, _APARA_FINAL, "",
     T, ":: U06.db_limpar_apara_os_caches ::", "a poda deixa de aparar o _final_cache"),
    (CU, "        if len(_raw_cache) > 3000:\n", "        if len(_raw_cache) > 4000:\n",
     T, ":: U06.db_limpar_apara_os_caches ::", "a poda apara o _raw_cache acima de 4000"),
    (MN, _CHAMA_PODA, "",
     T, ":: U06.db_limpar_apara_os_caches ::", "db_limpar não chama a poda"),
    # ── U07: _init_globals não zera os caches
    (GL, _CLI_GL, _CLI_GL + "    import cache_urls\n    cache_urls._raw_cache.clear()\n",
     T, ":: U07.init_globals_nao_zera ::", "_init_globals zera o _raw_cache"),
    # ── U08 (C1): a poda é do dono e toma o lock dele
    (CU, _PODA, "    if True:\n        if len(_raw_cache) > 3000:\n",
     T, ":: U08.poda_pede_o_lock_do_dono ::", "a poda sem o lock"),
    (CU, _PODA, "    with _cache_lock:\n        pass\n    if True:\n        if len(_raw_cache) > 3000:\n",
     T, ":: U08.poda_toda_sob_o_lock ::", "a poda pede o lock e apara fora dele"),
    (CU, _PODA, '    with _cache_lock:\n        _get_raw("https://exemplo.com.br/trava")\n'
                "        if len(_raw_cache) > 3000:\n",
     T, ":: U08.poda_termina ::", "a poda chama um acessor com o lock tomado (trava)"),
    # ── U09 (C1): fora do dono, só os acessores
    (MN, _CHAMA_PODA, '        import cache_urls\n        log_db.debug(f"raw={len(cache_urls._raw_cache)}")\n'
                      + _CHAMA_PODA,
     T, ":: U09.fora_do_dono_so_os_acessores ::", "db_limpar lê o _raw_cache por fora do dono"),
    (CL, _PEDE_CL, _PEDE_CL + '_FINAL = getattr(__import__("cache_urls"), "_final_cache")\n',
     T, ":: U09.fora_do_dono_so_os_acessores ::", "cache_links pega o _final_cache (getattr com texto)"),
    ("testes_ml/teste_ml_lista.py", _PEDE_DIAG, "    import cache_urls\n    _ = cache_urls._raw_cache\n" + _PEDE_DIAG,
     T, ":: U09.fora_do_dono_so_os_acessores ::", "diagnóstico lê o _raw_cache do dono"),
    # ── U10 (C1): nada sob o lock do dono toma o lock de novo
    (CU, _PODA, '    with _cache_lock:\n        if False:\n            _del_final("https://exemplo.com.br/nunca")\n'
                "        if len(_raw_cache) > 3000:\n",
     T, ":: U10.nada_sob_o_lock_toma_o_lock ::", "um ramo da poda chama acessor sob o lock"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_cache_urls_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = executar(teste, tmp, env, 300)
            if e.desfecho != PASSA:
                print(f"BASE VERMELHA ({e.desfecho}) em {teste} — mutações não rodam: {e.resumo}")
                return 2
            print(f"BASE VERDE  {teste}  {e.resumo}")
        print()
        for arquivo, original, sabotagem, teste, marca, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = executar(teste, tmp, env, 300)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:52s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:150]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
