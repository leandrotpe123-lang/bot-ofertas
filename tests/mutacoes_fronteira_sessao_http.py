"""
Mutações da FRONTEIRA DA SESSÃO HTTP (o estado do processo não faz HTTP):
relatório reproduzível das garantias de tests/test_fronteira_sessao_http.py.

Cada sabotagem quebra UMA garantia: globals não importa aiohttp nem
define a sessão; a sessão comum tem um dono só na produção (nem uma
plataforma nem um consumidor criam outra com o mesmo nome); todo uso da
sessão vem do cliente_http em qualquer forma (atributo, alias, getattr,
__import__, `from ... import` dentro de função), também nos diagnósticos
manuais de testes_ml/ (e a checagem deles não passa no vazio); importados sozinhos, o
estado do processo e quem só chegava ao aiohttp por ele não importam
aiohttp (import no topo, `from aiohttp import`, importlib, ou pelo
cliente_http); a sessão tem a configuração de 7cfb5de, é singleton e é
recriada depois de fechada; _init_globals recria o lock a cada chamada;
e quem é fechado em main._encerrar é a sessão que se pede. Cada uma roda
tests/test_fronteira_sessao_http.py, que tem de falhar NA CHECAGEM
DECLARADA.

Fora de propósito: tirar o lock de _get_session é mutação EQUIVALENTE
neste teste (o falso do aiohttp não cede o laço entre a checagem e a
criação, então a corrida não se materializa sem rede); o lock é
preservado byte a byte do 7cfb5de e a recriação dele é o H06.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_sessao_http.py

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
CH = "cliente_http.py"
CU = "pipeline/curadoria.py"
T = "tests/test_fronteira_sessao_http.py"
_TYPING_GL = "from typing import Dict, Optional\n"
_PEDE = "    sessao = await cliente_http._get_session()\n"
_PEDE_DIAG = _PEDE
_FECHA = "            await cliente_http._http_session.close()\n"
_GUARDA = "        if _http_session is None or _http_session.closed:\n"
_RECRIA = "    cliente_http._session_lock = asyncio.Lock()\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── globals não faz HTTP
    (GL, _TYPING_GL, _TYPING_GL + "\nimport aiohttp  # noqa: F401\n",
     T, ":: H01.globals_nao_faz_http ::", "globals volta a importar aiohttp"),
    (GL, _TYPING_GL, _TYPING_GL + "\n_http_session = None\n",
     T, ":: H01.globals_nao_faz_http ::", "globals volta a guardar a sessão"),
    # ── um dono só da sessão comum
    ("plataformas/amazon.py", "_sessao_amz: Optional[aiohttp.ClientSession] = None\n",
     "_sessao_amz: Optional[aiohttp.ClientSession] = None\n"
     "_http_session: Optional[aiohttp.ClientSession] = None\n",
     T, ":: H02.um_dono_da_sessao ::", "uma plataforma cria outra sessão comum"),
    (CU, "import cliente_http\n",
     "import cliente_http\n\n\n"
     "async def _get_session():\n"
     "    return await cliente_http._get_session()\n\n\n",
     T, ":: H02.um_dono_da_sessao ::", "um consumidor define o próprio _get_session"),
    # ── todo uso da sessão vem do cliente_http, em qualquer forma
    (CU, _PEDE, "    sessao = await g._get_session()\n",
     T, ":: H03.sessao_vem_do_cliente_http ::", "curadoria pede ao globals (atributo)"),
    (CU, _PEDE, "    import globals as estado\n    sessao = await estado._get_session()\n",
     T, ":: H03.sessao_vem_do_cliente_http ::", "curadoria pede ao globals (alias em função)"),
    (CU, _PEDE, '    sessao = await getattr(g, "_get_session")()\n',
     T, ":: H03.sessao_vem_do_cliente_http ::", "curadoria pede ao globals (getattr)"),
    (CU, _PEDE, '    sessao = await __import__("globals")._get_session()\n',
     T, ":: H03.sessao_vem_do_cliente_http ::", "curadoria pede ao globals (__import__)"),
    ("pipeline/normalizacao_links.py", "from cliente_http import _get_session\n",
     "from cliente_http import _get_session\n\n\n"
     "def _sessao_do_estado():\n"
     "    from globals import _get_session as antiga\n"
     "    return antiga\n\n\n",
     T, ":: H03.sessao_vem_do_cliente_http ::", "normalizacao_links, `from globals` em função"),
    ("pipeline/esquecimento.py", "from pipeline.deduplicacao_claim import _liberar\n",
     "from pipeline.deduplicacao_claim import _liberar\n\n\n"
     "def _sessao_aberta():\n"
     '    return getattr(g, "_http_session", None)\n\n\n',
     T, ":: H03.sessao_vem_do_cliente_http ::", "outro módulo lê a sessão do globals"),
    ("testes_ml/sonda_canonica.py", "    sessao_http = await cliente_http._get_session()\n",
     "    sessao_http = await g._get_session()\n",
     T, ":: H03.diagnosticos_usam_o_cliente_http ::", "diagnóstico volta a pedir ao globals"),
    ("testes_ml/teste_ml_lista.py", _PEDE_DIAG,
     '    sessao = await getattr(g, "_get_session")()\n',
     T, ":: H03.diagnosticos_usam_o_cliente_http ::", "diagnóstico pede ao globals (getattr)"),
    ("testes_ml/teste_ml_container.py", _PEDE_DIAG, "    sessao = None\n",
     T, ":: H03.diagnosticos_usam_o_cliente_http ::", "a checagem dos diagnósticos não passa no vazio"),
    # ── importados sozinhos, sem aiohttp
    (GL, "from plataformas.contrato import Afiliacao\n",
     "from plataformas.contrato import Afiliacao\nimport cliente_http  # noqa: F401\n",
     T, ":: H04.globals_sem_aiohttp ::", "globals importa o cliente_http no topo"),
    ("pipeline/deduplicacao_claim.py", "import globals as g\n",
     "import globals as g\nimport cliente_http  # noqa: F401\n",
     T, ":: H04.deduplicacao_claim_sem_aiohttp ::", "deduplicacao_claim importa o cliente_http"),
    ("pipeline/exclusao.py", "import globals as g\nfrom logger import log_sys\n",
     "import globals as g\nfrom logger import log_sys\nimport aiohttp  # noqa: F401\n",
     T, ":: H04.exclusao_sem_aiohttp ::", "exclusao importa aiohttp"),
    ("pipeline/sucessao.py", "from logger import log_out\n",
     "from logger import log_out\nfrom aiohttp import ClientError  # noqa: F401\n",
     T, ":: H04.sucessao_sem_aiohttp ::", "sucessao, `from aiohttp import`"),
    ("pipeline/completude.py", "from typing import Callable, Dict, Optional, Set\n",
     "from typing import Callable, Dict, Optional, Set\n"
     "import importlib\n"
     '_HTTP = importlib.import_module("aiohttp")\n',
     T, ":: H04.completude_sem_aiohttp ::", "completude, importlib.import_module"),
    ("utils/cache_links.py", "from logger import log_nrm\n",
     "from logger import log_nrm\nimport aiohttp  # noqa: F401\n",
     T, ":: H04.cache_links_sem_aiohttp ::", "utils.cache_links importa aiohttp"),
    # ── a sessão de 7cfb5de
    (CH, "limit=50", "limit=20",
     T, ":: H05.configuracao_da_sessao ::", "o conector não muda (limit)"),
    (CH, "total=40, connect=8", "total=30, connect=8",
     T, ":: H05.configuracao_da_sessao ::", "os timeouts não mudam"),
    (CH, 'headers={"User-Agent": random.choice(config.USER_AGENTS)},',
     'headers={"User-Agent": "bot-ofertas"},',
     T, ":: H05.configuracao_da_sessao ::", "o User-Agent vem da lista do config"),
    (CH, 'headers={"User-Agent": random.choice(config.USER_AGENTS)},',
     'headers={"User-Agent": random.choice(config.USER_AGENTS)},\n'
     "                    raise_for_status=True,",
     T, ":: H05.configuracao_da_sessao ::", "a sessão não ganha parâmetro"),
    (CH, _GUARDA, "        if True:\n",
     T, ":: H05.singleton ::", "uma sessão só enquanto aberta"),
    (CH, _GUARDA, "        if _http_session is None:\n",
     T, ":: H05.recria_depois_de_fechada ::", "fechada, a próxima chamada recria"),
    # ── _init_globals recria o lock
    (GL, _RECRIA, "",
     T, ":: H06.init_recria_o_lock ::", "_init_globals deixa de recriar o lock"),
    (GL, _RECRIA, "    cliente_http._session_lock = cliente_http._session_lock or asyncio.Lock()\n",
     T, ":: H06.init_recria_o_lock ::", "_init_globals só cria se não existe"),
    # ── quem é fechado é quem se pede
    ("main.py", _FECHA, "            pass\n",
     T, ":: H07.quem_cria_e_quem_fecha ::", "main._encerrar deixa de fechar a sessão"),
    ("main.py", _FECHA, "            await g._http_session.close()\n",
     T, ":: H07.quem_cria_e_quem_fecha ::", "main._encerrar fecha a de outro módulo"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_sessao_http_") as tmp:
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
