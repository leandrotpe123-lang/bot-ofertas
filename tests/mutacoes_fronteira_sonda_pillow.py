"""
Mutações da FRONTEIRA DA SONDA DO PILLOW (o config não carrega o Pillow;
a sonda mora no seu único consumidor, o main): relatório reproduzível das
garantias de tests/test_fronteira_sonda_pillow.py.

Cada sabotagem quebra UMA garantia: o config não importa o Pillow (no
topo, dentro de função ou por importlib) nem define a sonda; a sonda tem
um dono só na produção (nem outro módulo importa o Pillow, nem define
_PIL_OK); ninguém lê a sonda de outro módulo (`from`, getattr,
__import__), também nos diagnósticos de testes_ml/; importados sozinhos,
o config carrega só a biblioteca padrão, quem recebia o Pillow só pelo
config não o carrega, e a produção inteira importada não carrega o
Pillow, nem por import dinâmico que a leitura estática não vê, nem
deixando um módulo de fora; a sonda é a de ba97f714 (só ImportError vira OFF, `from PIL import
Image` e não `import PIL`, OK/OFF nos ramos certos); e o health check lê
a sonda como antes (a linha `PIL=`, uma ligação só no main, o main
importado vê True). Cada uma roda tests/test_fronteira_sonda_pillow.py,
que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_fronteira_sonda_pillow.py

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
CF = "config.py"
MA = "main.py"
T = "tests/test_fronteira_sonda_pillow.py"
_TOPO_CF = "import asyncio\n"
_SONDA_TRY = "    from PIL import Image  # noqa: F401\n    _PIL_OK = True\n"
_SONDA_EXC = "except ImportError:\n    _PIL_OK = False\n"
_DEPOIS_DA_SONDA = "    _PIL_OK = False\n\nfrom database import"
_PEDE_CF = "    GRUPOS_ORIGEM, GRUPO_DESTINO,\n)\n"
_LINHA_HC = "f\"PIL={'OK' if _PIL_OK else 'OFF'}\""
_PEDE_MN = "from pipeline.mensagem_normalizada import MensagemNormalizada\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── P01: o config não importa o Pillow nem define a sonda
    (CF, _TOPO_CF, _TOPO_CF + "\ntry:\n" + _SONDA_TRY + _SONDA_EXC,
     T, ":: P01.config_sem_pillow ::", "a sonda volta ao config"),
    (CF, _TOPO_CF, _TOPO_CF + "\n\ndef _pillow():\n    from PIL import Image\n    return Image\n",
     T, ":: P01.config_sem_pillow ::", "config importa o Pillow em função"),
    (CF, _TOPO_CF, _TOPO_CF + 'import importlib\n_IMG = importlib.import_module("PIL.Image")\n',
     T, ":: P01.config_sem_pillow ::", "config, importlib.import_module"),
    (CF, _TOPO_CF, _TOPO_CF + "_PIL_OK = True\n",
     T, ":: P01.config_sem_pillow ::", "config volta a definir _PIL_OK"),
    # ── P02: um dono da sonda na produção
    ("pipeline/montagem_imagem.py", "from __future__ import annotations\n\nimport asyncio\n",
     "from __future__ import annotations\n\nimport asyncio\nfrom PIL import Image  # noqa: F401\n",
     T, ":: P02.so_o_main_importa_o_pillow ::", "montagem_imagem importa o Pillow"),
    ("heartbeat_sessao.py", "from logger import log_sys\n", "from logger import log_sys\n\n_PIL_OK = False\n",
     T, ":: P02.so_o_main_define_a_sonda ::", "heartbeat_sessao define outra _PIL_OK"),
    # ── P03: ninguém lê a sonda de outro módulo
    (MA, _PEDE_CF, "    GRUPOS_ORIGEM, GRUPO_DESTINO,\n    _PIL_OK,\n)\n",
     T, ":: P03.sonda_nao_vem_de_outro_modulo ::", "main volta a pedir _PIL_OK ao config"),
    ("testes_ml/teste_ml_lista.py", "        import config\n",
     '        import config\n        _ = getattr(config, "_PIL_OK")\n',
     T, ":: P03.sonda_nao_vem_de_outro_modulo ::", "diagnóstico lê config._PIL_OK (getattr)"),
    ("web/redirect.py",
     'async def _handle_health(request: web.Request) -> web.Response:\n    return web.Response(text="OK")\n',
     'async def _handle_health(request: web.Request) -> web.Response:\n'
     '    return web.Response(text=f"OK {__import__(\'main\')._PIL_OK}")\n',
     T, ":: P03.sonda_nao_vem_de_outro_modulo ::", "redirect lê main._PIL_OK (__import__)"),
    # ── P04: importados sozinhos
    (CF, _TOPO_CF, _TOPO_CF + "import requests  # noqa: F401\n",
     T, ":: P04.config_folha_so_biblioteca_padrao ::", "config importa um pacote de terceiros"),
    (CF, _TOPO_CF, _TOPO_CF + "from logger import log_sys  # noqa: F401\n",
     T, ":: P04.config_folha_so_biblioteca_padrao ::", "config importa um módulo do projeto"),
    # âncora numa linha que o score tem com e sem a !37 (S3), que tira dele o `import config`
    ("pipeline/score.py", _PEDE_MN,
     '__import__("".join(["P", "IL"]))\n' + _PEDE_MN,
     T, ":: P04.score_sem_pillow ::", "score, __import__ com nome montado"),
    ("database.py", "from database_manutencao import db_limpar\n",
     "from database_manutencao import db_limpar\nimport importlib\n"
     '_IMG = importlib.import_module("PIL" + ".Image")\n',
     T, ":: P04.database_sem_pillow ::", "database, importlib com nome montado"),
    ("web/redirect.py", "from logger import log_sys\n",
     'from logger import log_sys\n__import__("".join(["P", "IL"]))\n',
     T, ":: P04.producao_sem_pillow ::", "redirect (fora da amostra), nome montado"),
    ("web/redirect.py", "from logger import log_sys\n",
     "from logger import log_sys\nimport modulo_que_nao_existe_s7  # noqa: F401\n",
     T, ":: P04.producao_sem_pillow ::", "um módulo deixa de importar (cobertura)"),
    # ── P05: a sonda é a de ba97f714
    (MA, _SONDA_EXC, "except Exception:\n    _PIL_OK = False\n",
     T, ":: P05.outro_erro_nao_e_engolido ::", "except Exception engole qualquer erro"),
    (MA, _SONDA_TRY, "    import PIL  # noqa: F401\n    _PIL_OK = True\n",
     T, ":: P05.sem_pil_image_off ::", "import PIL em vez de from PIL import Image"),
    (MA, _SONDA_TRY + _SONDA_EXC,
     "    from PIL import Image  # noqa: F401\n    _PIL_OK = False\nexcept ImportError:\n    _PIL_OK = True\n",
     T, ":: P05.com_pillow_ok ::", "OK/OFF invertidos"),
    (MA, _SONDA_EXC, "except ImportError:\n    _PIL_OK = True\n",
     T, ":: P05.sem_pacote_off ::", "sem o Pillow a sonda diz OK"),
    # ── P06: o health check lê a sonda como antes
    (MA, _LINHA_HC, "f\"PIL={'OK' if True else 'OFF'}\"",
     T, ":: P06.linha_do_health_check ::", "a linha do health check ignora a sonda"),
    (MA, _DEPOIS_DA_SONDA, "    _PIL_OK = False\n_PIL_OK = True\n\nfrom database import",
     T, ":: P06.uma_ligacao_no_main ::", "main religa _PIL_OK no topo"),
    (MA, "        await asyncio.sleep(300)\n", "        await asyncio.sleep(300)\n        _PIL_OK = True\n",
     T, ":: P06.uma_ligacao_no_main ::", "_health_check sombreia _PIL_OK"),
    (MA, _DEPOIS_DA_SONDA, "    _PIL_OK = False\ndel _PIL_OK\n\nfrom database import",
     T, ":: P06.main_importado_ve_ok ::", "main apaga _PIL_OK depois da sonda"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_fronteira_sonda_pillow_") as tmp:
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
