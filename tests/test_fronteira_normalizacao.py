"""
FRONTEIRA DA NORMALIZAÇÃO — o orquestrador é o único cliente da etapa.

A etapa de normalização (pipeline/normalizacao.py) transforma a mensagem
bruta: limpa o texto, resolve e afilia links, encurta URLs. As camadas
seguintes só leem o resultado, cujo formato é o contrato
pipeline/mensagem_normalizada.py (frente S2, !35).

O problema que esta frente resolve (reprodução na main 70adf2a): depois da
S2, identidade_oferta e publicacao (núcleo, CLAUDE.md §5) ainda importavam
a classe pela etapa, só para anotações que nunca são avaliadas (os dois
módulos têm `from __future__ import annotations`). Por isso importar a
identidade da oferta — e, por ela, o enriquecimento e a deduplicação —
carregava a etapa inteira: resolução e afiliação de links, encurtador,
cache de links no banco, BeautifulSoup, plataformas, globals, a ingestão
com os tipos do Telethon. A etapa tinha três importadores na produção.

  F01  na produção, só pipeline/orchestrator_pipeline.py importa a etapa,
       em qualquer forma (from/import, `from pipeline import`, relativo,
       importlib, dentro de função)
  F02  identidade_oferta e publicacao importam a classe do contrato, o
       MESMO objeto, e as anotações delas continuam resolvendo para ele
  F03  importados sozinhos, identidade_oferta, enriquecimento,
       deduplicacao e publicacao não carregam a transformação (normalizacao,
       resolução/afiliação/encurtamento de links, cache de links, bs4)
  F04  identidade_oferta, enriquecimento e deduplicacao também não carregam
       a leitura da fonte (ingestão, normalizacao_texto,
       normalizacao_identidade)
  F05  identidade_oferta e enriquecimento importam sem Telethon, aiohttp,
       BeautifulSoup, requests e Playwright, e sem plataformas e globals
  F06  o processo da produção (import main) continua carregando a etapa no
       boot, pelo orquestrador, com o mesmo `normalizar`

Na main 70adf2a falham F01, F02.*_usa_o_contrato, F03, F04 e F05 (a
necessidade). F02.mesmo_objeto_no_nucleo, F02.anotacoes_do_nucleo_resolvem
e F06 valem nas duas: são a preservação (o comportamento não muda).
"""
import ast
import inspect
import json
import os
import subprocess
import sys
import tempfile
import typing

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

from pipeline import identidade_oferta, mensagem_normalizada, normalizacao, publicacao  # noqa: E402

ETAPA = "pipeline.normalizacao"
CLIENTE_UNICO = {"pipeline/orchestrator_pipeline.py"}
NUCLEO = {"identidade_oferta": "pipeline/identidade_oferta.py",
          "publicacao": "pipeline/publicacao.py"}

# A transformação e o que só ela arrasta.
TRANSFORMACAO = ("pipeline.normalizacao", "pipeline.normalizacao_links", "utils.url_resolver",
                 "utils.cache_links", "utils.encurtador", "utils.links_curtos",
                 "utils.uma_por_vez", "bs4")
# A leitura da mensagem da fonte. publicacao ainda chega nela por outro
# caminho (publicacao_aplicadores → ingestao.chave_midia; montagem), fora
# desta frente — por isso não está em F04.
LEITURA_DA_FONTE = ("pipeline.ingestao", "pipeline.normalizacao_texto",
                    "pipeline.normalizacao_identidade")
BIBLIOTECAS_DE_IO = ("telethon", "aiohttp", "bs4", "requests", "playwright")
SEM_IO = ("plataformas", "globals")

DEPOIS_DA_ETAPA = ("pipeline.identidade_oferta", "pipeline.enriquecimento",
                   "pipeline.deduplicacao", "pipeline.publicacao")
SEM_LEITURA = ("pipeline.identidade_oferta", "pipeline.enriquecimento", "pipeline.deduplicacao")
PUROS_DE_REDE = ("pipeline.identidade_oferta", "pipeline.enriquecimento")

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


def _pacote_de(rel: str) -> str:
    return ".".join(rel.split("/")[:-1])


def _importa_a_etapa(rel: str) -> list:
    """Linhas de `rel` que importam a etapa, em qualquer forma e em
    qualquer lugar do arquivo (topo, função, classe)."""
    linhas = []
    pacote = _pacote_de(rel)
    for n in ast.walk(ast.parse(ler_fonte(rel))):
        if isinstance(n, ast.Import):
            if any(a.name == ETAPA or a.name.startswith(ETAPA + ".") for a in n.names):
                linhas.append(n.lineno)
        elif isinstance(n, ast.ImportFrom):
            if n.level:
                base = pacote.split(".") if pacote else []
                base = base[:len(base) - (n.level - 1)] if n.level > 1 else base
                modulo = ".".join(base + ([n.module] if n.module else []))
            else:
                modulo = n.module or ""
            if modulo == ETAPA or modulo.startswith(ETAPA + "."):
                linhas.append(n.lineno)
            elif modulo == "pipeline" and any(a.name == "normalizacao" for a in n.names):
                linhas.append(n.lineno)
        elif isinstance(n, ast.Call):
            alvo = n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")
            if alvo in ("import_module", "__import__") and any(
                    isinstance(a, ast.Constant) and a.value == ETAPA for a in n.args):
                linhas.append(n.lineno)
    return linhas


def _importa_sozinho(modulo: str, bloquear=()) -> tuple:
    """Importa SÓ `modulo` num processo novo. Sem `bloquear`: no ambiente da
    suíte (stubs do harness para o que não estiver instalado). Com
    `bloquear`: sem stubs, e importar essas bibliotecas vira ImportError.
    Devolve (rc, módulos novos | None, stderr)."""
    cod = (
        "import importlib, json, sys\n"
        "raiz = sys.argv[1]\n"
        "sys.path.insert(0, raiz); sys.path.insert(0, raiz + '/tests')\n"
        "bloq = set(json.loads(sys.argv[3]))\n"
        "class _Bloqueio:\n"
        "    def find_spec(self, nome, path=None, alvo=None):\n"
        "        if nome.split('.')[0] in bloq:\n"
        "            raise ImportError('bloqueado no teste: ' + nome)\n"
        "        return None\n"
        "if bloq:\n"
        "    sys.meta_path.insert(0, _Bloqueio())\n"
        "else:\n"
        "    import _harness_e5; _harness_e5.preparar()\n"
        "antes = set(sys.modules)\n"
        "importlib.import_module(sys.argv[2])\n"
        "print(json.dumps(sorted(set(sys.modules) - antes)))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_norm_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo, json.dumps(list(bloquear))],
                           capture_output=True, text=True, timeout=120, env=env, cwd=tmp)
    novos = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    return p.returncode, novos, p.stderr[-400:]


def _carregados(novos, proibidos) -> list:
    """Quais dos `proibidos` vieram junto (o pacote, não cada submódulo)."""
    return sorted({x for x in proibidos for m in (novos or [])
                   if m == x or m.startswith(x + ".")})


def test_F01_so_o_orquestrador_importa_a_etapa(r):
    importadores = {rel for rel in _arquivos_da_producao() if _importa_a_etapa(rel)}
    r.check(importadores == CLIENTE_UNICO, "F01.so_o_orquestrador_importa_a_etapa",
            f"importam {ETAPA}: {sorted(importadores)}")


def test_F02_nucleo_usa_o_contrato(r):
    for nome, rel in NUCLEO.items():
        do_contrato = [n.lineno for n in ast.walk(ast.parse(ler_fonte(rel)))
                       if isinstance(n, ast.ImportFrom) and n.module == "pipeline.mensagem_normalizada"
                       and "MensagemNormalizada" in [a.name for a in n.names]]
        pela_etapa = _importa_a_etapa(rel)
        r.check(len(do_contrato) == 1 and not pela_etapa, f"F02.{nome}_usa_o_contrato",
                f"do contrato: {do_contrato}; pela etapa: {pela_etapa}")
    contrato = mensagem_normalizada.MensagemNormalizada
    # getattr: um nome ausente é falha DESTA checagem, não exceção que
    # aborta as seguintes.
    vistos = {m.__name__: getattr(m, "MensagemNormalizada", None)
              for m in (identidade_oferta, publicacao, normalizacao)}
    r.check(all(v is contrato for v in vistos.values()), "F02.mesmo_objeto_no_nucleo",
            str(vistos))
    # As anotações são texto (from __future__ import annotations): só são
    # avaliadas por quem pede (typing.get_type_hints). O import fica porque
    # é ele que dá sentido ao nome; tirá-lo como "não usado" quebra isto.
    resolvidas, falhas = [], []
    for mod in (identidade_oferta, publicacao):
        for nome, f in inspect.getmembers(mod, inspect.isfunction):
            if f.__module__ != mod.__name__:
                continue
            if "MensagemNormalizada" not in " ".join(map(str, f.__annotations__.values())):
                continue
            try:
                dicas = typing.get_type_hints(f)
            except Exception as e:  # noqa: BLE001 — o defeito vira o detalhe da checagem
                falhas.append(f"{mod.__name__}.{nome}: {type(e).__name__}: {e}")
                continue
            if any(contrato is v or contrato in typing.get_args(v) for v in dicas.values()):
                resolvidas.append(f"{_curto(mod.__name__)}.{nome}")
            else:
                falhas.append(f"{mod.__name__}.{nome}: não resolve para o contrato")
    por_modulo = {m: sum(1 for x in resolvidas if x.startswith(m + ".")) for m in NUCLEO}
    r.check(not falhas and por_modulo == {"identidade_oferta": 4, "publicacao": 4},
            "F02.anotacoes_do_nucleo_resolvem", f"resolvidas={por_modulo} falhas={falhas}")


def test_F03_depois_da_etapa_sem_a_transformacao(r):
    for modulo in DEPOIS_DA_ETAPA:
        rc, novos, err = _importa_sozinho(modulo)
        ruins = _carregados(novos, TRANSFORMACAO)
        r.check(novos is not None and modulo in novos and not ruins,
                f"F03.{_curto(modulo)}_sem_a_transformacao", f"rc={rc} carregou={ruins} {err}")


def test_F04_sem_a_leitura_da_fonte(r):
    for modulo in SEM_LEITURA:
        rc, novos, err = _importa_sozinho(modulo)
        ruins = _carregados(novos, LEITURA_DA_FONTE)
        r.check(novos is not None and modulo in novos and not ruins,
                f"F04.{_curto(modulo)}_sem_a_leitura_da_fonte", f"rc={rc} carregou={ruins} {err}")


def test_F05_identidade_sem_telegram_e_http(r):
    for modulo in PUROS_DE_REDE:
        rc, novos, err = _importa_sozinho(modulo, bloquear=BIBLIOTECAS_DE_IO)
        ruins = _carregados(novos, BIBLIOTECAS_DE_IO + SEM_IO + TRANSFORMACAO + LEITURA_DA_FONTE)
        r.check(novos is not None and modulo in novos and not ruins,
                f"F05.{_curto(modulo)}_sem_telegram_e_http", f"rc={rc} carregou={ruins} {err}")


def test_F06_producao_carrega_a_etapa_no_boot(r):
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
        "antes = set(sys.modules)\n"
        "importlib.import_module('main')\n"
        "novos = set(sys.modules) - antes\n"
        "op = sys.modules.get('pipeline.orchestrator_pipeline')\n"
        "nz = sys.modules.get('pipeline.normalizacao')\n"
        "print(json.dumps({'etapa': 'pipeline.normalizacao' in novos,\n"
        "                  'orquestrador': 'pipeline.orchestrator_pipeline' in novos,\n"
        "                  'mesmo_normalizar': bool(op and nz and op.normalizar is nz.normalizar)}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_norm_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ], capture_output=True, text=True,
                           timeout=180, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    r.check(estado == {"etapa": True, "orquestrador": True, "mesmo_normalizar": True},
            "F06.main_carrega_a_etapa_no_boot", f"rc={p.returncode} {estado} {p.stderr[-400:]}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DA NORMALIZAÇÃO · o orquestrador é o único cliente da etapa"))
