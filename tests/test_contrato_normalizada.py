"""
CONTRATO DE SAÍDA DA NORMALIZAÇÃO — MensagemNormalizada em módulo próprio.

pipeline/mensagem_normalizada.py guarda só o contrato: a dataclass que as
camadas seguintes leem. Ela saiu de pipeline/normalizacao.py sem alterar
uma linha; a normalização importa e reexporta o MESMO objeto, então
`pipeline.normalizacao.MensagemNormalizada` continua valendo para quem já
o usava.

O problema que esta frente resolve (reprodução na main 3b72bc8): nove
módulos importavam a etapa de normalização inteira — resolução e afiliação
de links, plataformas, cache no banco, tipos do Telethon da ingestão — só
para ter o nome da classe numa anotação. Importar a `decisao`, que é pura
(CLAUDE.md §3), carregava banco, globals, plataformas, Telethon, aiohttp e
BeautifulSoup.

  N01  a normalização reexporta o mesmo objeto (contrato público mantido)
  N02  o contrato é folha: só __future__, dataclasses e typing
  N03  os consumidores fora do núcleo importam o contrato, não a
       normalização; pela normalização, só o núcleo ainda (resíduo)
  N04  importados sozinhos, num processo limpo, o contrato e os módulos que
       dependem dele não carregam a etapa de normalização nem o que só ela
       arrasta (ingestão, links, plataformas, banco, globals)
  N05  natureza, score, midia_politica, decisao e montagem_texto importam
       sem Telethon, aiohttp, BeautifulSoup, requests e Playwright
  N06  impressão digital do contrato de 3b72bc8: campos, ordem, tipos,
       padrões e parâmetros da dataclass
"""
import ast
import dataclasses
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

from pipeline import mensagem_normalizada, normalizacao       # noqa: E402

# Consumidores da produção que importam a classe. Fora do núcleo, passam a
# importar do contrato. NUCLEO_PELA_REEXPORTACAO é o limite superior desta
# frente (em 70adf2a, publicacao e identidade_oferta ainda pela
# reexportação); a S2-b fechou esse resíduo, e a fronteira exata — só o
# orquestrador importa a etapa — está em tests/test_fronteira_normalizacao.py.
CONSUMIDORES = ("deduplicacao", "enriquecimento", "montagem", "montagem_imagem",
                "montagem_texto", "natureza", "score")
NUCLEO_PELA_REEXPORTACAO = {"pipeline/publicacao.py", "pipeline/identidade_oferta.py"}

# A etapa de normalização e o que só ela arrasta.
ETAPA = ("pipeline.normalizacao", "pipeline.ingestao", "pipeline.normalizacao_links",
         "pipeline.normalizacao_identidade", "pipeline.normalizacao_texto",
         "plataformas", "database", "database_conexao", "globals", "utils.url_resolver",
         "utils.cache_links", "bs4")
# Quem depende do contrato e passou a não carregar a etapa. decisao e
# midia_politica entravam pelo score; desde a S3 chegam só à escala
# (pipeline/score_escala.py, tests/test_fronteira_score.py) e seguem aqui:
# nenhum caminho até elas pode trazer a etapa. saida, pela montagem.
ISOLADOS = ("pipeline.mensagem_normalizada", "pipeline.natureza", "pipeline.score",
            "pipeline.midia_politica", "pipeline.decisao", "pipeline.montagem_texto",
            "pipeline.montagem_imagem", "pipeline.montagem", "pipeline.saida")
PUROS = ("pipeline.mensagem_normalizada", "pipeline.natureza", "pipeline.score",
         "pipeline.midia_politica", "pipeline.decisao", "pipeline.montagem_texto")
BIBLIOTECAS_DE_IO = ("telethon", "aiohttp", "bs4", "requests", "playwright")

# Impressão digital do contrato em 3b72bc8 (antes da mudança): nome, tipo
# (texto da anotação), padrão ("SEM" = obrigatório) e fábrica do padrão.
CAMPOS_3B72BC8 = [
    ("msg_id", "int", "SEM", None),
    ("chat", "str", "SEM", None),
    ("texto_limpo", "str", "SEM", None),
    ("mapa", "Dict[str, str]", "SEM", None),
    ("preservar", "List[str]", "SEM", None),
    ("plat", "str", "SEM", None),
    ("sku", "str", "SEM", None),
    ("tem_midia", "bool", "SEM", None),
    ("media_obj", "object", "SEM", None),
    ("texto_analise", "str", "''", None),
    ("ids_globais", "List[str]", "SEM", "list"),
    ("idents", "List[Tuple[str, str, str]]", "SEM", "list"),
    ("cupons", "List[str]", "SEM", "list"),
    ("chave_campanha", "str", "''", None),
    ("chaves_campanha", "List[str]", "SEM", "list"),
    ("tem_host_campanha", "bool", "False", None),
    ("tem_sinal_cashback", "bool", "False", None),
    ("destinos_declarados", "List[str]", "SEM", "list"),
    ("ancora_url", "str", "''", None),
    ("pagina_raiz", "str", "''", None),
    ("code_entities", "List[str]", "SEM", "list"),
    ("midia_key", "str", "''", None),
    ("is_reply", "bool", "False", None),
    ("reply_to", "int", "0", None),
    ("is_override", "bool", "False", None),
    # [Mista, 14/12/2026] campo NOVO, deliberado (revisão independente): os
    # itens sem código de uma mensagem com código, derivados pela
    # normalização (plataforma do link, texto) — a identidade dá a cada um
    # a âncora que ele teria sozinho. No fim, com padrão: nenhuma posição
    # nem construção muda.
    ("itens_sem_codigo", "List[Tuple[str, str]]", "SEM", "list"),
    # [Shopee, 15/12/2026] campo NOVO, deliberado (padrão do dono): link
    # original → o rótulo padrão que a plataforma declara para o link de
    # PRODUTO, derivado pela normalização e aplicado pela montagem. No fim,
    # com padrão: nenhuma posição nem construção muda.
    ("rotulos_link_produto", "Dict[str, str]", "SEM", "dict"),
    # [Caso 47696, 23/12/2026] campo NOVO, deliberado (frente do vínculo
    # fraco): quantos links ficaram sem conversão na passagem (o "1/2" do
    # log), derivado pela normalização e lido pela publicação — a
    # identidade que sobrou de uma conversão incompleta não prova a oferta.
    # No fim, com padrão: nenhuma posição nem construção muda.
    ("links_sem_conversao", "int", "0", None),
]
PARAMS_3B72BC8 = {"init": True, "repr": True, "eq": True, "order": False,
                  "unsafe_hash": False, "frozen": False}


def _imports(rel: str) -> list:
    arv = ast.parse(ler_fonte(rel))
    return [n for n in ast.walk(arv) if isinstance(n, (ast.Import, ast.ImportFrom))]


def _importa_sozinho(modulo: str, bloquear=()) -> tuple:
    """Importa SÓ `modulo` num processo novo, no ambiente da suíte (os stubs
    do harness para o que não estiver instalado). `bloquear`: bibliotecas
    cujo import vira ImportError. Devolve (rc, módulos novos | None, stderr)."""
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
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    p = subprocess.run([sys.executable, "-c", cod, RAIZ, modulo, json.dumps(list(bloquear))],
                       capture_output=True, text=True, timeout=120, env=env)
    novos = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    return p.returncode, novos, p.stderr[-400:]


def _curto(modulo: str) -> str:
    return modulo.rpartition(".")[2]


def test_N01_normalizacao_reexporta_o_mesmo_objeto(r):
    r.check(normalizacao.MensagemNormalizada is mensagem_normalizada.MensagemNormalizada,
            "N01.mesmo_objeto", "normalizacao.MensagemNormalizada não é o contrato")
    r.check("MensagemNormalizada" in normalizacao.__all__, "N01.continua_no_all_da_normalizacao",
            str(normalizacao.__all__))
    r.check(mensagem_normalizada.__all__ == ["MensagemNormalizada"], "N01.all_do_contrato",
            str(mensagem_normalizada.__all__))
    classes = [n.name for n in ast.walk(ast.parse(ler_fonte("pipeline/normalizacao.py")))
               if isinstance(n, ast.ClassDef)]
    r.check("MensagemNormalizada" not in classes, "N01.normalizacao_nao_tem_copia", str(classes))


def test_N02_contrato_e_folha(r):
    mods = sorted({n.module for n in _imports("pipeline/mensagem_normalizada.py")
                   if isinstance(n, ast.ImportFrom)}
                  | {a.name for n in _imports("pipeline/mensagem_normalizada.py")
                     if isinstance(n, ast.Import) for a in n.names})
    r.check(mods == ["__future__", "dataclasses", "typing"], "N02.imports_do_contrato", str(mods))
    vindo = [n.lineno for n in _imports("pipeline/normalizacao.py")
             if isinstance(n, ast.ImportFrom) and n.module == "pipeline.mensagem_normalizada"
             and [a.name for a in n.names] == ["MensagemNormalizada"]]
    r.check(len(vindo) == 1, "N02.normalizacao_importa_o_contrato", str(vindo))


def test_N03_consumidores_importam_o_contrato(r):
    for nome in CONSUMIDORES:
        rel = f"pipeline/{nome}.py"
        imps = _imports(rel)
        pela_etapa = [n.lineno for n in imps if (isinstance(n, ast.ImportFrom)
                      and n.module == "pipeline.normalizacao")
                      or (isinstance(n, ast.Import) and any(a.name == "pipeline.normalizacao"
                                                            for a in n.names))]
        do_contrato = [n.lineno for n in imps if isinstance(n, ast.ImportFrom)
                       and n.module == "pipeline.mensagem_normalizada"
                       and "MensagemNormalizada" in [a.name for a in n.names]]
        r.check(not pela_etapa and len(do_contrato) == 1, f"N03.{nome}_usa_o_contrato",
                f"pela normalização: {pela_etapa}; do contrato: {do_contrato}")
    # quem, na produção, ainda pega a classe pela normalização: só o núcleo
    ainda = set()
    for raiz, _dirs, arqs in os.walk(RAIZ):
        rel_dir = os.path.relpath(raiz, RAIZ)
        if rel_dir.split(os.sep)[0] in ("tests", "testes_ml", ".git", ".cache", "venv", ".venv"):
            continue
        for a in arqs:
            if not a.endswith(".py"):
                continue
            rel = os.path.normpath(os.path.join(rel_dir, a)).replace(os.sep, "/")
            for n in _imports(rel):
                if (isinstance(n, ast.ImportFrom) and n.module == "pipeline.normalizacao"
                        and "MensagemNormalizada" in [x.name for x in n.names]):
                    ainda.add(rel)
    r.check(ainda <= NUCLEO_PELA_REEXPORTACAO, "N03.so_o_nucleo_pela_normalizacao", str(sorted(ainda)))


def test_N04_import_isolado_sem_a_etapa(r):
    for modulo in ISOLADOS:
        rc, novos, err = _importa_sozinho(modulo)
        ruins = sorted(m for m in (novos or [])
                       if any(m == x or m.startswith(x + ".") for x in ETAPA))
        r.check(novos is not None and modulo in novos and not ruins,
                f"N04.{_curto(modulo)}_sem_a_normalizacao", f"rc={rc} carregou={ruins} {err}")


def test_N05_puros_sem_bibliotecas_de_io(r):
    for modulo in PUROS:
        rc, novos, err = _importa_sozinho(modulo, bloquear=BIBLIOTECAS_DE_IO)
        ruins = sorted(m for m in (novos or [])
                       if any(m == x or m.startswith(x + ".") for x in BIBLIOTECAS_DE_IO + ETAPA))
        r.check(novos is not None and modulo in novos and not ruins,
                f"N05.{_curto(modulo)}_sem_telegram_e_http", f"rc={rc} carregou={ruins} {err}")


def test_N06_impressao_digital_do_contrato(r):
    M = mensagem_normalizada.MensagemNormalizada
    campos = [(f.name, f.type,
               "SEM" if f.default is dataclasses.MISSING else repr(f.default),
               None if f.default_factory is dataclasses.MISSING else f.default_factory.__name__)
              for f in dataclasses.fields(M)]
    i = next((k for k, (a, b) in enumerate(zip(campos, CAMPOS_3B72BC8)) if a != b),
             min(len(campos), len(CAMPOS_3B72BC8)))
    r.check(campos == CAMPOS_3B72BC8, "N06.campos_ordem_tipos_e_padroes",
            f"1ª diferença na posição {i}: agora {campos[i:i + 1]}, em 3b72bc8 "
            f"{CAMPOS_3B72BC8[i:i + 1]} ({len(campos)} campos; eram {len(CAMPOS_3B72BC8)})")
    p = M.__dataclass_params__
    params = {k: getattr(p, k) for k in PARAMS_3B72BC8}
    r.check(params == PARAMS_3B72BC8, "N06.parametros_da_dataclass", str(params))
    # construção posicional e por nome: a mesma instância
    pos = M(7, "-100", "t", {"a": "b"}, ["x"], "shopee", "sku1", True, None)
    nom = M(msg_id=7, chat="-100", texto_limpo="t", mapa={"a": "b"}, preservar=["x"],
            plat="shopee", sku="sku1", tem_midia=True, media_obj=None)
    r.check(pos == nom and pos.ids_globais == [] and pos.ids_globais is not nom.ids_globais,
            "N06.construcao_e_listas_independentes")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CONTRATO DA NORMALIZAÇÃO · MensagemNormalizada em módulo próprio"))
