"""
FRONTEIRA DA MONTAGEM — o contrato de saída e quem renderiza.

pipeline/montagem.py RENDERIZA o post: o texto (montagem_texto, papel,
utils.marcacao) e a imagem (montagem_imagem, materializar_imagem). O
formato do post pronto, MensagemMontada, é só dados e mora em
pipeline/mensagem_montada.py (frente S4), uma folha do grafo de imports.
pipeline.montagem reexporta o mesmo objeto.

O problema que esta frente resolve (reprodução na main e7e1fc9):
pipeline/saida.py — o I/O do canal e dona única do semáforo de envio —
importava a montagem só para anotar dois parâmetros. Por ela, a saída e
todo módulo que chega à saída (convergencia, espelho_cupons, comentarios,
curadoria, origem_apagada, post_apagado, publicacao_aplicadores)
dependiam do renderizador de texto e de imagem, e carregavam tudo isso ao
serem importados.

  M01  na produção, só quem monta importa pipeline.montagem: o
       orquestrador (montar) e a publicação (materializar_imagem), em
       qualquer forma (from/import, `from pipeline import`, relativo,
       importlib, inclusive por alias de import_module/__import__, dentro
       de função)
  M02  a saída importa do contrato só MensagemMontada, e o objeto é o
       MESMO no contrato, na montagem, na saída e na publicação
  M03  o contrato é folha (nada do projeto) e só dados (uma dataclass,
       nenhuma função, nenhum método)
  M04  a montagem não define o contrato: há UMA definição na produção
  M05  o formato é o de e7e1fc9 (campos, tipos, padrões, parâmetros da
       dataclass), e as anotações da saída resolvem para a classe
  M06  importados sozinhos, o contrato, a saída e os módulos que chegam a
       ela não carregam a renderização; o contrato e a saída também não
       carregam o contrato da normalização nem o vocabulário do texto
  M07  no processo da produção (import main), montagem, saída e publicação
       veem a MESMA classe, e montar() a constrói

Na main e7e1fc9 falham M01, M02, M03, M04 e M06 (a necessidade). M05 e
M07 valem nas duas: são a preservação (o comportamento não muda).
"""
import ast
import dataclasses
import importlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import typing

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, ler_fonte, preparar, rodar  # noqa: E402

preparar()

from pipeline import montagem, publicacao, saida  # noqa: E402

MONTAGEM = "pipeline.montagem"
CONTRATO = "pipeline.mensagem_montada"
CLASSE = "MensagemMontada"
# Quem monta: montar (o orquestrador) e materializar_imagem (a publicação).
QUEM_MONTA = {"pipeline/orchestrator_pipeline.py", "pipeline/publicacao.py"}
# O formato em e7e1fc9: (campo, anotação, padrão) — "SEM" = obrigatório.
CAMPOS_E7E1FC9 = [
    ("msg_id", "int", "SEM"), ("chat", "str", "SEM"), ("plat", "str", "SEM"),
    ("sku", "str", "SEM"), ("texto", "str", "SEM"), ("imagem", "object", "SEM"),
    ("mapa", "Dict[str, str]", "SEM"), ("msg_id_origem", "int", "SEM"),
]
# Mutável (a publicação troca a imagem por dataclasses.replace), com
# igualdade e repr por campos — os padrões de @dataclass.
PARAMETROS_E7E1FC9 = {"init": True, "repr": True, "eq": True, "order": False,
                      "unsafe_hash": False, "frozen": False}
# A renderização: texto e imagem do post.
RENDERIZACAO = ("pipeline.montagem", "pipeline.montagem_texto", "pipeline.montagem_imagem",
                "pipeline.papel")
# O que a saída e o contrato também não precisam: o contrato da
# normalização e o vocabulário do texto.
SO_DO_TEXTO = RENDERIZACAO + ("pipeline.mensagem_normalizada", "utils.marcacao", "utils.cupom")
# Quem chegava à montagem só pela saída (e7e1fc9), mais a saída e o contrato.
SEM_A_RENDERIZACAO = (CONTRATO, "pipeline.saida", "pipeline.convergencia",
                      "pipeline.espelho_cupons", "pipeline.comentarios", "pipeline.curadoria",
                      "pipeline.origem_apagada", "pipeline.post_apagado",
                      "pipeline.publicacao_aplicadores")
SO_IO = (CONTRATO, "pipeline.saida")

_FORA = ("tests", "testes_ml", ".git", ".cache", "venv", ".venv")


def _curto(modulo: str) -> str:
    return modulo.rpartition(".")[2]


def _contrato():
    """O módulo do contrato, ou None se ele não existe (a main antes da S4).
    A ausência é falha das checagens que dependem dele, não exceção."""
    try:
        return importlib.import_module(CONTRATO)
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


def _argumento_texto(chamada: ast.Call, pos: int, chave: str):
    """O argumento `pos` (ou `chave=`) da chamada, se for um texto literal."""
    v = chamada.args[pos] if len(chamada.args) > pos else next(
        (k.value for k in chamada.keywords if k.arg == chave), None)
    return v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else None


_IMPORTADORES = ("import_module", "__import__")


def _importador(chamado: ast.AST, aliases: dict) -> str:
    """"import_module" ou "__import__" se `chamado` (o que a chamada chama)
    é um deles: atributo (`importlib.import_module`, `builtins.__import__`),
    o nome literal ou um alias seu no arquivo; senão ""."""
    if isinstance(chamado, ast.NamedExpr):  # (c := importlib.import_module)(...)
        return _importador(chamado.value, aliases)
    if isinstance(chamado, ast.Attribute):
        return chamado.attr if chamado.attr in _IMPORTADORES else ""
    if isinstance(chamado, ast.Name):
        return chamado.id if chamado.id in _IMPORTADORES else aliases.get(chamado.id, "")
    return ""


def _aliases_de_importador(arvore: ast.AST) -> dict:
    """nome → "import_module" | "__import__", para todo nome que o arquivo
    liga a um importador: `from importlib import import_module as carregar`,
    `from builtins import __import__ as imp`, `carregar = importlib.import_module`,
    `c = carregar` (em cadeia), `a, b = import_module, x`, anotação e `:=`.
    Vale para o arquivo inteiro, em qualquer escopo (módulo, função,
    classe): superaproximação a favor da detecção — um nome ligado a um
    importador em algum lugar conta como importador em todo o arquivo. A
    origem do `from` não é conferida, como já não era a do nome literal
    (qualquer `.import_module(...)` conta). Fora do alcance da AST (o nome
    só existe em execução): `getattr(...)`, `functools.partial`, lambda e
    nome de módulo que não é texto literal."""
    aliases, ligacoes = {}, []
    for n in ast.walk(arvore):
        if isinstance(n, ast.ImportFrom):
            for a in n.names:
                if a.name in _IMPORTADORES:
                    aliases.setdefault(a.asname or a.name, a.name)
        elif isinstance(n, (ast.Assign, ast.AnnAssign, ast.NamedExpr)) and n.value is not None:
            for t in (n.targets if isinstance(n, ast.Assign) else [n.target]):
                if isinstance(t, ast.Name):
                    ligacoes.append((t.id, n.value))
                elif (isinstance(t, (ast.Tuple, ast.List)) and isinstance(n.value, (ast.Tuple, ast.List))
                      and len(t.elts) == len(n.value.elts)):
                    ligacoes += [(a.id, v) for a, v in zip(t.elts, n.value.elts) if isinstance(a, ast.Name)]
    mudou = True
    while mudou:  # termina: cada volta só acrescenta nomes, e eles são finitos
        mudou = False
        for nome, valor in ligacoes:
            canonico = _importador(valor, aliases)
            if canonico and nome not in aliases:
                aliases[nome] = canonico
                mudou = True
    return aliases


def _modulos_importados(rel: str) -> list:
    """(linha, módulo) de cada import de `rel`, em qualquer forma e em
    qualquer lugar do arquivo. `from pacote import nome` conta também como
    import de `pacote.nome` (pode ser um submódulo). `import_module` e
    `__import__` contam pelo nome literal, como atributo ou por alias."""
    pacote = ".".join(rel.split("/")[:-1])
    out = []
    arvore = ast.parse(ler_fonte(rel))
    aliases = _aliases_de_importador(arvore)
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
        elif isinstance(n, ast.Call):
            alvo = _importador(n.func, aliases)
            if alvo:
                nome = _argumento_texto(n, 0, "name")
                ancora = _argumento_texto(n, 1, "package")
                if nome and nome.startswith(".") and alvo == "import_module" and ancora:
                    # import_module(".x", "pacote"): o nome relativo resolvido.
                    try:
                        nome = importlib.util.resolve_name(nome, ancora)
                    except (ImportError, ValueError):
                        pass
                if nome:
                    out.append((n.lineno, nome))
    return out


def _importa(rel: str, alvo: str) -> list:
    return sorted({ln for ln, m in _modulos_importados(rel)
                   if m == alvo or m.startswith(alvo + ".")})


def _do_projeto(modulo: str) -> bool:
    """`modulo` é um arquivo .py do projeto (o nome do pacote sozinho, como
    `pipeline` em `from pipeline import x`, não conta: conta o `pipeline.x`)."""
    caminho = os.path.join(RAIZ, *modulo.split("."))
    return os.path.isfile(caminho + ".py") or os.path.isfile(os.path.join(caminho, "__init__.py"))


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
    with tempfile.TemporaryDirectory(prefix="fronteira_montagem_") as tmp:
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


def _classes_definidas(rel: str) -> list:
    return [n.name for n in ast.walk(ast.parse(ler_fonte(rel))) if isinstance(n, ast.ClassDef)]


def test_M01_so_quem_monta_importa_a_montagem(r):
    importadores = {rel for rel in _arquivos_da_producao()
                    if rel != "pipeline/montagem.py" and _importa(rel, MONTAGEM)}
    r.check(importadores == QUEM_MONTA, "M01.so_quem_monta_importa_a_montagem",
            f"importam {MONTAGEM}: {sorted(importadores)} (esperado {sorted(QUEM_MONTA)})")


def test_M02_saida_usa_o_contrato(r):
    do_contrato = set()
    for n in ast.walk(ast.parse(ler_fonte("pipeline/saida.py"))):
        if isinstance(n, ast.ImportFrom) and n.module == CONTRATO and not n.level:
            do_contrato |= {a.name for a in n.names}
    r.check(do_contrato == {CLASSE} and not _importa("pipeline/saida.py", MONTAGEM),
            "M02.saida_usa_o_contrato",
            f"do contrato: {sorted(do_contrato)}; pela montagem, linhas "
            f"{_importa('pipeline/saida.py', MONTAGEM)}")
    c = _contrato()
    # getattr: um nome ausente é falha DESTA checagem, não exceção.
    original = getattr(c, CLASSE, None) if c else None
    lados = {nome: getattr(mod, CLASSE, None)
             for nome, mod in (("montagem", montagem), ("saida", saida), ("publicacao", publicacao))}
    r.check(original is not None and all(v is original for v in lados.values()),
            "M02.mesmo_objeto_do_contrato",
            f"contrato={'presente' if c else 'ausente'} "
            f"{ {k: v is original for k, v in lados.items()} }")


def test_M03_contrato_folha_e_so_dados(r):
    rel = "pipeline/mensagem_montada.py"
    if not os.path.isfile(os.path.join(RAIZ, rel)):
        r.check(False, "M03.contrato_folha", f"{rel} não existe")
        r.check(False, "M03.contrato_so_dados", f"{rel} não existe")
        return
    importados = _modulos_importados(rel)
    do_projeto = sorted({m for _ln, m in importados if _do_projeto(m)})
    fora_da_stdlib = sorted({m for _ln, m in importados
                             if m.split(".")[0] not in sys.stdlib_module_names})
    r.check(not do_projeto and not fora_da_stdlib, "M03.contrato_folha",
            f"importa do projeto: {do_projeto}; fora da biblioteca padrão: {fora_da_stdlib}")
    # Só dados: o corpo do módulo é docstring, imports e A classe; a classe
    # não herda, não tem métodos nem código, só campos anotados (o padrão de
    # cada campo é checado em M05), e o único decorador é o @dataclass. Qualquer outra coisa (atribuição, chamada, if, função) é
    # comportamento ou estado morando no contrato.
    arv = ast.parse(ler_fonte(rel))
    estranhos = []
    for i, n in enumerate(arv.body):
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            continue
        if i == 0 and isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant) \
                and isinstance(n.value.value, str):
            continue
        if isinstance(n, ast.ClassDef) and n.name == CLASSE:
            if n.bases or n.keywords:
                estranhos.append(f"{CLASSE} herda: {[ast.unparse(b) for b in n.bases + n.keywords]}")
            decor = [ast.unparse(d.func if isinstance(d, ast.Call) else d) for d in n.decorator_list]
            if decor not in (["dataclass"], ["dataclasses.dataclass"]):
                estranhos.append(f"decoradores: {decor}")
            for j, c in enumerate(n.body):
                doc = j == 0 and isinstance(c, ast.Expr) and isinstance(c.value, ast.Constant)
                campo = isinstance(c, ast.AnnAssign) and isinstance(c.target, ast.Name)
                if not (doc or campo):
                    estranhos.append(f"na classe, linha {c.lineno}: {type(c).__name__}")
            continue
        estranhos.append(f"linha {n.lineno}: {type(n).__name__} {getattr(n, 'name', '')}".rstrip())
    classes = [n.name for n in arv.body if isinstance(n, ast.ClassDef)]
    r.check(classes == [CLASSE] and not estranhos, "M03.contrato_so_dados",
            f"classes: {classes}; fora do formato: {estranhos}")


def test_M04_uma_definicao_do_contrato(r):
    onde = sorted(rel for rel in _arquivos_da_producao() if CLASSE in _classes_definidas(rel))
    r.check(onde == ["pipeline/mensagem_montada.py"], "M04.montagem_nao_define_o_contrato",
            f"`class {CLASSE}` em: {onde}")


def test_M05_formato_preservado(r):
    cls = getattr(montagem, CLASSE, None)
    campos = [(f.name, f.type if isinstance(f.type, str) else getattr(f.type, "__name__", repr(f.type)),
               "SEM" if f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
               else "COM") for f in dataclasses.fields(cls)] if dataclasses.is_dataclass(cls) else None
    params = getattr(cls, "__dataclass_params__", None)
    vistos = {k: getattr(params, k, None) for k in PARAMETROS_E7E1FC9}
    r.check(campos == CAMPOS_E7E1FC9 and vistos == PARAMETROS_E7E1FC9,
            "M05.formato_do_contrato", f"campos={campos} parâmetros={vistos}")
    # As anotações resolvem: as da classe e as dos parâmetros `montada`
    # da saída (que apontam para a MESMA classe da montagem).
    erros = []
    try:
        typing.get_type_hints(cls)
    except Exception as e:  # noqa: BLE001 — o motivo vai para a evidência
        erros.append(f"{CLASSE}: {type(e).__name__}: {e}")
    funcoes = [n.name for n in ast.parse(ler_fonte("pipeline/saida.py")).body
               if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
               and CLASSE in ast.unparse(n.args)]
    for nome in funcoes:
        try:
            alvo = typing.get_type_hints(getattr(saida, nome)).get("montada")
            if alvo is not cls:
                erros.append(f"saida.{nome}: montada → {alvo!r}")
        except Exception as e:  # noqa: BLE001
            erros.append(f"saida.{nome}: {type(e).__name__}: {e}")
    r.check(bool(funcoes) and not erros, "M05.anotacoes_resolvem",
            f"funções da saída com {CLASSE}: {funcoes}; erros: {erros}")


def test_M06_importados_sozinhos(r):
    for modulo in SEM_A_RENDERIZACAO:
        rc, novos, err = _importa_sozinho(modulo)
        ruins = _carregados(novos, SO_DO_TEXTO if modulo in SO_IO else RENDERIZACAO)
        r.check(novos is not None and modulo in novos and not ruins,
                f"M06.{_curto(modulo)}_sem_a_renderizacao", f"rc={rc} carregou={ruins} {err}")


def test_M07_producao_ve_o_mesmo_contrato(r):
    """O mesmo processo da produção: telethon e aiohttp REAIS quando
    instalados (como no CI e na Railway), o resto como a suíte prepara.
    montar() roda de verdade (só texto; a imagem nasce None)."""
    cod = (
        "import asyncio, importlib, json, sys\n"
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
        "mo, sa, pu = m.get('pipeline.montagem'), m.get('pipeline.saida'), m.get('pipeline.publicacao')\n"
        "cls = getattr(mo, 'MensagemMontada', None)\n"
        "from pipeline.mensagem_normalizada import MensagemNormalizada as N\n"
        "import dataclasses\n"
        "campos = {f.name: '' for f in dataclasses.fields(N)\n"
        "          if f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING}\n"
        "campos.update(msg_id=7, chat='canal', mapa={}, preservar=[], plat='shopee', sku='')\n"
        "montada = asyncio.run(mo.montar(N(**campos))) if mo else None\n"
        "print(json.dumps({\n"
        "  'carregados': all((mo, sa, pu)),\n"
        "  'saida': bool(cls and getattr(sa, 'MensagemMontada', None) is cls),\n"
        "  'publicacao': bool(cls and getattr(pu, 'MensagemMontada', None) is cls),\n"
        "  'montar_constroi': type(montada) is cls if cls else False,\n"
        "  'imagem_nasce_none': getattr(montada, 'imagem', 0) is None}))\n")
    with tempfile.TemporaryDirectory(prefix="fronteira_montagem_") as tmp:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update({"PYTHONDONTWRITEBYTECODE": "1", "DB_PATH": os.path.join(tmp, "x.db"),
                    "API_ID": "1", "API_HASH": "x", "RAILWAY_PUBLIC_DOMAIN": "teste.local"})
        p = subprocess.run([sys.executable, "-c", cod, RAIZ], capture_output=True, text=True,
                           timeout=180, env=env, cwd=tmp)
    estado = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    esperado = {"carregados": True, "saida": True, "publicacao": True,
                "montar_constroi": True, "imagem_nasce_none": True}
    r.check(estado == esperado, "M07.main_ve_o_mesmo_contrato",
            f"rc={p.returncode} {estado} {p.stderr[-400:]}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FRONTEIRA DA MONTAGEM · o contrato de saída e quem renderiza"))
