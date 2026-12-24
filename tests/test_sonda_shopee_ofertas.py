"""Testes da sonda de ofertas da Shopee, contra uma Shopee falsa.

O que precisa valer ANTES de alguém rodar a sonda com a chave de produção:
ela só lê, para no primeiro sinal de limite, não passa do teto de chamadas
e nunca mostra AppID, senha ou assinatura.

Execução (standalone, só biblioteca padrão):
    python tests/test_sonda_shopee_ofertas.py
"""
from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
import pathlib
import sys

RAIZ = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "tests"))
from _harness_e5 import rodar  # noqa: E402

ARQUIVO = RAIZ / "testes_ml" / "sonda_shopee_ofertas.py"

_spec = importlib.util.spec_from_file_location("sonda_shopee_ofertas", ARQUIVO)
sonda = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sonda)

APP_ID = "appid-de-teste-123"
SENHA = "senha-de-teste-456"
AGORA = 1_700_000_000


def _igual(r, veio, esperado, nome):
    r.check(veio == esperado, nome, f"veio {veio!r}, esperado {esperado!r}")


def _escalar(nome):
    return {"name": nome, "kind": "SCALAR", "ofType": None}


def _objeto(nome):
    return {"name": nome, "kind": "OBJECT", "ofType": None}


def _lista(nome):
    return {"name": None, "kind": "LIST", "ofType": _objeto(nome)}


_CONSULTAS = [
    {"name": "productOfferV2", "args": [{"name": "limit"}, {"name": "page"}],
     "type": _objeto("OfertaConexao")},
    {"name": "listItemFeeds", "args": [{"name": "feedMode"}],
     "type": _objeto("FeedConexao")},
    {"name": "getItemFeedData", "args": [{"name": "datafeedId"}],
     "type": _objeto("FeedDados")},
]
_TIPOS = {
    "OfertaConexao": {"nodes": _lista("Oferta"), "pageInfo": _objeto("Pagina")},
    "Oferta": {"itemId": _escalar("Int64"), "productName": _escalar("String"),
               "priceMin": _escalar("String"), "priceMax": _escalar("String"),
               "priceDiscountRate": _escalar("Int")},
    "FeedConexao": {"feeds": _lista("Feed")},
    "Feed": {"datafeedId": _escalar("String"), "totalCount": _escalar("Int")},
}
_ITENS = [
    {"itemId": 11, "productName": "Cadeira", "priceMin": "227.00",
     "priceMax": "227.00", "priceDiscountRate": 40},
    {"itemId": 12, "productName": "Capinha", "priceMin": "5.00",
     "priceMax": "90.00", "priceDiscountRate": 0},
]


class ShopeeFalsa:
    """Responde como a Open API; `trocas` substitui a resposta de quem
    contiver o trecho dado."""

    def __init__(self, trocas=None):
        self.trocas = trocas or {}
        self.pedidos = []

    def __call__(self, corpo, cabecalhos):
        self.pedidos.append((corpo, cabecalhos))
        consulta = json.loads(corpo)["query"]
        for trecho, resposta in self.trocas.items():
            if trecho in consulta:
                if isinstance(resposta, Exception):
                    raise resposta
                return resposta
        return 200, json.dumps({"data": self._dados(consulta)})

    def _dados(self, consulta):
        if "__schema" in consulta:
            return {"__schema": {"queryType": {"fields": _CONSULTAS}}}
        if "__type" in consulta:
            nome = consulta.split('name:"')[1].split('"')[0]
            campos = _TIPOS.get(nome, {})
            return {"__type": {"fields": [
                {"name": n, "type": t} for n, t in campos.items()]}}
        if "productOfferV2(itemId" in consulta:
            return {"productOfferV2": {"nodes": [_ITENS[0]]}}
        if "productOfferV2" in consulta:
            return {"productOfferV2": {"nodes": _ITENS}}
        if "listItemFeeds" in consulta:
            return {"listItemFeeds": {"feeds": [
                {"datafeedId": "abc", "totalCount": 100000}]}}
        if "getItemFeedData" in consulta:
            return {"getItemFeedData": {"rows": [{"columns": "{}"}]}}
        raise AssertionError(f"consulta inesperada: {consulta}")


def _erro(codigo, mensagem="x"):
    return 200, json.dumps({"errors": [
        {"message": mensagem, "extensions": {"code": codigo, "message": mensagem}}]})


def _rodar(trocas=None):
    falsa, saida, pausas = ShopeeFalsa(trocas), [], []
    cliente = sonda.Cliente(APP_ID, SENHA, falsa, dormir=pausas.append,
                            agora=lambda: AGORA)
    achado = sonda.executar(cliente, saida.append)
    return achado, falsa, "\n".join(saida), pausas


# ── Caminho completo ──────────────────────────────────────────────
def test_s01_caminho_completo(r):
    achado, falsa, saida, pausas = _rodar()
    _igual(r, achado["acesso"], True, "acesso")
    _igual(r, achado["cupom"], [], "sem consulta de cupom")
    _igual(r, achado["precos"], {"itens": 2, "com_preco": 2, "com_desconto": 1,
                               "preco_varia": 1, "minimo_abaixo_da_metade": 1},
            "resumo de preços")
    _igual(r, achado["repetiu"], True, "mesmo preço na conferência")
    _igual(r, achado["feeds"], 1, "catálogos")
    _igual(r, achado["linhas_do_feed"], 1, "linhas do catálogo")
    _igual(r, achado["parou"], "", "não parou")
    r.check(len(falsa.pedidos) <= sonda._MAX_CHAMADAS, "dentro do teto")
    _igual(r, pausas, [sonda._PAUSA_S] * (len(falsa.pedidos) - 1),
            "uma pausa entre cada chamada")
    r.check("SONDA_SHOPEE|FIM|" in saida, "linha final")


def test_s02_so_pede_campo_que_a_conta_declara(r):
    _, falsa, _, _ = _rodar()
    ofertas = [json.loads(c)["query"] for c, _ in falsa.pedidos
               if b"sortType" in c]
    _igual(r, len(ofertas), 1, "uma busca de ofertas")
    r.check("priceMin" in ofertas[0], "pede priceMin")
    r.check("ratingStar" not in ofertas[0], "não pede campo fora do esquema")


def test_s03_assinatura_igual_a_do_bot(r):
    _, falsa, _, _ = _rodar()
    corpo, cabecalhos = falsa.pedidos[0]
    esperado = hashlib.sha256(
        f"{APP_ID}{AGORA}{corpo.decode()}{SENHA}".encode()).hexdigest()
    _igual(r, cabecalhos["Authorization"],
            f"SHA256 Credential={APP_ID},Timestamp={AGORA},Signature={esperado}",
            "assinatura")


def test_s04_acha_consulta_de_cupom_se_existir(r):
    esquema = {"data": {"__schema": {"queryType": {"fields": _CONSULTAS + [
        {"name": "shopVoucherV2", "args": [], "type": _objeto("X")}]}}}}
    achado, _, _, _ = _rodar({"__schema": (200, json.dumps(esquema))})
    _igual(r, achado["cupom"], ["shopVoucherV2"], "cupom")


# ── Proteção da conta ─────────────────────────────────────────────
def test_s10_para_no_limite_da_conta(r):
    for resposta in (_erro(10030), _erro("10030"), (429, "devagar")):
        achado, falsa, _, _ = _rodar({"__schema": resposta})
        _igual(r, len(falsa.pedidos), 1, "nenhuma chamada depois do limite")
        r.check(achado["parou"], "registrou o motivo da parada")
        _igual(r, achado["acesso"], False, "não afirma acesso")


def test_s11_limite_no_meio_mantem_o_que_ja_provou(r):
    achado, falsa, _, _ = _rodar({"productOfferV2(itemId": _erro(10030)})
    _igual(r, achado["acesso"], True, "o acesso já estava provado")
    _igual(r, achado["feeds"], None, "não seguiu para o catálogo")
    r.check(b"itemId:11" in falsa.pedidos[-1][0], "a última chamada foi a do limite")


def test_s12_teto_de_chamadas(r):
    cliente = sonda.Cliente(APP_ID, SENHA, ShopeeFalsa(), dormir=lambda s: None)
    for _ in range(sonda._MAX_CHAMADAS):
        cliente.consultar("{__schema{x}}")
    try:
        cliente.consultar("{__schema{x}}")
        r.check(False, "passou do teto")
    except sonda.Parar:
        r.check(True, "")
    _igual(r, cliente.chamadas, sonda._MAX_CHAMADAS, "chamadas")


def test_s13_recusa_mutation(r):
    falsa = ShopeeFalsa()
    cliente = sonda.Cliente(APP_ID, SENHA, falsa, dormir=lambda s: None)
    for consulta in ("mutation{generateShortLink}", "  mutation X{a}",
                     "query{a} mutation{b}"):
        try:
            cliente.consultar(consulta)
            r.check(False, f"enviou {consulta}")
        except ValueError:
            r.check(True, "")
    _igual(r, falsa.pedidos, [], "nada saiu")


# ── Conta sem acesso, resposta estranha ───────────────────────────
def test_s20_conta_sem_acesso(r):
    recusa = _erro(10035, "sem acesso")
    achado, falsa, saida, _ = _rodar({"{": recusa})
    _igual(r, achado["acesso"], False, "acesso")
    r.check("10035" in saida, "mostra o código da recusa")
    r.check(len(falsa.pedidos) <= 3, "não insiste")


def test_s21_sem_esquema_ainda_testa_ofertas(r):
    achado, _, _, _ = _rodar({"__schema": _erro(10020, "bloqueado")})
    _igual(r, achado["acesso"], True, "ofertas respondem sem o esquema")
    _igual(r, achado["feeds"], 1, "catálogo também")


def test_s22_respostas_estranhas_nao_derrubam(r):
    for resposta in ((502, "<html>"), (200, "[]"), (200, "{}"),
                     (200, '{"errors":["texto"]}'), (200, '{"data":null}'),
                     (200, '{"errors":[{"extensions":null}]}'),
                     TimeoutError("x")):
        achado, _, saida, _ = _rodar({"{": resposta})
        _igual(r, achado["acesso"], False, f"acesso com {resposta!r}")
        r.check("SONDA_SHOPEE|FIM|" in saida, f"chega ao fim com {resposta!r}")


def test_s23_preco_que_nao_e_numero(r):
    _igual(r, sonda.resumo_precos([{"priceMin": None}, {"priceMin": "abc"}, {}]),
            {"itens": 3, "com_preco": 0, "com_desconto": 0, "preco_varia": 0,
             "minimo_abaixo_da_metade": 0}, "resumo")


# ── Segredo e isolamento ──────────────────────────────────────────
def test_s30_segredo_nunca_sai(r):
    eco = _erro(10020, f"Credential={APP_ID} Secret={SENHA}")
    vazado = [dict(_ITENS[0], productName=f"{APP_ID} {SENHA}")]
    for trocas in (None, {"{": eco}, {"{": RuntimeError(SENHA)},
                   {"sortType": (200, json.dumps(
                       {"data": {"productOfferV2": {"nodes": vazado}}}))}):
        achado, falsa, saida, _ = _rodar(trocas)
        tudo = saida + repr(achado)
        r.check(APP_ID not in tudo, "AppID apareceu")
        r.check(SENHA not in tudo, "senha apareceu")
        for _, cabecalhos in falsa.pedidos:
            assinatura = cabecalhos["Authorization"].split("Signature=")[1]
            r.check(assinatura not in tudo, "assinatura apareceu")


def _resposta(dados):
    return 200, json.dumps({"data": dados})


def _com_segredo_em_cada_lugar(segredo):
    """(lugar, trocas): a Shopee devolvendo o segredo onde a sonda imprime."""
    item = dict(_ITENS[0])
    preco = lambda **k: _resposta({"productOfferV2": {"nodes": [dict(item, **k)]}})
    consulta = {"name": f"voucher_{segredo}", "args": [{"name": segredo}],
                "type": _objeto(segredo)}
    esquema = _resposta({"__schema": {"queryType": {"fields": _CONSULTAS + [consulta]}}})
    campos = lambda **k: _resposta({"__type": {"fields": [
        {"name": n, "type": x} for n, x in k.items()]}})
    feed = lambda **k: _resposta({"listItemFeeds": {"feeds": [
        dict({"datafeedId": "abc", "totalCount": 1}, **k)]}})
    yield "preco_min_da_busca", {"sortType": preco(priceMin=segredo)}
    yield "preco_max_da_busca", {"sortType": preco(priceMax=segredo)}
    yield "preco_da_conferencia", {"productOfferV2(itemId": preco(priceMin=segredo)}
    yield "preco_colado_em_numero", {"productOfferV2(itemId": preco(priceMin=f"9{segredo}9")}
    yield "nome_de_consulta_e_argumento", {"__schema": esquema}
    yield "campo_da_oferta", {'__type(name:"Oferta")': campos(
        itemId=_escalar("Int64"), priceMin=_escalar("String"), **{segredo: _escalar("String")})}
    yield "campo_do_feed", {'__type(name:"Feed")': campos(
        datafeedId=_escalar("String"), **{segredo: _escalar("String")})}
    yield "valor_do_feed", {"listItemFeeds": feed(totalCount=segredo)}
    yield "id_do_feed", {"listItemFeeds": feed(datafeedId=segredo)}
    yield "linha_do_feed", {"getItemFeedData": _resposta(
        {"getItemFeedData": {"rows": [{"columns": segredo}, segredo]}})}
    yield "codigo_do_erro", {"productOfferV2(itemId": _erro(segredo, segredo)}
    yield "erro_sem_formato", {"sortType": (200, json.dumps({"errors": segredo}))}


def test_s33_segredo_devolvido_pela_shopee(r):
    """Achado da revisão de 24/12/2026: o preço da conferência e os nomes do
    esquema saíam sem limpeza."""
    for nome, segredo in (("appid", APP_ID), ("senha", SENHA)):
        for lugar, trocas in _com_segredo_em_cada_lugar(segredo):
            _, _, saida, _ = _rodar(trocas)
            r.check(segredo not in saida, f"{nome}.{lugar}", saida[:200])
            r.check("SONDA_SHOPEE|FIM|" in saida, f"{nome}.{lugar}.chegou_ao_fim")


def test_s34_controle_positivo(r):
    """Os lugares do s33 chegam mesmo à tela: um texto comum aparece neles."""
    comum = "texto7comum"
    for lugar, trocas in _com_segredo_em_cada_lugar(comum):
        _, _, saida, _ = _rodar(trocas)
        if lugar == "preco_min_da_busca":
            r.check(f"priceMin={comum}" in saida, f"controle.{lugar}", saida)
        else:
            r.check(comum in saida, f"controle.{lugar}", saida)


def test_s38_corte_no_meio_do_segredo(r):
    """O texto longo é cortado depois da limpeza: não sobra pedaço de chave."""
    for segredo in (APP_ID, SENHA):
        enchimento = "x" * 55
        item = dict(_ITENS[0], priceMax=enchimento + segredo)
        _, _, saida, _ = _rodar({"sortType": _resposta({"productOfferV2": {"nodes": [item]}})})
        r.check(enchimento in saida, "o valor longo chegou à tela", saida)
        r.check(enchimento + segredo[:3] not in saida, "sobrou pedaço de segredo", saida)


def test_s39_erro_de_rede_mostra_so_o_tipo(r):
    _, _, saida, _ = _rodar({"{": RuntimeError("detalhe interno")})
    r.check("RuntimeError" in saida and "detalhe" not in saida, "só o tipo do erro", saida)


class _Eco(ShopeeFalsa):
    """Devolve o cabeçalho que recebeu, com AppID e assinatura: no erro do
    esquema e, depois, no preço."""

    def __call__(self, corpo, cabecalhos):
        eco = cabecalhos["Authorization"]
        if b"__schema" in corpo:
            self.pedidos.append((corpo, cabecalhos))
            return _erro(10020, eco)
        if b"productOfferV2" in corpo:
            self.pedidos.append((corpo, cabecalhos))
            return _resposta({"productOfferV2": {"nodes": [
                dict(_ITENS[0], priceMax=eco, productName=eco)]}})
        return super().__call__(corpo, cabecalhos)


def test_s35_assinatura_devolvida(r):
    falsa, saida = _Eco(), []
    sonda.executar(sonda.Cliente(APP_ID, SENHA, falsa, dormir=lambda s: None), saida.append)
    texto = "\n".join(saida)
    r.check("Signature=***" in texto, "o eco chegou à tela, já limpo", texto)
    for _, cabecalhos in falsa.pedidos:
        assinatura = cabecalhos["Authorization"].split("Signature=")[1]
        r.check(assinatura[:12] not in texto, "assinatura apareceu")


def test_s36_impressao_nova_sem_limpeza_tambem_cai(r):
    """A segunda camada: mesmo sem `_limpo`, `executar` limpa toda linha."""
    original = sonda._roteiro
    sonda._roteiro = lambda cliente, diz, achado: diz(f"preço {SENHA} {APP_ID}")
    try:
        _, _, saida, _ = _rodar()
    finally:
        sonda._roteiro = original
    r.check("preço *** ***" in saida, "linha limpa", saida)


def test_s37_saida_zero_para_a_railway_nao_repetir(r):
    """A Railway roda de novo, até 10 vezes, o que sai diferente de 0. Cada
    volta gastaria o limite da chave que o worker também usa."""
    guardado, ambiente = sonda._transporte_real, dict(sonda.os.environ)
    pausa, sonda._PAUSA_S = sonda._PAUSA_S, 0.0
    casos = {"sem_acesso": {"{": _erro(10035)}, "limite": {"__schema": _erro(10030)},
             "resposta_torta": {"__schema": _resposta({"__schema": {"queryType": {
                 "fields": ["texto"]}}})}, "tudo_certo": {}}
    try:
        for nome, trocas in casos.items():
            falsa = ShopeeFalsa(trocas)
            sonda._transporte_real = falsa
            sonda.os.environ.update(SHOPEE_APP_ID=APP_ID, SHOPEE_SECRET=SENHA)
            _igual(r, sonda.main(), 0, f"saída.{nome}")
            r.check(falsa.pedidos, f"chamou.{nome}")
        falsa = sonda._transporte_real = ShopeeFalsa()
        del sonda.os.environ["SHOPEE_SECRET"]
        _igual(r, sonda.main(), 2, "saída.sem_chave")
        _igual(r, falsa.pedidos, [], "sem chave não chama")
    finally:
        sonda._transporte_real, sonda._PAUSA_S = guardado, pausa
        sonda.os.environ.clear()
        sonda.os.environ.update(ambiente)


def test_s31_nao_importa_o_bot_nem_grava(r):
    arvore = ast.parse(ARQUIVO.read_text(encoding="utf-8"))
    modulos = set()
    for no in ast.walk(arvore):
        if isinstance(no, ast.Import):
            modulos |= {a.name.split(".")[0] for a in no.names}
        elif isinstance(no, ast.ImportFrom):
            modulos.add((no.module or "").split(".")[0])
    _igual(r, sorted(modulos - set(sys.stdlib_module_names)), [], "só stdlib")
    r.check("sqlite3" not in modulos, "não abre banco")
    chamadas = {no.func.id for no in ast.walk(arvore)
                if isinstance(no, ast.Call) and isinstance(no.func, ast.Name)}
    r.check("open" not in chamadas, "não abre arquivo")


def test_s32_so_le_as_duas_variaveis_da_shopee(r):
    arvore = ast.parse(ARQUIVO.read_text(encoding="utf-8"))
    lidas = set()
    for no in ast.walk(arvore):
        if (isinstance(no, ast.Call) and isinstance(no.func, ast.Attribute)
                and ast.unparse(no.func).startswith("os.")):
            lidas.add(no.args[0].value)
    _igual(r, lidas, {"SHOPEE_APP_ID", "SHOPEE_SECRET"}, "variáveis lidas")
    _igual(r, ast.unparse(arvore).count("os.environ"), 2, "nenhum outro acesso")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "SONDA DE OFERTAS DA SHOPEE"))
