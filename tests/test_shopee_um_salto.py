"""
SHOPEE — PRIMEIRO SALTO do encurtador (caminho rápido da expansão).

Gargalo medido no worker (fluxo de rede da Railway, 09/11 03:22–03:49, 50
links Shopee): a expansão era 94% do tempo da conversão. Cada link abria uma
conexão ao encurtador (~150 ms) e outra à PÁGINA do produto (~158 ms, ou
~1 s no bloco lento), com um pedido por host — o primeiro Location já é a
URL que vira canônica. O caminho rápido (afiliacao._primeiro_salto) faz UM
HEAD sem seguir e usa o Location quando ele é página final da Shopee.

Servidor HTTP LOCAL de verdade (aiohttp) com resolvedor de DNS próprio:
s.shopee.com.br, shopee.com.br, live.shopee.com.br, shope.ee,
flapremios.com.br, a API de afiliados e os hosts de fora vão para
127.0.0.1 — nenhuma rede externa. A sessão tem a configuração de produção
(cliente_http._get_session: TCPConnector(limit=50, ttl_dns_cache=300,
ssl=False)). O servidor CONTA cada requisição (host, método, caminho).
"Caminho antigo" = primeiro salto forçado a "sem destino aproveitável":
o resolvedor genérico, exatamente como era antes.

  01  caminho rápido 301/302/303/307/308, Location absoluto (http e https)
      e "//host": 1 requisição de expansão; a página final NÃO é pedida
  02  Location relativo ao próprio encurtador ("/x") → fallback
  03  fallback: HEAD 405, 200 sem Location (og:url), 302 sem Location no
      HEAD, outro encurtador, universal-link, flapremios — resolve igual ao
      antigo, com +1 requisição (o salto); uma vaga do semáforo só
  04  timeout (3 s): AUSENTE dentro do prazo, sem 2ª expansão, 0 API, 0
      cache, vaga devolvida; falha de conexão idem
  05  destino de outra loja (direto e depois do fallback), host
      falsificado (shopee.com.br.externo.com, xshopee.com.br, user@host):
      AUSENTE, 0 API, 0 cache
  06  domínios especiais: flapremios (repasse direto), campanha, busca,
      live (session), carteira e carrinho (links fixos)
  07  equivalência antigo × novo: mesmo link publicado, canônica,
      identidade, tipo de link, linhas do cache e URL dada à API
  08  cache frio, quente, reinício, por destino, envenenado; mesma URL e
      URLs do mesmo produto em paralelo; nenhuma conversão duplicada
  09  medição: etapa `salto` × `expandir`; motivos timeout_expansao,
      falha_expansao, expansao_fora_do_dominio; log sem URL completa
  10  a decisão pura do Location (_destino_do_salto)
  11  [caso 47696] sem resposta do encurtador (timeout, conexão caída), a
      conversão pede NOVA PASSAGEM (transitorio "sem_resposta"); salto com
      destino, fallback e destino de outra loja não pedem

    python tests/test_shopee_um_salto.py
"""
import asyncio
import hashlib
import json
import logging
import os
import re
import socket
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aiohttp                                                  # real, antes do harness
from aiohttp import web                                         # noqa: E402
from aiohttp.abc import AbstractResolver                        # noqa: E402

from _harness_e5 import preparar, rodar                         # noqa: E402

preparar()

import config                                                   # noqa: E402
import globals as g                                             # noqa: E402
import cache_urls                                               # noqa: E402
import medicao_desempenho as md                                 # noqa: E402
import plataformas                                              # noqa: E402
from database import _init_db                                   # noqa: E402
from database_conexao import _db                                # noqa: E402

_init_db()
plataformas.inicializar()

from pipeline import normalizacao_links as nl                   # noqa: E402
from pipeline.normalizacao_identidade import derivar_produto     # noqa: E402
from plataformas.contrato import AUSENTE, Afiliacao              # noqa: E402
from plataformas.shopee import afiliacao as shp                  # noqa: E402
from plataformas.shopee.links import extrai_identidade           # noqa: E402
from utils.cache_links import consultar_link, registrar_link     # noqa: E402

TRACK = "?sp_atk=a1&xptdk=b2&uls_trackid=c3&utm_medium=affiliates&utm_source=an_1"
S = "http://s.shopee.com.br/"
API = "http://open-api.affiliate.shopee.com.br/graphql"
HTML_OG = ('<html><head><meta property="og:url" content="http://shopee.com.br/'
           'Og-i.121.343"></head><body>x</body></html>')

# Encurtador: código → {"head": (status, Location|None) | "dorme", "get": ...}
ROTAS = {}


def _rota(cod, head, get=None):
    ROTAS[cod] = {"head": head, "get": get or head}


def _produto(slug, a, b):
    return f"http://shopee.com.br/{slug}-i.{a}.{b}{TRACK}"


for _st in (301, 302, 303, 307, 308):
    _rota(f"P{_st}", (_st, _produto(f"Prod{_st}", f"{_st}1", f"{_st}2")))
_rota("PHTTPS", (302, f"https://shopee.com.br/Seguro-i.81.82{TRACK}"))
_rota("PREL2", (302, f"//shopee.com.br/Rel-i.71.72{TRACK}"))
_rota("PREL1", (302, "/Interno-i.5.6"))
_rota("Interno-i.5.6", (302, _produto("Interno", 5, 6)))
_rota("H405", (405, None), (302, _produto("Teclado", 999, 111)))
_rota("OG200", (200, None), (200, None))
_rota("SEMLOC", (302, None), (302, _produto("Mouse", 777, 888)))
_rota("OUTRO", (302, "http://shope.ee/XyZ123"))
_rota("UNIV", (302, "http://shopee.com.br/universal-link/product/131/242?utm_source=an_1"))
_rota("FLAP", (302, "http://flapremios.com.br/roleta?utm_source=an_1"))
_rota("LENTO", "dorme")
_rota("KABUM", (302, "http://www.kabum.com.br/produto/123/placa?x=1"))
_rota("FALSO1", (302, "http://shopee.com.br.externo.com/P-i.1.2"))
_rota("FALSO2", (302, "http://xshopee.com.br/P-i.1.2"))
_rota("USERINFO", (302, "http://shopee.com.br@externo.com/P-i.1.2"))
_rota("H405KABUM", (405, None), (302, "http://www.kabum.com.br/produto/9/x"))
_rota("CAMP", (302, "http://shopee.com.br/m/cupons-de-desconto?promo=1&utm_source=an_1"))
_rota("BUSCA", (302, "http://shopee.com.br/search?keyword=monitor&utm_source=an_1"))
_rota("LIVE", (302, "http://live.shopee.com.br/universal-link/share?from=live&mmp_pid=an_1"
                    "&session=7187289&share_user_id=29&uls_trackid=z"))
_rota("CARTEIRA", (302, "http://shopee.com.br/user/voucher-wallet?utm_source=an_1"))
_rota("CARRINHO", (302, "http://shopee.com.br/cart?utm_source=an_1"))
_rota("PRODB", (302, "http://shopee.com.br/product/41/42?utm_source=an_1"))
_rota("MESMO_A", (302, _produto("Mesmo", 31, 41)))
_rota("MESMO_B", (302, _produto("Mesmo-Outro-Titulo", 31, 41)))
_rota("MESMO_C", (302, _produto("Mesmo", 31, 41)))


class _Servidor:
    """HTTP local com contagem de requisições e API de afiliados."""

    def __init__(self):
        self.pedidos = []                   # (host, método, caminho)
        self.api = []                       # originUrl recebidos

    def conta(self, host=None, metodo=None):
        return sum(1 for h, m, _ in self.pedidos
                   if (host is None or h == host) and (metodo is None or m == metodo))

    async def tratar(self, request):
        host = (request.host or "").split(":")[0].lower()
        self.pedidos.append((host, request.method, request.path))
        if host == "s.shopee.com.br":
            spec = ROTAS.get(request.path.strip("/"))
            if spec is None:
                return web.Response(status=404)
            regra = spec["head"] if request.method == "HEAD" else spec["get"]
            if regra == "dorme":
                await asyncio.sleep(5)
                regra = (302, _produto("Lento", 10, 20))
            status, loc = regra
            if status == 200 and request.path.strip("/") == "OG200":
                return web.Response(status=200, text=HTML_OG, content_type="text/html")
            cab = {"Connection": "close"}
            if loc:
                cab["Location"] = loc
            return web.Response(status=status, headers=cab)
        if host == "shope.ee":
            return web.Response(status=302, headers={"Location": _produto("Curto", 958, 77)})
        if host == "shopee.com.br" and request.path.startswith("/universal-link/product/"):
            a, b = request.path.split("/")[3:5]
            return web.Response(status=302, headers={"Location": _produto("Slug", a, b)})
        if host == "open-api.affiliate.shopee.com.br":
            corpo = json.loads(await request.text())
            m = re.search(r'originUrl:\s*"([^"]*)"', corpo["query"])
            origem = m.group(1) if m else ""
            self.api.append(origem)
            h = hashlib.sha1(origem.encode()).hexdigest()[:10]
            return web.json_response({"data": {"generateShortLink": {
                "shortLink": f"https://s.shopee.com.br/AF{h}"}}})
        return web.Response(status=200, text="pagina", content_type="text/html")


class _Resolver(AbstractResolver):
    """Todo nome vai para 127.0.0.1:porta (a do servidor, ou uma fechada)."""

    def __init__(self, porta):
        self.porta = porta

    async def resolve(self, host, port=0, family=socket.AF_INET):
        return [{"hostname": host, "host": "127.0.0.1", "port": self.porta,
                 "family": socket.AF_INET, "proto": 0, "flags": 0}]

    async def close(self):
        pass


def _sessao(porta):
    """A configuração de produção (cliente_http._get_session) + o resolvedor."""
    conn = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300, ssl=False,
                                resolver=_Resolver(porta))
    return aiohttp.ClientSession(connector=conn,
                                 timeout=aiohttp.ClientTimeout(total=40, connect=8))


def _porta_fechada():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    porta = s.getsockname()[1]
    s.close()
    return porta


class _SemContado(asyncio.Semaphore):
    """O _SEM_HTTP de 20 vagas, contando as aquisições."""

    def __init__(self):
        super().__init__(20)
        self.aquisicoes = 0

    async def acquire(self):
        self.aquisicoes += 1
        return await super().acquire()


def _limpar():
    with cache_urls._cache_lock:
        cache_urls._final_cache.clear()
        cache_urls._raw_cache.clear()
    with _db() as db:
        db.execute("DELETE FROM links_cache")


def _linhas_cache():
    with _db() as db:
        return sorted(db.execute("SELECT url_orig, url_conv, url_canon, plat FROM links_cache"))


async def _forcar_fallback(url, sessao):
    return shp.SALTO_FALLBACK, "caminho_antigo"


def cenario(corpo, antigo=False, porta_falsa=False):
    """Servidor novo, banco e memória limpos; `corpo(sessao, servidor)`."""
    async def _run():
        g._init_globals()
        config._SEM_HTTP = _SemContado()
        _limpar()
        srv = _Servidor()
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", srv.tratar)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        porta = _porta_fechada() if porta_falsa else runner.addresses[0][1]
        reais = (shp._ENDPOINT_AFILIADOS, shp._primeiro_salto)
        shp._ENDPOINT_AFILIADOS = API
        if antigo:
            shp._primeiro_salto = _forcar_fallback
        try:
            async with _sessao(porta) as sessao:
                return await corpo(sessao, srv)
        finally:
            shp._ENDPOINT_AFILIADOS, shp._primeiro_salto = reais
            await runner.cleanup()
    return asyncio.run(_run())


def _resumo(res):
    if res is AUSENTE or res is None:
        return ("AUSENTE",)
    pub, can = (res.publicada, res.canonica) if isinstance(res, Afiliacao) else (res, res)
    return (pub, can, derivar_produto([can]).ids_globais,
            extrai_identidade(can).tipo_link.value)


async def _converter(sessao, url):
    """O caminho real do núcleo: _normalizar_um → afilia."""
    _o, conv, _p = await nl._normalizar_um(url, sessao)
    return conv


def _rodar_um(url, antigo=False):
    """Converte `url` do zero; devolve tudo que dá para comparar."""
    async def corpo(sessao, srv):
        with md.link() as ficha:
            res = await shp.afilia(url, sessao)
        return {"res": _resumo(res), "cache": _linhas_cache(), "api": list(srv.api),
                "pedidos": list(srv.pedidos), "n": len(srv.pedidos),
                "etapas": [(n, ok) for n, _, ok in ficha.etapas], "motivo": ficha.motivo,
                "sem": (config._SEM_HTTP._value, config._SEM_HTTP.aquisicoes)}
    return cenario(corpo, antigo=antigo)


# ══════════════════════════════════════════════════════════════════
def test_01_caminho_rapido(r):
    for cod in ("P301", "P302", "P303", "P307", "P308", "PHTTPS", "PREL2"):
        x = _rodar_um(S + cod)
        expansao = [p for p in x["pedidos"] if p[0] != "open-api.affiliate.shopee.com.br"]
        r.check(expansao == [("s.shopee.com.br", "HEAD", "/" + cod)],
                f"01.{cod}.uma_requisicao_de_expansao", str(x["pedidos"]))
        r.check(x["res"][0] != "AUSENTE" and len(x["api"]) == 1 and "?" not in x["api"][0],
                f"01.{cod}.converteu_com_url_limpa", str((x["res"], x["api"])))
        r.check(x["etapas"][:1] == [("salto", True)] and x["motivo"] is None,
                f"01.{cod}.etapa_salto", str((x["etapas"], x["motivo"])))
        r.check(x["sem"] == (20, 1 + len(x["api"])), f"01.{cod}.uma_vaga_e_devolvida",
                str(x["sem"]))
    x = _rodar_um(S + "P302")
    r.check(x["res"][1] == "http://shopee.com.br/Prod302-i.3021.3022"
            and x["res"][2] == ["3021.3022"], "01.canonica_e_identidade", str(x["res"]))
    x = _rodar_um(S + "PHTTPS")           # o servidor é HTTP: pedir a página falharia
    r.check(x["res"][1] == "https://shopee.com.br/Seguro-i.81.82", "01.https_sem_pedir_a_pagina",
            str(x["res"]))
    x = _rodar_um(S + "PREL2")
    r.check(x["res"][1] == "http://shopee.com.br/Rel-i.71.72", "01.location_sem_esquema",
            str(x["res"]))


def test_02_relativo_ao_encurtador_vai_ao_fallback(r):
    novo, antigo = _rodar_um(S + "PREL1"), _rodar_um(S + "PREL1", antigo=True)
    r.check(novo["res"] == antigo["res"] and novo["res"][2] == ["5.6"],
            "02.mesmo_resultado", str((novo["res"], antigo["res"])))
    r.check(novo["n"] == antigo["n"] + 1 and novo["etapas"][:1] == [("expandir", True)],
            "02.fallback_mais_um_salto", str((novo["n"], antigo["n"], novo["etapas"])))


def test_03_fallback_resolve_como_antes(r):
    for cod in ("H405", "OG200", "SEMLOC", "OUTRO", "UNIV", "FLAP"):
        novo, antigo = _rodar_um(S + cod), _rodar_um(S + cod, antigo=True)
        r.check(novo["res"] == antigo["res"] and novo["res"][0] != "AUSENTE",
                f"03.{cod}.mesmo_resultado", str((novo["res"], antigo["res"])))
        r.check(novo["cache"] == antigo["cache"] and novo["api"] == antigo["api"],
                f"03.{cod}.mesmo_cache_e_api", str((novo["api"], antigo["api"])))
        r.check(novo["n"] == antigo["n"] + 1
                and novo["pedidos"][0] == ("s.shopee.com.br", "HEAD", "/" + cod),
                f"03.{cod}.so_o_salto_a_mais", str((novo["n"], antigo["n"])))
        r.check(novo["etapas"][:1] == [("expandir", True)], f"03.{cod}.etapa_expandir",
                str(novo["etapas"]))
        r.check(novo["sem"] == (20, 1 + len(novo["api"])),
                f"03.{cod}.uma_vaga_para_salto_e_fallback_e_devolvida",
                str((novo["sem"], len(novo["api"]))))


def test_04_timeout_e_falha_de_conexao(r):
    chamadas = []
    real = shp.desencurtar

    async def espia(url, sessao, depth=0):
        chamadas.append(url)
        return await real(url, sessao)

    async def corpo(sessao, srv):
        with md.link() as ficha:
            t0 = time.monotonic()
            res = await shp.afilia(S + "LENTO", sessao)
            dur = time.monotonic() - t0
        return res, dur, ficha, list(srv.pedidos), list(srv.api)
    shp.desencurtar = espia
    try:
        res, dur, ficha, pedidos, api = cenario(corpo)
    finally:
        shp.desencurtar = real
    r.check(shp._PRAZO_PRIMEIRO_SALTO == 3.0, "04.prazo_3s", str(shp._PRAZO_PRIMEIRO_SALTO))
    r.check(res is AUSENTE and 2.9 <= dur < 3.8, "04.timeout_dentro_do_prazo", f"{res} {dur:.2f}s")
    r.check(pedidos == [("s.shopee.com.br", "HEAD", "/LENTO")] and chamadas == [],
            "04.sem_segunda_expansao", f"{pedidos} {chamadas}")
    r.check(api == [] and _linhas_cache() == [] and consultar_link(S + "LENTO") is None,
            "04.sem_api_sem_cache", f"{api} {_linhas_cache()}")
    r.check(ficha.motivo == "timeout_expansao"
            and [(n, ok) for n, _, ok in ficha.etapas] == [("salto", False)],
            "04.medicao_timeout", f"{ficha.motivo} {ficha.etapas}")
    r.check(config._SEM_HTTP._value == 20, "04.vaga_devolvida", str(config._SEM_HTTP._value))

    # falha de conexão (porta fechada): sem resposta, sem inventar destino
    chamadas.clear()

    async def corpo2(sessao, srv):
        with md.link() as ficha:
            res = await shp.afilia(S + "P302", sessao)
        return res, ficha
    shp.desencurtar = espia
    try:
        res, ficha = cenario(corpo2, porta_falsa=True)
    finally:
        shp.desencurtar = real
    r.check(res is AUSENTE and chamadas == [] and _linhas_cache() == []
            and ficha.motivo == "falha_expansao" and config._SEM_HTTP._value == 20,
            "04.conexao_recusada", f"{res} {chamadas} {ficha.motivo}")


def test_05_destino_de_outra_loja(r):
    for cod, host_final in (("KABUM", "www.kabum.com.br"), ("FALSO1", "shopee.com.br.externo.com"),
                            ("FALSO2", "xshopee.com.br"), ("USERINFO", "externo.com"),
                            ("H405KABUM", "www.kabum.com.br")):
        for antigo in (False, True):
            x = _rodar_um(S + cod, antigo=antigo)
            rot = f"05.{cod}.{'antigo' if antigo else 'novo'}"
            r.check(x["res"] == ("AUSENTE",) and x["api"] == [] and x["cache"] == [],
                    rot + ".ausente_sem_api_sem_cache", str((x["res"], x["api"], x["cache"])))
            r.check(x["motivo"] == "expansao_fora_do_dominio", rot + ".motivo", str(x["motivo"]))
            r.check(any(h == host_final for h, _, _ in x["pedidos"]) or cod in ("USERINFO",),
                    rot + ".foi_mesmo_para_fora", str(x["pedidos"]))


def test_06_dominios_especiais(r):
    async def flap(sessao, srv):
        res = await shp.afilia("http://flapremios.com.br/roleta?x=1", sessao)
        return res, list(srv.pedidos), list(srv.api)
    res, pedidos, api = cenario(flap)
    r.check(res == "http://flapremios.com.br/roleta?x=1" and pedidos == [] and api == [],
            "06.flapremios_repasse_direto", str((res, pedidos, api)))
    casos = {
        "CAMP": ("http://shopee.com.br/m/cupons-de-desconto", "campanha", 1),
        "BUSCA": ("http://shopee.com.br/search", "busca", 1),
        "LIVE": ("https://live.shopee.com.br/live/7187289", "busca", 1),
        "CARTEIRA": ("http://shopee.com.br/user/voucher-wallet", "busca", 0),
        "CARRINHO": ("http://shopee.com.br/cart", "busca", 0),
    }
    for cod, (canonica, tipo, n_api) in casos.items():
        x = _rodar_um(S + cod)
        r.check(x["res"][1:2] == (canonica,) and x["res"][3] == tipo and len(x["api"]) == n_api
                and x["n"] == 1 + n_api, f"06.{cod}", str((x["res"], x["api"], x["n"])))
    x = _rodar_um(S + "CARTEIRA")
    r.check(x["res"][0] == "https://s.shopee.com.br/8pkZllbmly", "06.carteira_link_fixo", str(x["res"]))
    x = _rodar_um(S + "CARRINHO")
    r.check(x["res"][0] == "https://s.shopee.com.br/1qapQu2VFM", "06.carrinho_link_fixo", str(x["res"]))
    x = _rodar_um(S + "LIVE")
    r.check(x["api"] and "session=7187289" in x["api"][0] and "mmp_pid" not in x["api"][0],
            "06.live_api_com_session_sem_rastreio", str(x["api"]))
    x = _rodar_um(S + "7fW9IpEnZG")        # carrinho conhecido: troca na hora, sem rede
    r.check(x["res"][0] == "https://s.shopee.com.br/1qapQu2VFM" and x["n"] == 0,
            "06.carrinho_conhecido_sem_rede", str((x["res"], x["n"])))


def test_07_equivalencia_antigo_e_novo(r):
    for cod in ("P302", "P301", "PRODB", "CAMP", "BUSCA", "LIVE", "CARTEIRA", "CARRINHO",
                "PHTTPS", "UNIV", "FLAP"):
        if cod == "PHTTPS":
            continue                          # o antigo pediria a página https ao servidor HTTP
        novo, antigo = _rodar_um(S + cod), _rodar_um(S + cod, antigo=True)
        r.check(novo["res"] == antigo["res"], f"07.{cod}.link_canonica_identidade_tipo",
                str((novo["res"], antigo["res"])))
        r.check(novo["cache"] == antigo["cache"], f"07.{cod}.mesmas_linhas_de_cache",
                str((novo["cache"], antigo["cache"])))
        r.check(novo["api"] == antigo["api"], f"07.{cod}.mesma_url_na_api",
                str((novo["api"], antigo["api"])))
        rapido = cod not in ("UNIV", "FLAP")         # UNIV e FLAP vão ao fallback
        r.check(novo["n"] == (antigo["n"] - 1 if rapido else antigo["n"] + 1),
                f"07.{cod}.{'uma_requisicao_a_menos' if rapido else 'fallback_mais_um_salto'}",
                str((novo["n"], antigo["n"])))


def test_08_cache_e_concorrencia(r):
    async def corpo(sessao, srv):
        s = {}
        a = S + "MESMO_A"
        await _converter(sessao, a)
        s["frio"] = (srv.conta("s.shopee.com.br"), len(srv.api))
        await _converter(sessao, a)
        s["quente"] = (srv.conta("s.shopee.com.br"), len(srv.api))
        with cache_urls._cache_lock:
            cache_urls._final_cache.clear()
            cache_urls._raw_cache.clear()                          # reinício
        await _converter(sessao, a)
        s["reinicio"] = (srv.conta("s.shopee.com.br"), len(srv.api))
        b = await _converter(sessao, S + "MESMO_C")                 # outro link, MESMO destino
        s["destino"] = (srv.conta("s.shopee.com.br"), len(srv.api), _resumo(b)[2])
        # outro link do mesmo produto com OUTRO título no caminho: o cache por
        # destino é pela URL limpa (como sempre) — chama a API, mesma identidade
        b2 = await _converter(sessao, S + "MESMO_B")
        s["outro_slug"] = (srv.conta("s.shopee.com.br"), len(srv.api), _resumo(b2)[2])
        # envenenada: canônica ainda é o encurtador
        registrar_link(S + "P303", Afiliacao("https://s.shopee.com.br/VELHO", S + "P303"), "shopee")
        with cache_urls._cache_lock:
            cache_urls._final_cache.clear()
        n0 = srv.conta("s.shopee.com.br")
        c = await _converter(sessao, S + "P303")
        s["veneno"] = (srv.conta("s.shopee.com.br") - n0, _resumo(c)[1],
                       consultar_link(S + "P303").canonica)
        # a MESMA URL três vezes ao mesmo tempo (uma_por_vez): uma conversão
        n0, api0 = srv.conta("s.shopee.com.br"), len(srv.api)
        u = S + "P307"
        await asyncio.gather(*[nl.uma_por_vez(nl._cache_key(u), nl._normalizar_um, u, sessao)
                               for _ in range(3)])
        s["mesma_url"] = (srv.conta("s.shopee.com.br") - n0, len(srv.api) - api0)
        # dois links do MESMO produto ao mesmo tempo
        _limpar()
        n0, api0 = srv.conta("s.shopee.com.br"), len(srv.api)
        rs = await asyncio.gather(*[nl.uma_por_vez(nl._cache_key(x), nl._normalizar_um, x, sessao)
                                    for x in (S + "MESMO_A", S + "MESMO_C")])
        s["mesmo_produto"] = (srv.conta("s.shopee.com.br") - n0, len(srv.api) - api0,
                              {_resumo(c)[2][0] for _o, c, _p in rs})
        s["pagina"] = srv.conta("shopee.com.br")
        s["sem"] = config._SEM_HTTP._value
        return s
    s = cenario(corpo)
    r.check(s["frio"] == (1, 1), "08.frio_um_salto_uma_api", str(s["frio"]))
    r.check(s["quente"] == (1, 1), "08.quente_sem_rede", str(s["quente"]))
    r.check(s["reinicio"] == (1, 1), "08.reinicio_pelo_banco_sem_rede", str(s["reinicio"]))
    r.check(s["destino"] == (2, 1, ["31.41"]), "08.cache_por_destino_sem_api", str(s["destino"]))
    r.check(s["outro_slug"] == (3, 2, ["31.41"]), "08.outro_slug_mesma_identidade",
            str(s["outro_slug"]))
    r.check(s["veneno"] == (1, "http://shopee.com.br/Prod303-i.3031.3032",
                            "http://shopee.com.br/Prod303-i.3031.3032"),
            "08.envenenada_refeita_e_corrigida", str(s["veneno"]))
    r.check(s["mesma_url"] == (1, 1), "08.mesma_url_uma_conversao", str(s["mesma_url"]))
    r.check(s["mesmo_produto"][0] == 2 and s["mesmo_produto"][1] <= 2
            and s["mesmo_produto"][2] == {"31.41"}, "08.mesmo_produto_em_paralelo",
            str(s["mesmo_produto"]))
    r.check(s["pagina"] == 0 and s["sem"] == 20, "08.pagina_nunca_pedida_e_vagas_devolvidas",
            str((s["pagina"], s["sem"])))


def test_09_medicao_e_log(r):
    class _Captura(logging.Handler):
        def __init__(self):
            super().__init__()
            self.linhas = []

        def emit(self, rec):
            self.linhas.append(rec.getMessage())
    cap = _Captura()
    lg = logging.getLogger("NORMAL")
    lg.addHandler(cap)
    try:
        rapido = _rodar_um(S + "P302")
        fallback = _rodar_um(S + "H405")
        fora = _rodar_um(S + "KABUM")
    finally:
        lg.removeHandler(cap)
    r.check(rapido["etapas"] == [("salto", True), ("api", True)] and rapido["motivo"] is None,
            "09.rapido", str(rapido["etapas"]))
    r.check(fallback["etapas"] == [("expandir", True), ("api", True)], "09.fallback",
            str(fallback["etapas"]))
    r.check(fora["motivo"] == "expansao_fora_do_dominio" and fora["etapas"] == [("expandir", True)],
            "09.destino_rejeitado", str((fora["etapas"], fora["motivo"])))
    novas = [l for l in cap.linhas if "destino rejeitado" in l or "sem resposta" in l]
    r.check(novas and all("?" not in l and "sp_atk" not in l and "/produto/123" not in l
                          for l in novas), "09.log_sem_url_completa", str(novas))


def test_10_decisao_pura_do_location(r):
    base = "https://s.shopee.com.br/Ab12"
    aceita = {
        "https://shopee.com.br/X-i.1.2?sp_atk=a": "https://shopee.com.br/X-i.1.2?sp_atk=a",
        "https://www.shopee.com.br/X-i.1.2": "https://www.shopee.com.br/X-i.1.2",
        "//shopee.com.br/X-i.1.2": "https://shopee.com.br/X-i.1.2",
        "https://live.shopee.com.br/universal-link/share?session=1":
            "https://live.shopee.com.br/universal-link/share?session=1",
        "https://shopee.com.br:443/m/x": "https://shopee.com.br:443/m/x",
    }
    for loc, esperado in aceita.items():
        r.check(shp._destino_do_salto(base, loc) == esperado, "10.aceita." + loc[:40],
                str(shp._destino_do_salto(base, loc)))
    recusa = ("", "   ", "/X-i.1.2", "https://s.shopee.com.br/Outro", "https://shope.ee/x",
              "https://shopee.com.br/universal-link/product/1/2",
              "https://shopee.com.br.externo.com/X-i.1.2", "https://xshopee.com.br/X-i.1.2",
              "https://shopee.com.br@externo.com/X", "https://u:p@shopee.com.br/X",
              "https://shopee.com.br:8443/X", "ftp://shopee.com.br/X", "javascript:alert(1)",
              "https://shopee.com.br/X\\y", "https://shopee.com.br/a b",
              "https://shopee.com.br/x\r\nSet-Cookie: a=b", "https://flapremios.com.br/x",
              "https://premios.shopee.com.br/x", "https://shopee.com/x", "https://www.kabum.com.br/x",
              "https://shopee.com.br:abc/x")
    for loc in recusa:
        r.check(shp._destino_do_salto(base, loc) is None, "10.recusa." + repr(loc)[:40],
                str(shp._destino_do_salto(base, loc)))


def test_11_sem_resposta_pede_nova_passagem(r):
    import transitorio

    def pedido_de(cod, porta_falsa=False):
        async def corpo(sessao, srv):
            pedido = transitorio.abrir()
            res = await shp.afilia(S + cod, sessao)
            return res, pedido.motivo
        return cenario(corpo, porta_falsa=porta_falsa)
    res, motivo = pedido_de("LENTO")
    r.check(res is AUSENTE and motivo == "sem_resposta", "11.timeout_pede", str(motivo))
    res, motivo = pedido_de("P302", porta_falsa=True)
    r.check(res is AUSENTE and motivo == "sem_resposta", "11.conexao_caida_pede", str(motivo))
    for cod in ("P302", "H405", "KABUM"):
        res, motivo = pedido_de(cod)
        r.check(motivo is None, f"11.{cod}_nao_pede", f"{_resumo(res)} {motivo}")
    r.check("sem_resposta" in transitorio.MOTIVOS, "11.motivo_na_lista_fechada")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "SHOPEE · primeiro salto do encurtador · servidor HTTP real"))
