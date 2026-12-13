"""
ENCONTRO POR DESTINO — cupom sem código × evento da MESMA página.

Produção (logs da Railway, 06–10/11/2026): a campanha Shopee Figurinhas
saiu DUAS vezes por noite no canal, com o MESMO link publicado:
  06/11  Fada 18282 → post 35161 `shopee|url|https://shopee.com.br/m/shopee-figurinhas`
         Promotom 113344 → post 35162 `shopee|cupb|figurinhas-ganhe`
  07/11  Fada 18309 → 35393 (url)  ×  Promotom 113517 → 35397 (cupb)
  08/11  Promotom 113581 → 35541 (cupb)  ×  Fada 18326 → 35542 (url)
  10/11  Fada 18368 → 35951 (url)  ×  Promotom 113683 → 35957 (cupb), Δ 14,6 min
Causa: "🚨 NOVA CHANCE! SHOPEE FIGURINHAS" é EVENTO (âncora da página);
"Shopee Figurinhas, ganhe cupons de até R$ 100 OFF" é CUPOM SEM CÓDIGO
(âncora `cupb|<tema>`, sem a página). Nenhuma âncora em comum — e a Frente
M (lançamento) só compara cupom com cupom. A página e o benefício são os
mesmos; a régua da Frente M já dizia que é o MESMO lançamento.

Regra (pipeline.familia.encontro_por_destino): mensagem nova sem família,
de um lado (cupom sem código | evento), e post vivo do OUTRO lado com a
mesma página, o mesmo lançamento (compativeis == "igual"), outra fonte e
sem âncora forte → o post é a família. Genérica: nenhuma plataforma e
nenhuma palavra no código da regra.

CORPUS REAL (t.me/s e nosso canal): Fada 18368 (texto de 35951), Promotom
113683 (texto de 35957; igual ao fumotom 35777), Samuel 119158, 119628,
119837; Fada 532 (sem benefício) e 538 (outro nome). Links curtos bloqueados aqui: a página
entra como URL longa, como chega depois de expandida.

  01  o retrato: naturezas e âncoras diferentes, perfil de lançamento IGUAL
      nas seis formas; o lado de cada mensagem, o fato exibido e o mutex;
      fora da regra: produto, código, live (e cupom da live), destino
  02  real de 10/11 (Fada → Promotom): UM post, origens no mesmo post, UMA
      cópia no canal de cupons (campanha vai ao canal desde 29/11/2026 —
      regra do dono, tests/test_cupons_campanhas.py; antes: nada lá)
  03  ordem inversa, 08/11 (Promotom → Fada): UM post — o do cupom, que
      continua indo ao canal de cupons (uma cópia só)
  04  as seis formas na mesma noite: UM post
  05  genérica: Amazon (R$ 40 em Moda) e Mercado Livre (20% Lojas Oficiais),
      nas duas ordens: UM post cada
  06  NÃO junta: benefício diferente; página diferente; mesma fonte;
      benefício só de um lado (Fada 532); nome em conflito (inclusive o
      real, Fada 538); cupom × cupom na mesma
      página (continua da Frente M); post com âncora forte; post apagado
      pelo dono; dois posts possíveis (ambíguo)
  07  o fato exibido não muda as regras de sempre: genérico × assinatura
      com links, post apagado (_plataforma_cupb), nunca casa por overlap
  08  CORRIDA: as duas mensagens ao mesmo tempo → UM post (mutex da página)
  11  PONTE × E4 (revisão de segurança, bloqueador 5): benefício INCERTO
      (resíduo colado ou na mesma linha, moeda com erro), AMBÍGUO (dois
      mínimos) ou NÃO RECONHECIDO ("acima de 500 reais"), do lado do cupom
      ou do evento, nunca justifica unir — nas duas ordens e simultâneo; o
      mesmo par limpo continua UM post

    python tests/test_encontro_por_destino.py
"""
import asyncio
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL, msg   # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from database import (db_absorver_ofertas, db_exibida,          # noqa: E402
                      db_overlap_posts, db_set_delete_status)
from pipeline import cupom_lancamento as CL                     # noqa: E402
from pipeline import familia, post_apagado                      # noqa: E402
from pipeline.filtros import filtrar, filtrar_blocos            # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402
from pipeline.natureza import natureza                          # noqa: E402
from pipeline.normalizacao_texto import limpar_texto            # noqa: E402
from utils.cupom import extrair_todos_cupons                    # noqa: E402

FUMOTOM = -1003775401737

# ── corpus real ───────────────────────────────────────────────────
FADA_18368 = ("🚨 NOVA CHANCE! SHOPEE FIGURINHAS\n\n"
              "-Colecione figurinhas e ganhe cupons de até R$100 OFF\n\n"
              "https://s.shopee.com.br/9V1waPJ7xg")
PROMOTOM_113683 = ("Shopee Figurinhas, ganhe cupons de até R$ 100 OFF\n\n"
                   "https://s.shopee.com.br/8V9QK5YQyg")
SAMUEL_119158 = ("🔥 Shopee Figurinhas, ganhe cupons de até R$ 100 OFF\n\n"
                 "https://s.shopee.com.br/30oW4a7uVV\n\nanúncio")
SAMUEL_119628 = ("🔥 NOVA CHANCE SHOPEE FIGURINHAS\n\n"
                 "🎟 Colecione figurinhas e ganhe cupons de até R$ 100 OFF\n\n"
                 "https://s.shopee.com.br/4LJwoExTaS\n\nanúncio")
SAMUEL_119837 = ("🔥 Última chance! Shopee Figurinhas\n\n"
                 "🎟 Colecione figurinhas e ganhe cupons de até R$ 100 OFF\n\n"
                 "https://s.shopee.com.br/2BFTpDHt0Q\n\nanúncio")
FADA_538 = ("🚨🚨🚨 HORA DA SORTE - SHOPEE FIGURINHAS\n\n"
            "🥳 Tenha mais chances de GANHAR!\n\n"
            "🎮 JOGUE AGORA: https://s.shopee.com.br/6V4sqSmHZA")
FADA_532 = ("🍀 ATENÇÃO: VEM AÍ HORA DA SORTE\n\n"
            "Em 4min terá a hora da sorte do Shopee Figurinhas \n\n"
            "👉 HORA DA SORTE AQUI: https://s.shopee.com.br/6V4sqSmHZA\n\nBoa sorte!! 🔥")

# A página como a âncora a registra em produção (35951 e 35957).
FIGURINHAS = "https://shopee.com.br/m/shopee-figurinhas"
OUTRA = "https://shopee.com.br/m/outra-campanha"
AMZ_MODA = "https://www.amazon.com.br/promotion/psp/A1XO9G983XYULR"
ML_LOJAS = "https://www.mercadolivre.com.br/ofertas/lojas-oficiais"
_RE_URL = re.compile(r"https?://\S+")

FORMAS = (("fada_18368", FADA, FADA_18368),
          ("promotom_113683", PROMOTOM, PROMOTOM_113683),
          ("fumotom_35777", FUMOTOM, PROMOTOM_113683),
          ("samuel_119158", SAMUEL, SAMUEL_119158),
          ("samuel_119628", SAMUEL, SAMUEL_119628),
          ("samuel_119837", SAMUEL, SAMUEL_119837))


def real(chat, texto, url=FIGURINHAS, plat="shopee", codigos=None):
    """Como a normalização entrega: filtros de linha e de bloco (todo link
    convertido) e só os códigos T0 que ficaram no texto."""
    tl = filtrar(limpar_texto(texto))
    tl = filtrar_blocos(tl, {u.rstrip(".,;)>"): u for u in _RE_URL.findall(tl)})
    cup = [c for c in extrair_todos_cupons(tl, codigos) if c in tl.upper()]
    return msg(chat, tl, urls_longas=[url], cupons=cup, plat=plat)


def _rodar(ns, cli=None, antes=None, juntos=False):
    """Publica as mensagens (na ordem, ou todas juntas) e devolve
    (cliente, {msg_id: post})."""
    out = {}

    async def corpo(c):
        if antes:
            await antes(c)
        if juntos:
            await asyncio.gather(*(E.pub(n) for n in ns))
        else:
            for n in ns:
                await E.pub(n)
        for n in ns:
            out[n.msg_id] = E.principal_de(c, n)
    return E.cenario(corpo, cli=cli), out


def _posts(c):
    return c.no_canal(E.GRUPO_DESTINO)


# ══════════════════════════════════════════════════════════════════
def test_01_retrato(r):
    fada, promotom = real(FADA, FADA_18368), real(PROMOTOM, PROMOTOM_113683)
    r.check(natureza(fada) == "evento" and natureza(promotom) == "cupom",
            "01.naturezas_diferentes", f"{natureza(fada)} {natureza(promotom)}")
    r.check(identidades(fada) == ["shopee|url|" + FIGURINHAS]
            and identidades(promotom) == ["shopee|cupb|figurinhas-ganhe"],
            "01.ancoras_sem_nada_em_comum", f"{identidades(fada)} {identidades(promotom)}")
    perfis = {rot: CL.perfil(real(chat, t).texto_analise, "shopee") for rot, chat, t in FORMAS}
    base = perfis["fada_18368"]
    for rot, p in perfis.items():
        r.check(CL.compativeis(base, p) == "igual", f"01.mesmo_lancamento.{rot}", repr(p))
    r.check(familia._lado_do_destino(identidades(fada), FIGURINHAS) == "evento"
            and familia._lado_do_destino(identidades(promotom), FIGURINHAS) == "cupom",
            "01.lados")
    r.check(familia.link_exibido(identidades(promotom), FIGURINHAS)
            == "shopee|link|" + FIGURINHAS
            and familia.link_exibido(identidades(fada), FIGURINHAS) == "",
            "01.so_o_cupom_exibe_o_link")
    mf = familia.mutexes_de_adocao(identidades(fada), ancora=FIGURINHAS)
    mp = familia.mutexes_de_adocao(identidades(promotom), ancora=FIGURINHAS)
    r.check(("shopee|link*|" + FIGURINHAS) in set(mf) & set(mp), "01.mesmo_mutex", f"{mf} {mp}")
    live = "https://live.shopee.com.br/live/7199917"
    fora = (("produto", ["shopee|338371559.22593482107"], FIGURINHAS),
            ("codigo_com_produto", ["shopee|cup|FONE10", "shopee|338371559.22593482107"],
             FIGURINHAS),
            ("live", ["shopee|url|" + live], live),          # Frente LIVE
            ("cupom_da_live", ["shopee|cupb|v:10-50"], live),
            ("destino", ["mercadolivre|dest|mercadolivre:lista:_Container_x"], FIGURINHAS))
    for rot, ofs, pagina in fora:
        r.check(familia._lado_do_destino(ofs, pagina) == ""
                and not any("link*" in m for m in familia.mutexes_de_adocao(
                    ofs, ancora=pagina)), f"01.fora_da_regra.{rot}")
    # [Destino comum] o cupom COM código entra na regra (lado "codigo"), com o
    # mesmo mutex da página; só códigos — produto junto continua fora (acima)
    r.check(familia._lado_do_destino(["shopee|cup|FONE10"], FIGURINHAS) == "codigo"
            and ("shopee|link*|" + FIGURINHAS) in familia.mutexes_de_adocao(
                ["shopee|cup|FONE10"], ancora=FIGURINHAS)
            and familia.link_exibido(["shopee|cup|FONE10"], FIGURINHAS)
            == "shopee|link|" + FIGURINHAS, "01.codigo_entra_na_regra")
    r.check(familia._lado_do_destino(identidades(promotom), "") == ""
            and familia._lado_do_destino(identidades(promotom), FIGURINHAS,
                                         destinos=("x",)) == ""
            and familia._lado_do_destino(identidades(promotom), FIGURINHAS,
                                         container="shopee|url|live") == "",
            "01.sem_pagina_destino_ou_container")


def _um_post(r, rot, c, out, ns, cupons=0):
    posts = _posts(c)
    r.check(len(posts) == 1, f"{rot}.um_post", f"{list(posts)}")
    r.check(len(c.no_canal(E.CANAL)) == cupons, f"{rot}.canal_de_cupons_{cupons}",
            f"{list(c.no_canal(E.CANAL))}")
    r.check(all(out[n.msg_id] in posts for n in ns), f"{rot}.origens_no_mesmo_post",
            str(out))


def test_02_real_10_11_fada_depois_promotom(r):
    ns = [real(FADA, FADA_18368), real(PROMOTOM, PROMOTOM_113683)]
    c, out = _rodar(ns)
    _um_post(r, "02", c, out, ns, cupons=1)       # até 29/11/2026: 0 (campanha fora)


def test_03_ordem_inversa_08_11(r):
    ns = [real(PROMOTOM, PROMOTOM_113683), real(FADA, FADA_18368)]
    c, out = _rodar(ns)
    _um_post(r, "03", c, out, ns, cupons=1)
    post = next(iter(_posts(c)))
    r.check("shopee|link|" + FIGURINHAS in db_exibida(post), "03.post_exibe_o_link",
            str(db_exibida(post)))


def test_04_todas_as_formas(r):
    ns = [real(chat, t) for _rot, chat, t in FORMAS]
    c, out = _rodar(ns)
    _um_post(r, "04", c, out, ns, cupons=1)       # até 29/11/2026: 0 (campanha fora)


def test_05_generica_amazon_e_mercado_livre(r):
    casos = (
        ("amazon", AMZ_MODA, "🔥 Cupom Amazon - Só no app R$ 40 off em Moda",
         "🔥 Moda Amazon: R$ 40 OFF só no app"),
        ("mercadolivre", ML_LOJAS, "🔥 Cupom Mercado Livre Lojas Oficiais 20% OFF",
         "🔥 Mercado Livre Lojas Oficiais com 20% OFF"),
    )
    for plat, url, t_cupom, t_evento in casos:
        cupom = real(SAMUEL, t_cupom, url=url, plat=plat)
        evento = real(PROMOTOM, t_evento, url=url, plat=plat)
        r.check(natureza(cupom) == "cupom" and natureza(evento) == "evento"
                and identidades(evento) == [f"{plat}|url|{url}"],
                f"05.{plat}.um_de_cada_lado",
                f"{natureza(cupom)} {identidades(cupom)} {natureza(evento)} {identidades(evento)}")
        for ordem in ((cupom, evento), (evento, cupom)):
            ns = [real(SAMUEL, t_cupom, url=url, plat=plat),
                  real(PROMOTOM, t_evento, url=url, plat=plat)]
            if ordem[0] is evento:
                ns.reverse()
            c, out = _rodar(ns)
            rot = f"05.{plat}.{'cupom_antes' if ordem[0] is cupom else 'evento_antes'}"
            r.check(len(_posts(c)) == 1, rot, f"{list(_posts(c))}")


def _dois(r, rot, ns, **kw):
    c, out = _rodar(ns, **kw)
    r.check(len(_posts(c)) == 2, f"06.{rot}", f"{list(_posts(c))}")
    return c, out


def test_06_nao_junta(r):
    # benefício diferente, mesma página
    _dois(r, "beneficio_diferente", [
        real(FADA, FADA_18368),
        real(PROMOTOM, "Shopee Figurinhas, ganhe cupons de até R$ 50 OFF\n\nhttps://s.shopee.com.br/x")])
    # mesmo lançamento, página diferente
    _dois(r, "pagina_diferente", [
        real(FADA, FADA_18368), real(PROMOTOM, PROMOTOM_113683, url=OUTRA)])
    # mesma fonte: mensagem nova é liberação nova
    _dois(r, "mesma_fonte", [
        real(PROMOTOM, FADA_18368), real(PROMOTOM, PROMOTOM_113683)])
    # benefício só de um lado (Fada 532: sem valor e sem nome) — a régua diz
    # "compativel", e isso não basta
    r.check(CL.compativeis(CL.perfil(real(FADA, FADA_532).texto_analise, "shopee"),
                           CL.perfil(real(PROMOTOM, PROMOTOM_113683).texto_analise,
                                     "shopee")) == "compativel",
            "06.fada_532_e_so_compativel")
    _dois(r, "beneficio_so_de_um_lado", [
        real(FADA, FADA_532), real(PROMOTOM, PROMOTOM_113683)])
    # nome em conflito, real (Fada 538 "HORA DA SORTE - SHOPEE FIGURINHAS")
    _dois(r, "nome_em_conflito_real", [
        real(FADA, FADA_538), real(PROMOTOM, PROMOTOM_113683)])
    # nome em conflito, mesmo benefício e mesma página
    _dois(r, "nome_em_conflito", [
        real(FADA, FADA_18368),
        real(PROMOTOM, "🔥 Cupom Shopee Tech R$ 100 OFF\n\nhttps://s.shopee.com.br/x")])
    # cupom × cupom na mesma página: a regra não liga dois cupons (Frente M)
    _dois(r, "cupom_x_cupom_continua_frente_m", [
        real(FADA, "🔥 Cupom Shopee Tech R$ 30 OFF em R$ 299\n\nhttps://s.shopee.com.br/x"),
        real(PROMOTOM, "🔥 Cupom Shopee Moda R$ 30 OFF em R$ 299\n\nhttps://s.shopee.com.br/x")])

    # post com âncora forte (aprendida) que NÃO é código — produto ou destino
    # declarado: não é escolhido
    for rot, forte_k in (("produto", "shopee|338371559.22593482107"),
                         ("destino", "shopee|dest|shopee:lista:figurinhas")):
        async def forte(c, forte_k=forte_k):
            n = real(PROMOTOM, PROMOTOM_113683)
            await E.pub(n)
            db_absorver_ofertas(E.principal_de(c, n), [forte_k])
        _dois(r, f"post_com_forte_{rot}", [real(FADA, FADA_18368)], antes=forte)
    # [Destino comum] o código aprendido NÃO barra mais: o cupom com código da
    # mesma página e do mesmo benefício é o mesmo lançamento (ver teste 12)
    async def com_codigo(c):
        n = real(PROMOTOM, PROMOTOM_113683)
        await E.pub(n)
        db_absorver_ofertas(E.principal_de(c, n), ["shopee|cup|FIGURA10"])
    c, _out = _rodar([real(FADA, FADA_18368)], antes=com_codigo)
    r.check(len(_posts(c)) == 1, "06.codigo_aprendido_nao_barra", f"{list(_posts(c))}")

    # post apagado pelo dono: nunca é escolhido
    async def apagado(c):
        n = real(FADA, FADA_18368)
        await E.pub(n)
        db_set_delete_status(E.principal_de(c, n), "pendente")
    c, _out = _rodar([real(PROMOTOM, PROMOTOM_113683)], antes=apagado)
    r.check(len(_posts(c)) == 2, "06.post_apagado_pelo_dono", f"{list(_posts(c))}")

    # dois posts possíveis (duas Figurinhas da MESMA fonte, sem âncora em
    # comum — a Frente M deixa separados na rajada da mesma fonte): ambíguo,
    # ninguém escolhe
    async def dois_cupons(c):
        await E.pub(real(PROMOTOM, PROMOTOM_113683))
        await E.pub(real(PROMOTOM, "🔥 Cupons Shopee Figurinhas R$ 100 OFF\n\nhttps://s.shopee.com.br/x"))
    c, _out = _rodar([real(FADA, FADA_18368)], antes=dois_cupons)
    r.check(len(_posts(c)) == 3, "06.ambiguo_nao_escolhe", f"{list(_posts(c))}")


def test_07_fato_exibido_nao_muda_o_resto(r):
    # genérico × assinatura (madrugada Shopee) com os links exibidos.
    # [Adoção por página] Antes este caso provava que o fato de link "não
    # muda nada" — inclusive com páginas DIFERENTES a adoção acontecia. A
    # regra do dono (19/11) mudou exatamente isso: página diferente não
    # adota (07/11: o 50% Nubank escondeu a rodada). Mesma página adota.
    seco = real(PROMOTOM, "Cupons Shopee\n\n-Resgate aqui:\nhttps://s.shopee.com.br/a", url=OUTRA)
    rico = real(FADA, "🚨 Novos Cupons Shopee\n\n🎟 R$30 OFF em R$299\n\n"
                      "✅ Resgate aqui: \nhttps://s.shopee.com.br/b", url=FIGURINHAS)
    c, out = _rodar([seco, rico])
    r.check(len(_posts(c)) == 2 and out[rico.msg_id] != out[seco.msg_id],
            "07.generico_x_assinatura_outra_pagina_nao_adota",
            f"{list(_posts(c))} {out}")
    seco = real(PROMOTOM, "Cupons Shopee\n\n-Resgate aqui:\nhttps://s.shopee.com.br/a", url=OUTRA)
    rico = real(FADA, "🚨 Novos Cupons Shopee\n\n🎟 R$30 OFF em R$299\n\n"
                      "✅ Resgate aqui: \nhttps://s.shopee.com.br/b", url=OUTRA)
    c, out = _rodar([seco, rico])
    post = out[seco.msg_id]
    r.check(len(_posts(c)) == 1 and out[rico.msg_id] == post,
            "07.generico_x_assinatura_mesma_pagina_adota", f"{list(_posts(c))} {out}")
    r.check(familia._so_cupom_sem_nome({"shopee|cupb|geral", "shopee|link|" + OUTRA},
                                       "shopee") == "geral"
            and familia._so_cupom_sem_nome({"shopee|cupb|v:30-299", "shopee|link|x"},
                                           "shopee") == "assinatura",
            "07.so_cupom_sem_nome_ignora_o_link")

    out2 = {}

    async def corpo(c):
        n = real(PROMOTOM, PROMOTOM_113683)
        await E.pub(n)
        mid = E.principal_de(c, n)
        out2["exibe"] = db_exibida(mid)
        out2["plat"] = post_apagado._plataforma_cupb(mid)
        # o fato nunca casa por sobreposição com mensagem nenhuma: só a
        # regra o consulta (aqui, a consulta direta acha o post)
        out2["overlap_url"] = db_overlap_posts(["shopee|url|" + FIGURINHAS])
        out2["overlap_link"] = [m for m, _n in db_overlap_posts(["shopee|link|" + FIGURINHAS])]
        out2["mid"] = mid
    E.cenario(corpo)
    r.check("shopee|link|" + FIGURINHAS in out2["exibe"]
            and out2["plat"] == "shopee", "07.post_apagado_ve_o_cupom",
            f"{out2['exibe']} {out2['plat']!r}")
    r.check(out2["overlap_url"] == [] and out2["overlap_link"] == [out2["mid"]],
            "07.link_nao_e_a_ancora_da_pagina", str(out2))


def test_09_cupom_sem_nome_adota_sem_laco(r):
    """Cupom só com valor (`cupb|v:100`, a classe da adoção genérico ×
    assinatura) encontrando o evento: a revalidação da ADOÇÃO não se aplica
    à família escolhida pela página — senão ela recusaria o post do evento
    e refaria a busca em laço até desistir sem publicar nada."""
    for ordem in ("evento_antes", "cupom_antes"):
        ns = [real(FADA, "🚨 Nova chance! Até R$100 OFF\n\nhttps://s.shopee.com.br/x"),
              real(PROMOTOM, "🚨 Cupons Shopee R$100 OFF\n\nhttps://s.shopee.com.br/y")]
        if ordem == "cupom_antes":
            ns.reverse()
        r.check(identidades(ns[1 if ordem == "evento_antes" else 0])
                == ["shopee|cupb|v:100"], f"09.{ordem}.cupom_so_assinatura")
        c, out = _rodar(ns)
        # até 29/11/2026, evento_antes dava 0: a campanha ficava fora do canal
        _um_post(r, f"09.{ordem}", c, out, ns, cupons=1)


def test_10_nova_da_frente_m_nao_fecha_a_pagina(r):
    """A NOVA da Frente M é relativa ao post que ela julgou: Figurinhas
    R$ 50 (post A, cupom) e o evento Figurinhas R$ 100 (post B, outra fonte,
    mesma página) no ar; o cupom Figurinhas R$ 100 casa com A pela âncora e
    a Frente M diz NOVA (benefício diferente) — mas é o lançamento de B."""
    a = real(PROMOTOM, "Shopee Figurinhas, ganhe cupons de até R$ 50 OFF\n\nhttps://s.shopee.com.br/x")
    b = real(FADA, FADA_18368)
    s = real(SAMUEL, SAMUEL_119158)
    c, out = _rodar([a, b, s])
    r.check(len(_posts(c)) == 2 and out[a.msg_id] != out[b.msg_id],
            "10.a_e_b_separados", f"{list(_posts(c))} {out}")
    r.check(out[s.msg_id] == out[b.msg_id], "10.samuel_no_post_do_evento", str(out))


def test_08_corrida_mesmo_instante(r):
    for ordem in ("fada_primeiro", "promotom_primeiro"):
        ns = [real(FADA, FADA_18368), real(PROMOTOM, PROMOTOM_113683)]
        if ordem == "promotom_primeiro":
            ns.reverse()
        c, out = _rodar(ns, cli=E.Cliente(latencia_principal=0.05), juntos=True)
        r.check(len(_posts(c)) == 1, f"08.{ordem}.um_post", f"{list(_posts(c))}")
        r.check(len(set(out.values())) == 1, f"08.{ordem}.mesmo_post", str(out))


FIG_CUPOM = "Shopee Figurinhas, ganhe cupons de até R$ 100 OFF"
DUVIDAS = (   # lado, texto — a página e o nome são os do caso real
    ("cupom", "residuo_linha_colada", FIG_CUPOM + "\nlimie R$ 300\n\nhttps://s.shopee.com.br/x"),
    ("cupom", "residuo_mesma_linha", FIG_CUPOM + ", limie R$ 300\n\nhttps://s.shopee.com.br/x"),
    ("cupom", "moeda_com_erro", FIG_CUPOM + " em RF$ 500\n\nhttps://s.shopee.com.br/x"),
    ("cupom", "ambiguo_dois_minimos",
     FIG_CUPOM + ", mínimo R$ 500, mínimo R$ 600\n\nhttps://s.shopee.com.br/x"),
    ("cupom", "nao_reconhecido_sem_rs", FIG_CUPOM + "\nacima de 500 reais\n\nhttps://s.shopee.com.br/x"),
    ("evento", "evento_com_residuo",
     "🚨 NOVA CHANCE! SHOPEE FIGURINHAS\n\n-Colecione figurinhas e ganhe cupons de até "
     "R$100 OFF\nlimie R$ 300\n\nhttps://s.shopee.com.br/9V1waPJ7xg"),
)


def test_11_ponte_so_com_beneficio_provado(r):
    """Bloqueador 5: a ponte junta evento e cupom só com o MESMO lançamento
    PROVADO (compativeis == "igual"). Dúvida do E4 — resíduo, ambiguidade,
    valor não reconhecido — de qualquer lado, em qualquer ordem, no mesmo
    instante: dois posts (duplicata revisável), nunca fusão."""
    evento, cupom = FADA_18368, PROMOTOM_113683
    pe = CL.perfil(real(FADA, evento).texto_analise, "shopee")
    for lado, rot, texto in DUVIDAS:
        par = (real(FADA, texto), real(PROMOTOM, cupom)) if lado == "evento" else \
              (real(FADA, evento), real(PROMOTOM, texto))
        regua = CL.compativeis(CL.perfil(par[0].texto_analise, "shopee"),
                               CL.perfil(par[1].texto_analise, "shopee"))
        # nunca "igual": dúvida (compativel) ou conflito (o resíduo na mesma
        # linha também muda o nome lido) — os dois impedem a ponte
        r.check(regua in ("compativel", "conflito") and natureza(par[0]) == "evento"
                and natureza(par[1]) == "cupom", f"11.{rot}.regua_nao_prova", regua)
        for ordem in ("evento_antes", "cupom_antes", "juntos"):
            ns = list(par) if ordem != "cupom_antes" else [par[1], par[0]]
            ns = [real(n.chat, n.texto_analise) for n in ns]    # mensagens novas
            if ordem == "juntos":
                c, out = _rodar(ns, cli=E.Cliente(latencia_principal=0.05), juntos=True)
            else:
                c, out = _rodar(ns)
            r.check(len(_posts(c)) == 2 and len(set(out.values())) == 2,
                    f"11.{rot}.{ordem}.dois_posts", f"{list(_posts(c))} {out}")
    # controle: o MESMO par, limpo, continua UM post nas três ordens
    r.check(CL.compativeis(pe, CL.perfil(real(PROMOTOM, cupom).texto_analise, "shopee"))
            == "igual", "11.limpo.regua_prova")
    for ordem in ("evento_antes", "cupom_antes", "juntos"):
        ns = [real(FADA, evento), real(PROMOTOM, cupom)]
        if ordem == "cupom_antes":
            ns.reverse()
        if ordem == "juntos":
            c, out = _rodar(ns, cli=E.Cliente(latencia_principal=0.05), juntos=True)
        else:
            c, out = _rodar(ns)
        r.check(len(_posts(c)) == 1 and len(set(out.values())) == 1,
                f"11.limpo.{ordem}.um_post", f"{list(_posts(c))} {out}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',))
    t0 = time.monotonic()
    rc = rodar(globals(), "ENCONTRO POR DESTINO · cupom sem código × evento da mesma página")
    sys.exit(rc)
