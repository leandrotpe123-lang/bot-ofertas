"""
ADOÇÃO POR PÁGINA — genérico × assinatura só com a MESMA página provada.

A adoção de candidato único (familia._adotar_cupom_sem_nome, 01/10) junta
o "Cupons Shopee" seco do Promotom (`cupb|geral`) ao único post vivo só de
valores da plataforma, e vice-versa. Ela não olhava a página: juntava só
por ser o único candidato. Casos reais (prévia do canal e logs da Railway):

  07/11 00:00 BRT  Promotom 113514 "Cupons Shopee" (página da rodada)
                   → post 35392; Samuel 126058 "Cupom 50% OFF Shopee
                   (limitado a R$ 20)" (página do 50% Nubank) entrou nele e
                   o post virou o 50%; Fada 18311 e Samuel 126059 ("Novos
                   Cupons Shopee") ficaram dentro: a rodada SUMIU do canal.
  16/11 20:00 BRT  Fada 18661 "ÚLTIMA CHANCE! CUPONS RENOVADOS" (cupons da
                   Shopee Oficial) → 38186; Promotom 114494 "Cupons Shopee"
                   → `CUPOM_ADOTA … adota post:38186` → DESCARTE (log).
  10/11 23:58 BRT  Promotom 113872 "Cupons Shopee" (meia-noite do 11.11)
                   adotou o post das 22h da Fada (18424, página do cashback),
                   59 min mais velho (replay; o log já expirou).

PROVA DE QUE AS PÁGINAS SÃO OUTRAS: o conversor da Shopee reusa o nosso
link curto quando o destino limpo é o mesmo (afiliacao.py, "cache por
destino"). O 35392 publica `9fLWPUZsQ3`, o mesmo link que o canal usou em
11/11 para "Cupom 50% Shopee Nubank" (36362) e a Roleta; a rodada publica
`AAHdNLxGSX` (link 1 de todo "Cupons Shopee" e link de todo "Novos Cupons
Shopee"); a Shopee Oficial publica `AAHpnxLI5Q`.

OS 5 CASOS EM QUE A ADOÇÃO ACERTOU (03, 05, 12, 17 e 19/11): o seco do
Promotom × "Novos Cupons Shopee R$30/R$299, R$90/R$899" da Fada — os dois
publicaram `AAHdNLxGSX`: mesma página. LINKS DIFERENTES, MESMO DESTINO:
cada fonte chega com o próprio afiliado (`mmp_pid`, `utm_*`, logs de
01/10); a canônica da Shopee (limpa_url) os descarta e a página é uma só.

Os encurtadores são bloqueados aqui: as URLs entram expandidas, com o
afiliado real de cada fonte, e passam pela limpa_url REAL da Shopee — o
mesmo caminho da produção. Os slugs de N/O/C são representativos (a prova
de que são OUTRAS páginas é a do parágrafo acima); o da rodada é o real
(`/m/cupom-de-desconto`, logs de 01/10).

Regra: mesma página → adota; página diferente → não; página desconhecida
(sem fato de página, ou a raiz do site) em qualquer lado → não. Benefício
ou código em conflito nunca entram (a adoção só vê só-genérico × só-valor;
código e post já adotado ficam fora) — provado aqui na MESMA página.

  01  retrato: chaves e páginas reais de 07/11; links diferentes → mesma
      página; raiz e ausência → desconhecida
  02  07/11 nas 24 ordens: 2 posts; o 50% sozinho; a rodada inteira junta
  03  16/11 20:00 nas 2 ordens: 2 posts
  04  10/11 23:58 nas 2 ordens: 2 posts
  05  as 5 madrugadas, nas 2 ordens: 1 post, com o rico no ar
  06  página desconhecida no 1º anúncio, no 2º, e post sem o fato
  07  mesma página + benefício em conflito: nunca no mesmo post
  08  mesma página + código: nunca adota nem é adotado
  09  contrato direto de _pagina_da_adocao

    python tests/test_adocao_por_pagina.py
"""
import itertools
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
import test_encontro_por_destino as D                           # noqa: E402
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, P_FADA, P_PROM, P_SAM, PROMOTOM, SAMUEL, _db, msg)
from _harness_e5 import rodar                                   # noqa: E402
from database import db_exibida                                 # noqa: E402
from pipeline import familia                                    # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402
from plataformas.shopee.links import limpa_url                  # noqa: E402

# ── páginas ───────────────────────────────────────────────────────
RODADA = "cupom-de-desconto"            # real (logs de 01/10)
TECH = "espaco-tecnologia"              # real (link 2 do Promotom, 01/10)
NUBANK = "cupom-50-nubank"              # representativo (nosso 9fLWPUZsQ3)
OFICIAL = "cupons-shopee-oficial"       # representativo (nosso AAHpnxLI5Q)
CASHBACK = "cashback-shopee"            # representativo (nosso 4VduAnfYLs)
RAIZ = "https://shopee.com.br/"


def expandida(slug, pid):
    """A URL como sai do encurtador da FONTE: com o afiliado dela."""
    return (f"https://shopee.com.br/m/{slug}?mmp_pid={pid}"
            f"&utm_medium=affiliates&utm_source={pid}")


def canonica(slug, pid):
    """O que a normalização recebe: a canônica REAL da Shopee."""
    return limpa_url(expandida(slug, pid))


def link(slug):
    return familia.chave_link("shopee", f"https://shopee.com.br/m/{slug}")


def real(chat, texto, urls, codigos=None):
    """Como a normalização entrega (filtros de linha e de bloco, códigos
    que ficaram no texto) — o mesmo molde de test_encontro_por_destino."""
    tl = D.filtrar(D.limpar_texto(texto))
    tl = D.filtrar_blocos(tl, {u.rstrip(".,;)>"): u for u in D._RE_URL.findall(tl)})
    cup = [c for c in D.extrair_todos_cupons(tl, codigos) if c in tl.upper()]
    return msg(chat, tl, urls_longas=list(urls), cupons=cup)


# ── corpus real ───────────────────────────────────────────────────
SECO_2 = ("Cupons Shopee\n\n-Resgate aqui:\n1 https://s.shopee.com.br/2B5snGi9NX\n"
          "2 https://s.shopee.com.br/qaVCprDoA")
SECO_3 = SECO_2 + "\n3 https://s.shopee.com.br/3B8tCZTKPn"
SAMUEL_126058 = ("🔥 Cupom 50% OFF Shopee\n\n🎟 50% OFF (limitado a R$ 20)\n\n"
                 "https://s.shopee.com.br/3qOTetGSrL\n\nanúncio")
FADA_18311 = "🚨 Novos Cupons Shopee\n\nhttps://s.shopee.com.br/AAGNE4pfS9"
SAMUEL_126059 = ("🔥 Novos Cupons Shopee\n\n⭐️ Resgate aqui:\n"
                 "https://s.shopee.com.br/gRRtKHeke\n\nanúncio")
FADA_18661 = ("🚨 ÚLTIMA CHANCE! CUPONS RENOVADOS\n\n👇 Resgate todos os cupons aqui:\n"
              "https://s.shopee.com.br/AAGbdJ9DiM\n\n🎟 R$100 OFF em R$999 (Tech)\n"
              "https://s.shopee.com.br/40YmMTfcfQ")
FADA_18424 = ("🚨 Resgate liberado! Cupons das 22h\n\n🎟 35% OFF, limite R$50\n"
              "https://t.me/fadadoscupons/18404\nSIGA O TUTORIAL ACIMA\n\n"
              "🎟 50% Cashback Shopee:\nhttps://s.shopee.com.br/9fMMAG3kkP\n"
              "Válido das 00h às 02h\n\n🎟 Cupom 50% Shopee Nubank:\n"
              "https://s.shopee.com.br/2VtC7pQfEO")
RICO = ("🚨 Novos Cupons Shopee\n\n🎟 R$30 OFF em R$299\n🎟 R$90 OFF em R$899\n\n"
        "✅ Resgate aqui: \nhttps://s.shopee.com.br/AAGNE4pfS9")
RICO_SEM_ESPACO = RICO.replace("aqui: \n", "aqui:\n")
DEZ_119 = ("🔥 Novo Cupom Shopee\n\n🎟 R$10 OFF em R$119\n\n✅ Resgate aqui:\n"
           "https://s.shopee.com.br/5q8RSLqxsS")
COM_CODIGO = ("🔥 Cupom Shopee\n\n🎟 R$20 OFF em R$60: V4M0S4PR0V3IT4R\n"
              "✅ Resgate aqui:\nhttps://s.shopee.com.br/1qU7Zs67MB")

# As 5 madrugadas em que a adoção acertou: (rótulo, [(chat, texto, pid)]),
# na ordem real de chegada.
MADRUGADAS = [
    ("03/11", [(PROMOTOM, SECO_2, P_PROM), (FADA, RICO, P_FADA)]),
    ("05/11", [(PROMOTOM, SECO_2, P_PROM), (FADA, RICO, P_FADA)]),
    ("12/11", [(PROMOTOM, SECO_3, P_PROM), (FADA, RICO_SEM_ESPACO, P_FADA)]),
    ("17/11", [(FADA, RICO_SEM_ESPACO, P_FADA), (PROMOTOM, SECO_3, P_PROM)]),
    ("19/11", [(PROMOTOM, SECO_3, P_PROM), (FADA, RICO_SEM_ESPACO, P_FADA)]),
]


def seco(pid=P_PROM, texto=SECO_2, primeira=RODADA):
    urls = ([RAIZ] if primeira == "raiz" else [canonica(primeira, pid)])
    return real(PROMOTOM, texto, urls + [canonica(TECH, pid)])


def _07_11():
    return {"promotom": seco(),
            "samuel_50": real(SAMUEL, SAMUEL_126058, [canonica(NUBANK, P_SAM)]),
            "fada": real(FADA, FADA_18311, [canonica(RODADA, P_FADA)]),
            "samuel_rodada": real(SAMUEL, SAMUEL_126059, [canonica(RODADA, P_SAM)])}


def _rodar(ns):
    """Publica na ordem; devolve (posts no canal {id: texto}, {msg_id: post})."""
    c, out = D._rodar(list(ns))
    return {i: m.message for i, m in D._posts(c).items()}, out


# ══════════════════════════════════════════════════════════════════
def test_01_retrato(r):
    ns = _07_11()
    esperado = {"promotom": ["shopee|cupb|geral"],
                "samuel_50": ["shopee|cupb|p:50", "shopee|cupb|p:50-20"],
                "fada": ["shopee|cupb|geral"],
                "samuel_rodada": ["shopee|cupb|geral"]}
    for rot, n in ns.items():
        r.check(sorted(identidades(n)) == esperado[rot], f"01.chaves.{rot}",
                str(identidades(n)))
    pg = {rot: familia.link_exibido(identidades(n), n.ancora_url) for rot, n in ns.items()}
    r.check(pg["promotom"] == pg["fada"] == pg["samuel_rodada"] == link(RODADA),
            "01.rodada_mesma_pagina", str(pg))
    r.check(pg["samuel_50"] == link(NUBANK), "01.cinquenta_outra_pagina", str(pg))
    # links diferentes (afiliado de cada fonte), mesmo destino
    r.check(expandida(RODADA, P_PROM) != expandida(RODADA, P_FADA)
            and canonica(RODADA, P_PROM) == canonica(RODADA, P_FADA)
            == "https://shopee.com.br/m/cupom-de-desconto",
            "01.links_diferentes_mesma_pagina",
            f"{canonica(RODADA, P_PROM)} {canonica(RODADA, P_FADA)}")
    # raiz: vitrine, nunca prova
    raiz = seco(primeira="raiz")
    r.check(familia._paginas_exibidas({familia.link_exibido(identidades(raiz),
                                                            raiz.ancora_url)},
                                      "shopee") == set(),
            "01.raiz_e_desconhecida", repr(raiz.ancora_url))


def test_02_07_11_todas_as_ordens(r):
    falhas = []
    for ordem in itertools.permutations(_07_11().keys()):
        ns = _07_11()
        posts, out = _rodar(ns[k] for k in ordem)
        dest = {k: out[ns[k].msg_id] for k in ordem}
        ok = (len(posts) == 2
              and dest["samuel_50"] not in (dest["promotom"], dest["fada"],
                                            dest["samuel_rodada"])
              and dest["promotom"] == dest["fada"] == dest["samuel_rodada"]
              and "50% OFF" not in posts.get(dest["promotom"], "")
              and "50% OFF" in posts.get(dest["samuel_50"], ""))
        if not ok:
            falhas.append((ordem, dest, {i: t[:30] for i, t in posts.items()}))
    r.check(not falhas, "02.vinte_e_quatro_ordens_dois_posts", str(falhas[:3]))


def test_03_16_11_ultima_chance_x_rodada(r):
    for nome, ordem in (("real", ("fada", "promotom")), ("inversa", ("promotom", "fada"))):
        ns = {"fada": real(FADA, FADA_18661, [canonica(OFICIAL, P_FADA),
                                              canonica(TECH, P_FADA)]),
              "promotom": seco(texto=SECO_3)}
        r.check(identidades(ns["fada"]) == ["shopee|cupb|v:100-999"],
                f"03.{nome}.chave_da_fada", str(identidades(ns["fada"])))
        posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2
                and out[ns["fada"].msg_id] != out[ns["promotom"].msg_id],
                f"03.{nome}.dois_posts", f"{posts} {out}")


def test_04_10_11_rodada_x_cupons_das_22h(r):
    for nome, ordem in (("real", ("fada", "promotom")), ("inversa", ("promotom", "fada"))):
        ns = {"fada": real(FADA, FADA_18424, [canonica(CASHBACK, P_FADA),
                                              canonica(NUBANK, P_FADA)]),
              "promotom": seco(texto=SECO_3)}
        posts, out = _rodar(ns[k] for k in ordem)
        r.check(len(posts) == 2
                and out[ns["fada"].msg_id] != out[ns["promotom"].msg_id],
                f"04.{nome}.dois_posts", f"{posts} {out}")


def test_05_cinco_madrugadas_continuam_um_post(r):
    for rot, passos in MADRUGADAS:
        for nome, seq in (("real", passos), ("inversa", passos[::-1])):
            ns = [real(chat, t, [canonica(RODADA, pid), canonica(TECH, pid)])
                  for chat, t, pid in seq]
            posts, out = _rodar(ns)
            dest = {out[n.msg_id] for n in ns}
            r.check(len(posts) == 1 and len(dest) == 1, f"05.{rot}.{nome}.um_post",
                    f"{posts} {out}")
            r.check(all("R$30 OFF em R$299" in t for t in posts.values()),
                    f"05.{rot}.{nome}.rico_no_ar", str(posts))


def test_06_pagina_desconhecida_nao_adota(r):
    rico_g = lambda: real(FADA, RICO, [canonica(RODADA, P_FADA)])  # noqa: E731
    rico_raiz = lambda: real(FADA, RICO, [RAIZ])                   # noqa: E731
    for nome, ns in (
            ("primeiro_na_raiz", lambda: [seco(primeira="raiz"), rico_g()]),
            ("primeiro_rico_na_raiz", lambda: [rico_raiz(), seco()]),
            ("segundo_na_raiz", lambda: [seco(), rico_raiz()]),
            ("segundo_seco_na_raiz", lambda: [rico_g(), seco(primeira="raiz")]),
            # os DOIS na página inicial: a raiz igual não prova nada (vitrine)
            ("ambos_na_raiz", lambda: [seco(primeira="raiz"), rico_raiz()]),
            ("ambos_na_raiz_inversa", lambda: [rico_raiz(), seco(primeira="raiz")])):
        lista = ns()
        posts, out = _rodar(lista)
        r.check(len(posts) == 2 and len({out[n.msg_id] for n in lista}) == 2,
                f"06.{nome}.dois_posts", f"{posts} {out}")
    # post SEM o fato de página (legado: publicado antes do fato existir)
    out = {}

    async def corpo(c):
        a = seco()
        await E.pub(a)
        mid = E.principal_de(c, a)
        with _db() as db:
            db.execute("DELETE FROM post_exibida WHERE msg_id_dest=? AND identity LIKE ?",
                       (mid, "%|link|%"))
        out["sem_fato"] = not any("|link|" in k for k in db_exibida(mid))
        b = rico_g()
        await E.pub(b)
        out["posts"] = len(D._posts(c))
        out["juntos"] = E.principal_de(c, b) == mid
    E.cenario(corpo)
    r.check(out["sem_fato"] and out["posts"] == 2 and not out["juntos"],
            "06.post_sem_fato_de_pagina_nao_adota", str(out))


def test_07_mesma_pagina_beneficio_em_conflito(r):
    # Duas camadas: a adoção nunca adota um post já adotado (só-genérico ×
    # só-valor) e a Frente M (CUPOM_MODO ATIVO) separa benefício diferente
    # de OUTRA fonte. Com o 10/119 da MESMA fonte do 30/90, quem decide é a
    # trava da adoção sozinha — as duas variantes ficam aqui.
    for fonte, pid in (("outra_fonte", P_SAM), ("mesma_fonte", P_FADA)):
        chat = SAMUEL if fonte == "outra_fonte" else FADA
        for ordem in (("seco", "v30", "v10"), ("v30", "seco", "v10"),
                      ("v10", "seco", "v30"), ("v30", "v10", "seco"),
                      ("seco", "v10", "v30")):
            ns = {"seco": seco(),
                  "v30": real(FADA, RICO, [canonica(RODADA, P_FADA)]),
                  "v10": real(chat, DEZ_119, [canonica(RODADA, pid)])}
            posts, out = _rodar(ns[k] for k in ordem)
            d = {k: out[ns[k].msg_id] for k in ns}
            r.check(d["v30"] != d["v10"] and len(posts) >= 2,
                    f"07.{fonte}.{'_'.join(ordem)}.valores_diferentes_separados",
                    f"{d} {posts}")


def test_08_mesma_pagina_codigo_nunca_adota(r):
    for nome, ordem in (("seco_codigo", ("seco", "cod")), ("codigo_seco", ("cod", "seco")),
                        ("rico_codigo", ("rico", "cod")), ("codigo_rico", ("cod", "rico"))):
        ns = {"seco": seco(),
              "rico": real(FADA, DEZ_119, [canonica(RODADA, P_FADA)]),
              "cod": real(SAMUEL, COM_CODIGO, [canonica(RODADA, P_SAM)],
                          codigos=["V4M0S4PR0V3IT4R"])}
        r.check(identidades(ns["cod"]) == ["shopee|cup|V4M0S4PR0V3IT4R"],
                f"08.{nome}.chave_codigo", str(identidades(ns["cod"])))
        posts, out = _rodar(ns[k] for k in ordem)
        a, b = ordem
        r.check(len(posts) == 2 and out[ns[a].msg_id] != out[ns[b].msg_id],
                f"08.{nome}.dois_posts", f"{posts} {out}")


def test_09_contrato_pagina_da_adocao(r):
    g, n = link(RODADA), link(NUBANK)
    raiz = familia.chave_link("shopee", RAIZ)
    casos = {
        "mesma": familia._pagina_da_adocao(g, {"shopee|cupb|geral", g}, "shopee"),
        "outra": familia._pagina_da_adocao(n, {"shopee|cupb|geral", g}, "shopee"),
        "candidato_sem": familia._pagina_da_adocao("", {"shopee|cupb|geral", g}, "shopee"),
        "post_sem": familia._pagina_da_adocao(g, {"shopee|cupb|geral"}, "shopee"),
        "raiz_candidato": familia._pagina_da_adocao(raiz, {g}, "shopee"),
        "raiz_post": familia._pagina_da_adocao(g, {raiz}, "shopee"),
        "outra_plataforma": familia._pagina_da_adocao(
            g, {familia.chave_link("amazon", "https://shopee.com.br/m/" + RODADA)},
            "shopee"),
    }
    r.check(casos == {"mesma": "mesma", "outra": "outra", "candidato_sem": "desconhecida",
                      "post_sem": "desconhecida", "raiz_candidato": "desconhecida",
                      "raiz_post": "desconhecida", "outra_plataforma": "desconhecida"},
            "09.contrato", str(casos))


def test_10_pagina_antiga_na_posse_nao_prova(r):
    """A prova da página é SÓ o que o post EXIBE agora (post_exibida). A
    posse da família (oferta_index) é memória: diz o que o post já foi.
    Hoje nenhum caminho grava o fato `link|` na posse; o teste PLANTA a
    página antiga lá para provar que, se um dia gravar, ela não autoriza
    a adoção. O post nasce na página A e evolui para a B (o texto no ar é
    o da B); um anúncio da A não entra, um da B entra."""
    pag_a = "https://shopee.com.br/m/pagina-a"
    link_a = familia.chave_link("shopee", pag_a)
    link_b = familia.chave_link("shopee", "https://shopee.com.br/m/pagina-b")
    out = {}

    async def cena(c, rot, slug_candidato):
        a = real(PROMOTOM, "Cupons Shopee\n\n-Resgate aqui:\n1 https://s.shopee.com.br/x1",
                 [canonica("pagina-a", P_PROM)])
        await E.pub(a, score=3)
        mid = E.principal_de(c, a)
        b = real(FADA, "🚨 Novos Cupons Shopee liberados agora\n\n✅ Resgate aqui:\n"
                       "https://s.shopee.com.br/x2", [canonica("pagina-b", P_FADA)])
        await E.pub(b, score=9)                       # EVOLUI: no ar, a página B
        with _db() as db:                             # a página A só na POSSE
            db.execute("INSERT OR REPLACE INTO oferta_index(identity,msg_id_dest,ts)"
                       " VALUES(?,?,?)", (link_a, mid, 0.0))
        from database import db_ofertas_de_post
        out[rot + ".preparo"] = (E.principal_de(c, b) == mid
                                 and link_a in db_ofertas_de_post(mid)
                                 and link_a not in db_exibida(mid)
                                 and link_b in db_exibida(mid))
        v30 = ["shopee|cupb|v:30-299", "shopee|cupb|v:90-899"]
        out[rot + ".obsoleta_a"] = familia.adocao_obsoleta(mid, v30, link_a)
        out[rot + ".obsoleta_b"] = familia.adocao_obsoleta(mid, v30, link_b)
        n = real(SAMUEL, RICO.replace("AAGNE4pfS9", "x3"),
                 [canonica(slug_candidato, P_SAM)])
        await E.pub(n, score=10)
        out[rot + ".junto"] = E.principal_de(c, n) == mid
        out[rot + ".posts"] = len(D._posts(c))

    E.cenario(lambda c: cena(c, "A", "pagina-a"))
    E.cenario(lambda c: cena(c, "B", "pagina-b"))
    r.check(out["A.preparo"] and out["B.preparo"], "10.pagina_a_so_na_posse", str(out))
    r.check(not out["A.junto"] and out["A.posts"] == 2,
            "10.pagina_antiga_na_posse_nao_adota", str(out))
    r.check(out["B.junto"] and out["B.posts"] == 1,
            "10.pagina_exibida_igual_adota", str(out))
    r.check(out["A.obsoleta_a"] is True and out["A.obsoleta_b"] is False,
            "10.revalidacao_so_pela_pagina_exibida", str(out))


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "ADOÇÃO POR PÁGINA · genérico × assinatura só com a mesma página"))
