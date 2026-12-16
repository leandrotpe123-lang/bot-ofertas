"""
AMAZON "CAÇA AO TESOURO PRIME" × "CUPOM R$ 20 EM R$ 60" — o mesmo cupom
em dois posts, e uma campanha DIFERENTE escondida no post errado.

Produção (logs da Railway, textos das prévias públicas):

13/11 (post 37649, apagado pelo dono):
  12:08 Promotom 114324 "Cupom R$ 20 em R$ 60 Amazon" → link para a HOME
        `identity=amazon|cupb|geral` (o benefício "R$ 20 em R$ 60", sem
        "OFF", não era lido) → post 37649.
  12:11 Fada 18591 "Caça ao Tesouro Prime … ganhe um cupom R$20 OFF em
        R$60" → HOME → `identity=amazon|url|https://www.amazon.com.br?tag=…`
        → post 37650 (nada em comum com o 37649: chaves diferentes).
  12:29 Samuel 127764 "Cupom R$ 20 em R$ 60 Amazon … Faça as missões e
        ganhe um cupom R$20 OFF em R$60" → `cupb|v:20-60` → post 37654:
        o MESMO cupom pela terceira vez.
  12:38–12:40 a "Nova Roleta Amazon" (Fada 18593, Samuel 127770,
        Promotom 114327), campanha DIFERENTE e também com link para a
        home, casou pela chave da home com o 37650 e foi DESCARTADA
        (SCORE_NAO_EVOLUI) — escondida dentro do post da Caça ao Tesouro
        por uma hora. Nos 7 dias de log, a chave da home fez 3 casamentos
        de mensagem nova: os 3 errados (esses).
14/11 (37859 × 37862):
  21:19 Fada 18624 Caça ao Tesouro → HOME (37859); editada às 21:25 para a
        página da campanha `b?node=223186559011`.
  21:40 Promotom 114412 "Cupom R$ 20 em R$ 60 Amazon" (1: a página,
        2: a home) → `cupb|geral` → post 37862; o Samuel 127921 entrou
        nele. Mesma página, mesmo benefício, dois posts.

Causas e regras (genéricas, sem nome de plataforma):
  · a RAIZ do domínio nunca é identidade (normalizacao_identidade:
    derivar_ancora_url) — é só ponto de encontro (derivar_pagina_raiz);
  · "Cupom R$ X em R$ Y" é benefício (assunto_oferta: valor + mínimo);
  · a ponte cupom × evento (familia.encontro_por_destino) aceita o evento
    sem página própria (link só para a raiz): mesma página exibida +
    benefício PROVADO igual + outra fonte + um único candidato.

  01  leitura: natureza, chave, página exibida e benefício de cada mensagem
  02  13/11 real: um post do cupom (3 fontes), a Roleta nunca dentro dele —
      ordem de produção, inversa e simultânea
  03  14/11 real, com a edição da Fada (home → página): um post — 3 ordens
  04  negativos: benefício diferente, códigos diferentes, página com dois
      cupons, mesmo benefício em páginas diferentes, sem benefício,
      mesma fonte, dois candidatos (ambiguidade), produto × cupom-veículo
  05  rastreio diferente na mesma página (pela afiliação real): uma chave

    python tests/test_caca_ao_tesouro.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, cenario, msg, publicar)
from _harness_e5 import rodar                                   # noqa: E402
from database import db_get_post, db_ofertas_de_post            # noqa: E402
from pipeline import cupom_lancamento, origem                   # noqa: E402
from pipeline.assunto_oferta import assinatura_do_beneficio     # noqa: E402
from pipeline import publicacao                                 # noqa: E402
from pipeline.enriquecimento import enriquecer, enriquecer_edicao  # noqa: E402
from pipeline.montagem import montar                            # noqa: E402
from pipeline.natureza import natureza                          # noqa: E402
from pipeline.normalizacao_identidade import (                  # noqa: E402
    derivar_ancora_url, derivar_pagina_raiz)
from plataformas.amazon import _construir_url_afiliada          # noqa: E402

AMZ = "amazon"
HOME = "https://www.amazon.com.br?tag=fullpromotion02-20"
NODE = "https://www.amazon.com.br/b?node=223186559011&tag=fullpromotion02-20"
OUTRA = "https://www.amazon.com.br/b?node=212240946011&tag=fullpromotion02-20"
FUMOTOM = -1003775401737

PRIME = "https://www.amazon.com.br/amazonprime?tag=fullpromotion02-20"

# 13/11 — textos exatos das prévias públicas
P_114324 = "Cupom R$ 20 em R$ 60 Amazon\n\nhttps://link.amazon/B06oEQbwQ"
F_18591 = ("🔥 Caça ao Tesouro Prime (Selecionados)\n\nℹ️ Faça as missões e ganhe um "
           "cupom R$20 OFF em R$60\n\n👇 Procure o banner aqui:\nhttps://link.amazon/B0aDxHHx7")
S_127764 = ("🔥 Cupom R$ 20 em R$ 60 Amazon\n\nℹ️ Faça as missões e ganhe um cupom R$20 OFF "
            "em R$60\n\n 👇 Procure o banner aqui:\nhttps://amzn.to/4gbt4QN\n\nanúncio")
F_18593 = ("🚨 Nova Roleta Amazon\n\n-Procure o banner dela na página inicial (Contas "
           "selecionadas)\n\nhttps://link.amazon/B03qtYOvO")
S_127770 = ("🔥 Nova Roleta Amazon (Somente no APP )\n\n-Procure o banner dela na página "
            "inicial (Contas selecionadas)\n\nhttps://amzn.to/4gbt4QN\n\nanúncio")
P_114327 = "Roleta Amazon\n\nhttps://link.amazon/B0cFKF6VO"
# 14/11
F_18624 = ("🔥 Caça ao Tesouro Prime (Selecionados)\n\nℹ️ Faça as missões e ganhe um "
           "cupom R$20 OFF em R$60\n\nhttps://link.amazon/B0a4CNmC7")
P_114412 = ("Cupom R$ 20 em R$ 60 Amazon\n\n1 https://link.amazon/B09hdoRq2\n"
            "2 https://link.amazon/B06oEQbwQ")
S_127921 = ("🔥 Cupom R$ 20 em R$ 60 no APP Amazon\n\n1. https://amzn.to/4eCyViz\n"
            "2. https://amzn.to/4gbt4QN\n\nanúncio")


async def _editar(n):
    await publicacao.enviar(await montar(n), n, enr=enriquecer_edicao(n), is_edit=True)


def _m(chat, texto, urls, cupons=(), msg_id=None):
    return msg(chat, texto, urls_longas=urls, cupons=cupons, plat=AMZ, msg_id=msg_id)


def _post(n):
    return origem.consultar(n.chat, n.msg_id)


def _texto(p):
    return (db_get_post(p) or {}).get("texto") or ""


async def _publicar_em(ordem, ns):
    if ordem == "juntos":
        await asyncio.gather(*(publicar(n) for n in ns))
    else:
        for n in (ns if ordem == "producao" else ns[::-1]):
            await publicar(n)


def test_01_leitura(r):
    """O que cada mensagem real é, com o código novo."""
    casos = {
        "promotom_114324": (P_114324, [HOME], "cupom", ["amazon|cupb|v:20-60"]),
        "fada_18591": (F_18591, [HOME], "evento", None),
        "samuel_127764": (S_127764, [HOME], "cupom", ["amazon|cupb|v:20-60"]),
        "samuel_127770_roleta": (S_127770, [HOME], "evento", None),
        "fada_18624": (F_18624, [NODE], "evento", [f"amazon|url|{NODE}"]),
        "promotom_114412": (P_114412, [NODE, HOME], "cupom", ["amazon|cupb|v:20-60"]),
    }
    for rot, (t, urls, nat, ofertas) in casos.items():
        n = _m(FADA, t, urls)
        e = enriquecer(n)
        r.check(natureza(n) == nat, f"01.{rot}.natureza", natureza(n))
        if ofertas is not None:
            r.check(e.ofertas == ofertas, f"01.{rot}.chave", str(e.ofertas))
        else:   # evento sem página própria: identidade de TEXTO, nunca a home
            r.check(len(e.ofertas) == 1 and "|txt|" in e.ofertas[0], f"01.{rot}.chave_texto",
                    str(e.ofertas))
        r.check(all("amazon.com.br?" not in k for k in e.ofertas), f"01.{rot}.home_nao_e_chave",
                str(e.ofertas))
    for rot, t in (("promotom_114324", P_114324), ("fada_18591", F_18591),
                   ("samuel_127764", S_127764), ("promotom_114412", P_114412),
                   ("samuel_127921", S_127921)):
        r.check(assinatura_do_beneficio(t) == ("v:20-60",), f"01.{rot}.beneficio",
                str(assinatura_do_beneficio(t)))
    r.check(assinatura_do_beneficio(S_127770) == (), "01.roleta_sem_beneficio")
    # o VALOR DO CUPOM ("Cupom R$ 20", "cupom de R$ 50") não é preço de
    # item — só na mesma linha: o preço do produto na linha de baixo de
    # "use o cupom" continua preço (Promotom 109503, corpus de 2 anos)
    from pipeline.assunto_oferta import tem_preco_de_item
    r.check(not tem_preco_de_item(P_114324) and not tem_preco_de_item(
        "Vai sair um cupom de R$20, preparem o carrinho"), "01.valor_do_cupom_nao_e_preco")
    r.check(tem_preco_de_item(
        "2x Azeite De Oliva Virgem Andorinha Vidro 500ml\n\n-Somente no APP Magalu. Add 2x e "
        "use o cupom\n\nR$ 38\n-CUPOM: CUPOMDIAAZEITE\n\nhttps://cutt.ly/oyl5uUpS"),
        "01.preco_abaixo_de_use_o_cupom_continua_preco")
    pf = lambda t: cupom_lancamento.perfil(t, AMZ)                      # noqa: E731
    r.check(cupom_lancamento.compativeis(pf(F_18591), pf(P_114324)) == "igual",
            "01.caca_x_cupom_igual")
    r.check(cupom_lancamento.compativeis(pf(S_127770), pf(P_114324)) != "igual",
            "01.roleta_x_cupom_nao_igual")
    # a raiz: nunca identidade; é a página exibida quando é só ela
    r.check(derivar_ancora_url([HOME]) == "" and derivar_pagina_raiz([HOME]) != "",
            "01.raiz_so_ponto_de_encontro")
    # a raiz com e sem a barra final é a MESMA vitrine (e não é âncora)
    com_barra = "https://www.amazon.com.br/?tag=fullpromotion02-20"
    r.check(derivar_ancora_url([com_barra]) == ""
            and derivar_pagina_raiz([com_barra]) == derivar_pagina_raiz([HOME]),
            "01.raiz_com_barra_e_a_mesma_vitrine",
            f"{derivar_ancora_url([com_barra])!r} {derivar_pagina_raiz([com_barra])!r}")
    r.check(derivar_ancora_url([NODE, HOME]) != "" and derivar_pagina_raiz([NODE, HOME]) == "",
            "01.pagina_propria_vence_a_raiz")
    # posicional: o PRIMEIRO link é o destino; na raiz, a mensagem não tem
    # página própria — a âncora nunca pula para o link seguinte (anúncio)
    r.check(derivar_ancora_url([HOME, PRIME]) == "" and derivar_pagina_raiz([HOME, PRIME]) != "",
            "01.raiz_primeiro_nao_pula_para_o_anuncio")


def _dia_13(ordem):
    out = {}

    async def corpo(c):
        cupom = [_m(PROMOTOM, P_114324, [HOME]), _m(FADA, F_18591, [HOME]),
                 _m(SAMUEL, S_127764, [HOME])]
        roleta = [_m(FADA, F_18593, [HOME]), _m(SAMUEL, S_127770, [HOME]),
                  _m(PROMOTOM, P_114327, [HOME])]
        if ordem == "evento_primeiro":
            # a Caça ao Tesouro (evento, sem página própria) antes de
            # qualquer cupom: é o cupom que acha o post do evento
            cupom = [cupom[1], cupom[0], cupom[2]]
            await _publicar_em("producao", cupom + roleta)
        else:
            await _publicar_em(ordem, cupom + roleta)
        out["cupom"] = [_post(n) for n in cupom]
        out["roleta"] = [_post(n) for n in roleta]
        p = out["cupom"][0]
        out["texto"] = _texto(p)
        out["chaves"] = sorted(db_ofertas_de_post(p) or [])
        out["novos"] = c.novos
    cenario(corpo)
    return out


def test_02_dia_13_um_post_e_a_roleta_fora(r):
    for ordem in ("producao", "evento_primeiro", "inversa", "juntos"):
        o = _dia_13(ordem)
        um = set(o["cupom"])
        r.check(len(um) == 1 and None not in um, f"02.{ordem}.um_post_do_cupom", str(o["cupom"]))
        r.check(not (set(o["roleta"]) & um) and None not in o["roleta"],
                f"02.{ordem}.roleta_publicada_e_fora", f"cupom={o['cupom']} roleta={o['roleta']}")
        r.check("R$" in o["texto"] and "20" in o["texto"] and "60" in o["texto"]
                and "Roleta" not in o["texto"], f"02.{ordem}.texto_final", o["texto"][:80])
        r.check("amazon|cupb|v:20-60" in o["chaves"], f"02.{ordem}.identidade_final",
                str(o["chaves"]))
        r.check(len(set(o["roleta"])) == 1, f"02.{ordem}.roleta_um_post_pelo_titulo",
                str(o["roleta"]))


def _dia_14(ordem):
    out = {}

    async def corpo(c):
        fada = _m(FADA, F_18624, [NODE])
        ns = [fada, _m(PROMOTOM, P_114412, [NODE, HOME]), _m(SAMUEL, S_127921, [HOME])]
        if ordem == "producao_com_edicao":
            # como em produção: a Fada saiu com a home e editou para a página
            await publicar(_m(FADA, F_18624, [HOME], msg_id=fada.msg_id))
            await _editar(fada)
            for n in ns[1:]:
                await publicar(n)
        else:
            await _publicar_em(ordem, ns)
        out["posts"] = [_post(n) for n in ns]
        p = out["posts"][0]
        out["texto"] = _texto(p)
        out["chaves"] = sorted(db_ofertas_de_post(p) or [])
        out["novos"] = c.novos
    cenario(corpo)
    return out


def test_03_dia_14_um_post(r):
    for ordem in ("producao_com_edicao", "producao", "inversa", "juntos"):
        o = _dia_14(ordem)
        r.check(len(set(o["posts"])) == 1 and o["novos"] == 1, f"03.{ordem}.um_post",
                f"posts={o['posts']} novos={o['novos']}")
        r.check(f"amazon|url|{NODE}" in o["chaves"] and "amazon|cupb|v:20-60" in o["chaves"],
                f"03.{ordem}.identidade_final", str(o["chaves"]))
        r.check("R$" in o["texto"] and "60" in o["texto"], f"03.{ordem}.texto_final",
                o["texto"][:80])


def test_03b_segundo_dia_herda_a_chave_do_post_encerrado(r):
    """Replay da semana (14/11): a chave `cupb|v:20-60` ainda pertencia ao
    post de 13/11, de ciclo ENCERRADO. O Promotom entrou no post vivo da
    Fada pela ponte (texto não evoluiu); o post vivo não aprendeu a chave
    (a absorção tratava o morto como dono) e o Samuel, só com a chave,
    abriu um post NOVO. A busca já não enxerga post morto (db_overlap_posts);
    a absorção usa a mesma régua de vida: herda a chave do morto, nunca a
    de um vivo."""
    from database import _db
    out = {}

    async def corpo(c):
        ontem = _m(SAMUEL, S_127764, [HOME])
        await publicar(ontem)
        p_ontem = _post(ontem)
        with _db() as db:                       # o ciclo de 13/11 acabou
            db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?",
                       (1.0, p_ontem))
        fada = _m(FADA, F_18624, [NODE])
        await publicar(fada)
        prom = _m(PROMOTOM, P_114412, [NODE, HOME])
        await publicar(prom)                     # entra pela ponte, sem evoluir
        sam = _m(SAMUEL, "🔥 Cupom R$ 20 em R$ 60 no APP Amazon\n\n2. https://x/9", [HOME])
        await publicar(sam)                      # só a chave cupb|v:20-60
        out["p"] = [p_ontem, _post(fada), _post(prom), _post(sam)]
    cenario(corpo)
    p = out["p"]
    r.check(p[1] == p[2] == p[3] and p[0] != p[1], "03b.um_post_no_segundo_dia", str(p))
    # nunca rouba de um VIVO: o post de ontem ainda vivo continua dono
    out = {}

    async def corpo2(c):
        vivo = _m(SAMUEL, S_127764, [HOME])
        await publicar(vivo)
        fada = _m(FADA, F_18624, [NODE])
        await publicar(fada)
        prom = _m(PROMOTOM, P_114412, [NODE, HOME])
        await publicar(prom)
        out["p"] = [_post(vivo), _post(fada), _post(prom)]
        from database import db_ofertas_de_post
        out["dono"] = "amazon|cupb|v:20-60" in (db_ofertas_de_post(_post(vivo)) or [])
    cenario(corpo2)
    r.check(out["dono"], "03b.vivo_continua_dono", str(out))
    # no banco: dono FUNDIDO é órfão (mesma régua de db_overlap_posts);
    # dono vivo nunca perde a âncora
    from database import db_absorver_ofertas, db_ofertas_de_post
    out = {}

    async def corpo3(c):
        a1 = _m(SAMUEL, S_127764, [HOME])
        b1 = _m(FADA, F_18624, [NODE])
        for n in (a1, b1):
            await publicar(n)
        pa, pb = _post(a1), _post(b1)
        k = "amazon|cupb|v:20-60"
        out["vivo"] = db_absorver_ofertas(pb, [k], herdar_de_morto=True)
        with _db() as db:
            db.execute("UPDATE post_estado SET fused_into=? WHERE msg_id_dest=?", (pb, pa))
        out["sem_prova"] = db_absorver_ofertas(pb, [k])          # caminho comum: não herda
        out["fundido"] = db_absorver_ofertas(pb, [k], herdar_de_morto=True)
        out["dono_final"] = k in (db_ofertas_de_post(pb) or [])
    cenario(corpo3)
    r.check(out["vivo"] == 0 and out["sem_prova"] == 0 and out["fundido"] == 1
            and out["dono_final"],
            "03b.fundido_e_orfao_vivo_nunca", str(out))


ML_18642 = ("🔥 Cupom R$40 OFF Mercado Livre\n\n⏰ Resgate até às 23h59 e use após meia-noite\n\n"
            "🚨🚨 Tutorial:\n1. Entre no APP 👇\nhttps://meli.la/1gmNM6F\n2. Clique em “Mais” no "
            "rodapé do app\n3. Depois “Cupons Black Friday\"\n4. Resgate o cupom")
ML_127976 = ("🔥 Próximo Cupom R$ 40 OFF em R$ 199 Mercado Livre\n\n⚠️ Resgate agora e use "
             "MEIA-NOITE\n\n⭐️ Tutorial para resgate:\n1. Entre no APP do Meli aqui: "
             "https://meli.la/2YF9dni\n2. Clique em “Mais” no rodapé do app\n3. Depois “Cupons "
             "Black Friday\"\n4. Resgate o cupom\n\nanúncio")
ML_114433 = ("Próximo Cupom R$ 40 OFF em R$ 199 Mercado Livre\n\n•Tutorial para resgate:\n1 Entre "
             "no APP do Meli aqui: https://meli.la/1M4yad2\n2 Clique em \"Mais\" no rodapé do APP\n"
             "3 Depois clique em \"Cupons Black Friday\"\n4 Resgate o cupom")


def test_03c_fora_da_ponte_nada_muda(r):
    """A herança da âncora de dono morto é SÓ do encontro por destino.
    Medido no replay da semana: herdar em todo caminho fazia a família por
    chave atravessar a janela da Frente M — o ML "Próximo Cupom R$ 40 OFF"
    do Promotom 114433 (16/11 01:46) entrava, 55 min depois, no post das
    00:50 (o caso 37948, cuja janela é decisão do dono), porque a âncora
    `cupb|proximo` de um post antigo passava para o post vivo."""
    import config
    from database import _db
    antigo = getattr(config, "CUPOM_MODO", None)
    config.CUPOM_MODO = "ATIVO"
    out = {}

    def recuar(seg):
        with _db() as db:
            db.execute("UPDATE post_estado SET janela_fim = janela_fim - ?, ts = ts - ?",
                       (seg, seg))

    async def corpo(c):
        velho = msg(SAMUEL, ML_127976, plat="mercadolivre")
        await publicar(velho)                       # o "próximo" de ontem
        recuar(2 * 86400)
        f = msg(FADA, ML_18642, plat="mercadolivre")
        await publicar(f)
        recuar(180)
        s = msg(SAMUEL, ML_127976, plat="mercadolivre")
        await publicar(s)                           # Frente M: mesmo lançamento
        recuar(52 * 60)
        p = msg(PROMOTOM, ML_114433, plat="mercadolivre")
        await publicar(p)                           # 55 min depois
        out["p"] = [_post(f), _post(s), _post(p)]
    try:
        cenario(corpo)
    finally:
        config.CUPOM_MODO = antigo
    p = out["p"]
    r.check(p[0] == p[1] and p[2] != p[0], "03c.ml_55_min_como_hoje", str(p))


def _par(ordem, a, b):
    """Dois posts? (True = separados)."""
    out = {}

    async def corpo(c):
        await _publicar_em(ordem, [a, b])
        out["sep"] = _post(a) != _post(b)
        out["publicadas"] = None not in (_post(a), _post(b))
    cenario(corpo)
    return out


def test_04_negativos(r):
    EV = F_18624                                                      # evento R$20/R$60
    casos = {
        "beneficio_diferente": (_m(FADA, EV, [NODE]),
                                lambda: _m(PROMOTOM, "Cupom R$ 30 em R$ 100 Amazon\n\nhttps://x/1",
                                           [NODE])),
        "mesmo_beneficio_outra_pagina": (_m(FADA, EV, [NODE]),
                                         lambda: _m(PROMOTOM, P_114324, [OUTRA])),
        "pagina_x_raiz": (_m(FADA, EV, [NODE]), lambda: _m(PROMOTOM, P_114324, [HOME])),
        "sem_beneficio": (_m(FADA, "🔥 Caça ao Tesouro Prime (Selecionados)\n\n👇 Procure o "
                                   "banner aqui:\nhttps://x/2", [NODE]),
                          lambda: _m(PROMOTOM, P_114324, [NODE])),
        "sem_beneficio_na_raiz": (_m(FADA, F_18593, [HOME]), lambda: _m(PROMOTOM, P_114324, [HOME])),
        "mesma_fonte": (_m(FADA, EV, [NODE]), lambda: _m(FADA, P_114324, [NODE])),
    }
    for rot, (a, fb) in casos.items():
        for ordem in ("producao", "inversa"):
            o = _par(ordem, a, fb())
            r.check(o["sep"] and o["publicadas"], f"04.{rot}.{ordem}.dois_posts", str(o))
    # códigos diferentes na mesma página: nunca no mesmo post, com o evento
    # da página no meio (que pode juntar com UM deles, nunca com os dois)
    for ordem in ("producao", "inversa", "juntos"):
        out = {}

        async def corpo(c):
            ns = [_m(FADA, EV, [NODE]),
                  _m(PROMOTOM, "Cupom Amazon R$ 20 OFF em R$ 60: CACA20\n\nhttps://x/3", [NODE],
                     cupons=["CACA20"]),
                  _m(SAMUEL, "Cupom Amazon R$ 20 OFF em R$ 60: OUTRO20\n\nhttps://x/4", [NODE],
                     cupons=["OUTRO20"])]
            await _publicar_em(ordem, ns)
            out["p"] = [_post(n) for n in ns]
        cenario(corpo)
        r.check(out["p"][1] != out["p"][2] and None not in out["p"],
                f"04.codigos_diferentes.{ordem}", str(out["p"]))
    # página com dois cupons: o evento R$20/R$60 só junta com o R$20/R$60
    for ordem in ("producao", "inversa", "juntos"):
        out = {}

        async def corpo(c):
            ns = [_m(PROMOTOM, P_114412, [NODE, HOME]),
                  _m(SAMUEL, "🔥 Cupom R$ 30 em R$ 100 Amazon\n\nhttps://x/5", [NODE]),
                  _m(FADA, EV, [NODE])]
            await _publicar_em(ordem, ns)
            out["p"] = [_post(n) for n in ns]
        cenario(corpo)
        p = out["p"]
        r.check(p[0] == p[2] and p[1] != p[0], f"04.pagina_com_dois_cupons.{ordem}", str(p))
    # controle: UM evento sem página própria e depois o cupom → um post
    # (o cupom acha o evento pela página que ele exibe, a raiz)
    out = {}

    async def corpo(c):
        e1 = _m(FADA, F_18591, [HOME])
        cup = _m(PROMOTOM, P_114324, [HOME])
        for n in (e1, cup):
            await publicar(n)
        out["p"] = [_post(e1), _post(cup)]
    cenario(corpo)
    r.check(out["p"][0] == out["p"][1], "04.um_candidato_junta", str(out["p"]))
    # dois candidatos aceitos: ambiguidade → post novo, nenhum escolhido
    out = {}

    async def corpo(c):
        e1 = _m(FADA, F_18591, [HOME])
        e2 = _m(FUMOTOM, "🔥 Missões Prime (Selecionados)\n\nℹ️ Complete as tarefas e ganhe um "
                         "cupom R$20 OFF em R$60\n\nhttps://x/6", [HOME])
        cup = _m(PROMOTOM, P_114324, [HOME])
        for n in (e1, e2, cup):
            await publicar(n)
        out["p"] = [_post(n) for n in (e1, e2, cup)]
        out["nat"] = [natureza(n) for n in (e1, e2, cup)]
    cenario(corpo)
    p = out["p"]
    r.check(out["nat"] == ["evento", "evento", "cupom"] and len(set(p)) == 3,
            "04.dois_candidatos_ambiguo", f"{p} {out['nat']}")
    # produto (SKU) × cupom com link-veículo do produto: nunca o mesmo post
    out = {}

    async def corpo(c):
        dp = "https://www.amazon.com.br/dp/B09B8V1LZ3"
        prod = _m(FUMOTOM, "🔥 Echo Dot 5ª geração\n\n💰 R$ 299\n\nhttps://x/7", [dp])
        cup = _m(SAMUEL, "🔥 Cupom R$ 20 em R$ 60 Amazon\n\n⭐️ Teste aqui:\nhttps://x/8", [dp])
        for n in (prod, cup):
            await publicar(n)
        out.update(p=[_post(prod), _post(cup)], t=_texto(_post(prod)), nat=natureza(cup))
    cenario(corpo)
    r.check(out["p"][0] != out["p"][1] and out["nat"] == "cupom"
            and "Echo Dot" in out["t"] and "Cupom" not in out["t"],
            "04.produto_x_cupom_veiculo", f"{out['p']} {out['nat']} {out['t'][:40]}")


def test_05_rastreio_diferente_mesma_pagina(r):
    """A afiliação real (adaptador) tira o rastreio e a tag da fonte: a
    mesma página com parâmetros diferentes dá a MESMA chave e um post."""
    variantes = [
        "https://www.amazon.com.br/b?node=223186559011&tag=promotom05-20&ref_=abc&pf_rd_r=XYZ",
        "https://www.amazon.com.br/b/?node=223186559011&tag=fada-20&linkCode=ll2&ref=as_li_ss_tl",
        "https://www.amazon.com.br/b?ie=UTF8&node=223186559011&tag=samuel-20&ascsubtag=x",
    ]
    canonicas = [_construir_url_afiliada(u) for u in variantes]
    chaves = {derivar_ancora_url([u]) for u in canonicas}
    r.check(len(chaves) == 1 and "node=223186559011" in next(iter(chaves)),
            "05.uma_chave", str(chaves))
    r.check(derivar_ancora_url([_construir_url_afiliada(
        "https://www.amazon.com.br/b?node=212240946011&tag=x-20")]) not in chaves,
        "05.outra_pagina_outra_chave")
    out = {}

    async def corpo(c):
        a = _m(FADA, F_18624, [canonicas[0]])
        b = _m(PROMOTOM, P_114324, [canonicas[1]])
        cc = _m(SAMUEL, S_127764, [canonicas[2]])
        for n in (a, b, cc):
            await publicar(n)
        out["p"] = [_post(n) for n in (a, b, cc)]
    cenario(corpo)
    r.check(len(set(out["p"])) == 1, "05.um_post", str(out["p"]))


# 19/11 03:00 — começo da Black Friday (logs: post 38633, identity url|home)
F_18712 = ("🚨🚨 COMEÇOU! Black Friday Amazon\n\nhttps://link.amazon/B024a57KU\n\n🎁 Ganhe 30 dias "
           "de Prime (Teste Grátis): https://link.amazon/B05CFoCpW")
S_128470 = ("🔥 🔥 COMEÇOU! Black Friday Amazon\n\nhttps://amzn.to/4gbt4QN\n\n⭐️  Ganhe 30 dias de "
            "Prime (Teste Grátis): https://amzn.to/4nnzcIc\n\nanúncio")


def test_06_vitrine_prova_pelo_titulo(r):
    """A raiz é VITRINE: serve todas as campanhas. Dois eventos que só
    apontam para ela juntam quando o TÍTULO prova a mesma campanha (a régua
    do container da live), de outra fonte, candidato único. Produção de
    19/11 03:00: "COMEÇOU! Black Friday Amazon" (Fada 18712 × Samuel 128470)
    é UM post — sem a régua, viraria dois. O link do Prime (anúncio, na 2ª
    linha) nunca é a âncora: duas campanhas diferentes com o mesmo anúncio
    não juntam."""
    for ordem in ("producao", "inversa", "juntos"):
        out = {}

        async def corpo(c):
            ns = [_m(FADA, F_18712, [HOME, PRIME]), _m(SAMUEL, S_128470, [HOME, PRIME])]
            await _publicar_em(ordem, ns)
            out["p"] = [_post(n) for n in ns]
            out["novos"] = c.novos
        cenario(corpo)
        r.check(len(set(out["p"])) == 1 and out["novos"] == 1, f"06.comecou.{ordem}.um_post",
                str(out))
    # campanhas diferentes com o MESMO anúncio do Prime e a home: nunca juntam
    for ordem in ("producao", "inversa"):
        o = _par(ordem, _m(FADA, F_18712, [HOME, PRIME]),
                 _m(SAMUEL, "🔥 Nova Roleta Amazon (Somente no APP )\n\nhttps://amzn.to/4gbt4QN\n\n"
                            "⭐️ Ganhe 30 dias de Prime: https://amzn.to/4nnzcIc", [HOME, PRIME]))
        r.check(o["sep"] and o["publicadas"], f"06.anuncio_do_prime_nao_junta.{ordem}", str(o))
    # cupom nunca junta por título: "Cupom Amazon" com código × "Cupom Amazon"
    # evento da vitrine, benefícios diferentes
    for ordem in ("producao", "inversa"):
        o = _par(ordem, _m(FADA, "🚨 Cupom Amazon\n\nGanhe R$ 30 em compras acima de R$ 150\n\n"
                                 "https://link.amazon/x", [HOME]),
                 _m(SAMUEL, "🔥 Cupom Amazon\n\n🎟 R$ 150 OFF em R$ 1499: BLACK150\n\n⭐️ Teste aqui:\n"
                            "https://amzn.to/4gbt4QN", [HOME], cupons=["BLACK150"]))
        r.check(o["sep"] and o["publicadas"], f"06.cupom_nao_junta_por_titulo.{ordem}", str(o))
    # mesma fonte: liberação nova (a Caça ao Tesouro do dia seguinte)
    # (corpo diferente, título igual; o texto idêntico repetido é outra
    # regra, a impressão digital do texto)
    o = _par("producao", _m(FADA, F_18591, [HOME]), _m(FADA, F_18624, [HOME]))
    r.check(o["sep"], "06.mesma_fonte_nao_junta_pelo_titulo", str(o))
    o = _par("producao", _m(FADA, F_18591, [HOME]), _m(SAMUEL, F_18624, [HOME]))
    r.check(not o["sep"], "06.outra_fonte_mesmo_titulo_junta", str(o))
    # dois posts da vitrine com o mesmo título (a mesma fonte postou duas
    # vezes: liberação nova): a 3ª fonte é AMBÍGUA — nenhum é escolhido
    out = {}

    async def corpo(c):
        a1 = _m(FADA, F_18712, [HOME, PRIME])
        a2 = _m(FADA, "🚨 COMEÇOU! Black Friday Amazon\n\nCorre que tem desconto em tudo\n\n"
                      "https://link.amazon/y", [HOME])
        s1 = _m(SAMUEL, S_128470, [HOME, PRIME])
        for n in (a1, a2, s1):
            await publicar(n)
        out["p"] = [_post(a1), _post(a2), _post(s1)]
    cenario(corpo)
    r.check(len(set(out["p"])) == 3, "06.dois_com_o_mesmo_titulo_ambiguo", str(out["p"]))


def test_07_revisao_de_seguranca(r):
    """Os 4 pontos da revisão de 19/11 (e o furo mais fundo que ela revelou).

    a) TÍTULO SÓ NA VITRINE: a busca por título exige que a página exibida
       seja a raiz — verificado na própria página, não inferido da
       identidade de texto.
    b) TÍTULO NUNCA POR CIMA DE BENEFÍCIO EM CONFLITO: as fontes reciclam o
       título; duas edições da "Caça ao Tesouro" com cupons diferentes são
       duas promoções. Antes, nem chegavam à ponte: a impressão digital do
       texto ignora valores e as duas tinham a MESMA chave — a 2ª sumia
       como DUP_SILENCIOSO (furo da `main`). Com benefício declarado, a
       assinatura entra na chave de texto.
    c) HERANÇA SÓ PELA PROVA DE BENEFÍCIO: quem entra pela vitrine por
       título não herda âncora de post encerrado.
    d) "CUPOM R$ X EM R$ Y" NA MESMA LINHA: assinatura e leitura concordam."""
    from database import _db, db_ofertas_de_post
    from pipeline import familia
    from pipeline.assunto_oferta import beneficios_declarados
    from pipeline.identidade_oferta import identidades
    from utils.hashes import _fp4
    from utils.textos import _alma
    CACA_50 = F_18591.replace("R$20 OFF em R$60", "R$50 OFF em R$250")
    CACA_MIN = F_18591.replace("R$20 OFF em R$60", "R$20 OFF em R$100")

    # a) vitrine explícita — chamada direta à ponte com identidade de texto
    #    e página ESPECÍFICA: a busca por título não acontece
    out = {}

    async def corpo_a(c):
        ev = _m(SAMUEL, F_18624, [NODE])               # post url|página
        await publicar(ev)
        txt = ["amazon|txt|0123456789abcdef0123456789abcdef"]
        no_node = familia.encontro_por_destino(txt, derivar_ancora_url([NODE]), F_18591,
                                               FADA, 1)
        ev2 = _m(SAMUEL, F_18624, [HOME])               # post na vitrine
        await publicar(ev2)
        na_raiz = familia.encontro_por_destino(txt, derivar_pagina_raiz([HOME]), F_18591,
                                               FADA, 2)
        out.update(no_node=no_node, na_raiz=na_raiz, p2=_post(ev2))
    cenario(corpo_a)
    r.check(out["no_node"] is None, "07a.pagina_especifica_nao_usa_titulo", str(out))
    r.check(out["na_raiz"] == (out["p2"], familia.PROVA_TITULO), "07a.vitrine_usa_titulo",
            str(out))

    # b) mesma vitrine, mesmo título, benefício em conflito → nunca juntam
    for rot, outro in (("valor", CACA_50), ("minimo", CACA_MIN)):
        for ordem in ("producao", "inversa", "juntos"):
            o = _par(ordem, _m(FADA, F_18591, [HOME]), _m(SAMUEL, outro, [HOME]))
            r.check(o["sep"] and o["publicadas"], f"07b.{rot}.{ordem}.dois_posts", str(o))
    # mesma vitrine, mesmo título, os dois declaram benefício e a leitura
    # ficou em DÚVIDA ("limie R$ 300"): a dúvida separa (régua do E4)
    duvida = F_18591.replace("R$20 OFF em R$60", "R$20 OFF em R$60\nlimie R$ 300")
    for ordem in ("producao", "inversa"):
        o = _par(ordem, _m(FADA, F_18591, [HOME]), _m(SAMUEL, duvida, [HOME]))
        r.check(o["sep"] and o["publicadas"], f"07b.duvida.{ordem}.dois_posts", str(o))
    # um lado sem benefício nenhum: o título decide sozinho (junta)
    sem = "🚨 Caça ao Tesouro Prime (Selecionados)\n\n👇 Procure o banner aqui:\nhttps://x/3"
    o = _par("producao", _m(FADA, F_18591, [HOME]), _m(SAMUEL, sem, [HOME]))
    r.check(not o["sep"], "07b.um_lado_sem_beneficio_junta", str(o))
    # ... e o positivo continua: mesmo título, mesmo benefício, outra fonte
    o = _par("inversa", _m(FADA, F_18591, [HOME]), _m(SAMUEL, F_18624, [HOME]))
    r.check(not o["sep"], "07b.mesmo_beneficio_junta", str(o))
    # a chave de texto: com benefício declarado, a assinatura entra; sem
    # benefício, é a de sempre, byte a byte
    k = lambda t: identidades(_m(FADA, t, [HOME]))[0]               # noqa: E731
    r.check(k(F_18591) != k(CACA_50) and k(F_18591) == k(F_18591.replace("🔥", "🚨")),
            "07b.chave_de_texto_com_beneficio")
    r.check(k(F_18593) == f"amazon|txt|{_fp4(_alma(F_18593))}", "07b.sem_beneficio_chave_de_sempre",
            k(F_18593))

    # c) herança: a vitrine por TÍTULO não herda âncora de post encerrado
    out = {}
    antigo_txt = "🔥 🔥 COMEÇOU! Black Friday Amazon\n\nhttps://amzn.to/4gbt4QN"

    async def corpo_c(c):
        ontem = _m(SAMUEL, antigo_txt, [HOME])
        await publicar(ontem)
        p_ontem = _post(ontem)
        chave = identidades(ontem)[0]
        with _db() as db:                                   # o ciclo de ontem acabou
            db.execute("UPDATE post_estado SET janela_fim=? WHERE msg_id_dest=?", (1.0, p_ontem))
        hoje = _m(FADA, F_18712, [HOME, PRIME])
        await publicar(hoje)
        de_novo = _m(SAMUEL, antigo_txt, [HOME])            # mesma chave do post encerrado
        await publicar(de_novo)
        p = _post(hoje)
        out.update(junta=_post(de_novo) == p, herdou=chave in (db_ofertas_de_post(p) or []),
                   dono=chave in (db_ofertas_de_post(p_ontem) or []))
    cenario(corpo_c)
    r.check(out["junta"] and not out["herdou"] and out["dono"],
            "07c.titulo_relaciona_mas_nao_herda", str(out))

    # d) parser: a mesma linha nas duas camadas
    entre_linhas = "Cupom R$ 20\n\nem R$ 60 Amazon\n\nhttps://x/9"
    depois_preco = "Cupom R$ 20 nas compras do app\nNotebook Lenovo em R$ 2.999\nhttps://x/8"
    r.check("v:20-60" not in assinatura_do_beneficio(entre_linhas), "07d.assinatura_nao_cruza_linha",
            str(assinatura_do_beneficio(entre_linhas)))
    r.check(not any(b.piso.valor == "60" for b in beneficios_declarados(entre_linhas)),
            "07d.leitura_nao_cruza_linha", str(beneficios_declarados(entre_linhas)))
    r.check(not any(a.endswith("-2999") for a in assinatura_do_beneficio(depois_preco)),
            "07d.preco_de_produto_depois_nao_e_minimo", str(assinatura_do_beneficio(depois_preco)))
    r.check(assinatura_do_beneficio(P_114324) == ("v:20-60",), "07d.mesma_linha_continua")
    r.check(any(b.piso.valor == "60" for b in beneficios_declarados(P_114324)),
            "07d.leitura_na_mesma_linha_continua")          # o controle do negativo acima


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "AMAZON CAÇA AO TESOURO × CUPOM R$ 20 EM R$ 60 · raiz não é identidade"))
