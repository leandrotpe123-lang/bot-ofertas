"""
REGRA DE FONTES — quem CRIA post, quem só soma e quem é só imagem.

Regra do dono (Léo, 12/12/2026):
  (a) cupom SEM código (toda âncora `<plat>|cupb|…`) só CRIA post se vier
      da Fada dos Cupons (config.CRIADORES_CUPOM_SEM_CODIGO); de qualquer
      outra fonte — Fada Promoções e Promotom inclusive — ele só SOMA num
      post que já existe. Campanha, cupom com código e produto seguem como
      antes: quem mandar primeiro cria;
  (b) o Samuel (config.FONTES_SO_IMAGEM) é SÓ IMAGEM: nunca cria post, nunca
      troca o texto de um post e nunca assume o post quando a chefe apaga.
      A imagem dele segue a política de mídia (midia_politica), intacta.

CASOS REAIS (logs da Railway, 05–12/12/2026; chats reais do GRUPO_ID):
  · Promotom 117443 (11/12 22:59 UTC), cupom sem código do ML, sem post
    vivo: criou o post 46713 e duplicou com a Fada;
  · Fada dos Cupons 19400/19396 (`mercadolivre|cupb|p:30`): cria;
  · Samuel, 06/12: 6 produtos viraram os posts 45252–45258;
  · Samuel EVOLUIU o texto de posts do Promotom (45808, 45916, 46295,
    46327) e teve a foto 118773 no post 110373 ([24423], PARCIAL);
  · sucessão: post 46363 (Promotom 117286 líder apaga; Fada dos Cupons
    19368 e Samuel 132604, o mais recente) — o Samuel assumiu e o score
    caiu 16→13; posts 45674 (Fada dos Cupons 19304 / Samuel 132181), 46703
    (Promotom 117436 / Samuel 132846) e 46747 (Fada dos Cupons 19412 /
    Samuel 132868) — só sobrou o Samuel, ele assumiu, e no 45674 o Léo
    apagou à mão 44 min depois.
Os textos completos não estão nos logs: o da 117443 é o trecho registrado
(a âncora aqui sai `mercadolivre|cupb|frete`; em produção, `…|proximos` —
para a regra basta que TODA âncora seja `cupb`); os produtos e os textos
da sucessão são sintéticos, com os ids, as fontes e a ordem reais.

  config  01  CRIADORES_CUPOM_SEM_CODIGO e FONTES_SO_IMAGEM
  criação 02  C1 Promotom 117443 sem post vivo → não cria (CUPOM_SEM_CODIGO)
          03  C2 Fada dos Cupons 19400/19396 → cria
          04  C3 Fada Promoções só `cupb` → não cria
          05  C4/C5/C6 Promotom com código, Promotom campanha, Fumotom
              produto → criam
          06  C7 Samuel, 6 produtos de 06/12 → nenhum post (FONTE_SO_IMAGEM)
          07  C8 Promotom `cupb` que casa post vivo da Fada → soma
          08  C9 Promotom `cupb` com "voltou" num post vivo → nenhum post novo

    python tests/test_regra_fontes.py
"""
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_cupom_sem_codigo as CS                              # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402

import config                                                   # noqa: E402
from pipeline import origem                                     # noqa: E402
from pipeline.enriquecimento import enriquecer                  # noqa: E402

PROMOTOM = str(config.GRUPO_ID["promotom"])
FUMOTOM = str(config.GRUPO_ID["fumotom"])
SAMUEL = str(config.GRUPO_ID["SamuelF3lipePromo"])
FADA_PROMOS = str(config.GRUPO_ID["fadapromos"])
FADA_CUPONS = str(config.GRUPO_ID["fadadoscupons"])


# ─────────────────────────────────────────────────────────────────
# Log do ENVIO (onde a publicação, a sucessão e a exclusão escrevem)
# ─────────────────────────────────────────────────────────────────
class _Linhas(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.linhas = []

    def emit(self, rec):
        self.linhas.append(rec.getMessage())


LOG = _Linhas()
logging.getLogger("ENVIO").addHandler(LOG)


def linhas(trecho):
    return [x for x in LOG.linhas if trecho in x]


def reservas():
    return linhas("[CRIACAO_RESERVADA]")


# ─────────────────────────────────────────────────────────────────
# Corpus
# ─────────────────────────────────────────────────────────────────
T_117443 = ("Próximos Cupons, resgate agora e use meia-noite\n\n"
            "•30% OFF Mercado Livre\nhttps://meli.la/1M4yad2\n\n"
            "•Frete Grátis Shopee\nhttps://s.shopee.com.br/6fjYWOYxbE")
T_FADA_P30 = "🔥 Cupom 30% OFF Mercado Livre\n\n✅ Resgate aqui:\nhttps://meli.la/2Fada30"
T_PROMOTOM_P30 = ("Próximos Cupons, resgate agora e use meia-noite\n\n"
                  "•30% OFF Mercado Livre\nhttps://meli.la/1M4yad2")
ML_SOCIAL = "https://www.mercadolivre.com.br/social/promotom?forceInApp=true"
PRODUTO = "https://shopee.com.br/product/338371559/{}"


def ml_cupb(chat, texto, msg_id=None):
    return CS.msg(chat, texto, urls_longas=[ML_SOCIAL], plat="mercadolivre",
                  msg_id=msg_id)


def produto(chat, item, texto=None, msg_id=None):
    return CS.msg(chat, texto or f"🔥 Produto {item}\n\n💵 R$ 99\n"
                  f"https://s.shopee.com.br/{item}",
                  urls_longas=[PRODUTO.format(item)], msg_id=msg_id)


def no_canal(c):
    return len(c.ids)


def cenario(corpo):
    LOG.linhas.clear()
    return CS.cenario(corpo)


# ══════════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════════
def test_01_config(r):
    r.check(config.CRIADORES_CUPOM_SEM_CODIGO == frozenset({FADA_CUPONS}),
            "01.criadores_cupom_sem_codigo", str(config.CRIADORES_CUPOM_SEM_CODIGO))
    r.check(config.FONTES_SO_IMAGEM == frozenset({SAMUEL}),
            "01.fontes_so_imagem", str(config.FONTES_SO_IMAGEM))


# ══════════════════════════════════════════════════════════════════
# CRIAÇÃO
# ══════════════════════════════════════════════════════════════════
def test_02_c1_promotom_117443_nao_cria(r):
    s = {}

    async def corpo(c):
        n = ml_cupb(PROMOTOM, T_117443, msg_id=117443)
        s["ofertas"] = enriquecer(n).ofertas
        await CS.publicar(n)
        s["vinculo"] = origem.consultar(PROMOTOM, 117443)
    c = cenario(corpo)
    r.check(s["ofertas"] and all(o.startswith("mercadolivre|cupb|") for o in s["ofertas"]),
            "02.toda_ancora_e_cupb", str(s["ofertas"]))
    r.check(no_canal(c) == 0, "02.nenhum_post", str(c.ids))
    r.check(not s["vinculo"], "02.sem_vinculo", str(s["vinculo"]))
    rs = reservas()
    r.check(len(rs) == 1 and "id=117443" in rs[0] and f"chat={PROMOTOM}" in rs[0]
            and "motivo=CUPOM_SEM_CODIGO" in rs[0], "02.log_reservada", str(rs))


def test_03_c2_fada_dos_cupons_cria(r):
    s = {}

    async def corpo(c):
        for mid in (19400, 19396):
            n = ml_cupb(FADA_CUPONS, T_FADA_P30.replace("2Fada30", f"F{mid}"), msg_id=mid)
            s[mid] = enriquecer(n).ofertas
            CS._zerar_banco()                  # cada uma sem post vivo
            await CS.publicar(n)
            s[f"v{mid}"] = origem.consultar(FADA_CUPONS, mid)
    c = cenario(corpo)
    r.check(s[19400] == ["mercadolivre|cupb|p:30"], "03.ancora_real", str(s[19400]))
    r.check(no_canal(c) == 2 and s["v19400"] and s["v19396"], "03.cria", str(c.ids))
    r.check(reservas() == [], "03.sem_reserva", str(reservas()))


def test_04_c3_fada_promocoes_cupb_nao_cria(r):
    async def corpo(c):
        await CS.publicar(ml_cupb(FADA_PROMOS, T_FADA_P30))
    c = cenario(corpo)
    rs = reservas()
    r.check(no_canal(c) == 0, "04.nenhum_post", str(c.ids))
    r.check(len(rs) == 1 and "motivo=CUPOM_SEM_CODIGO" in rs[0], "04.reservada", str(rs))


def test_05_c4_c5_c6_quem_manda_primeiro_cria(r):
    s = {}

    async def corpo(c):
        com_codigo = CS.msg(PROMOTOM, "🎟 Cupom Shopee R$ 20 OFF: PROMO20\n"
                            "https://s.shopee.com.br/cod", cupons=["PROMO20"])
        s["cod"] = enriquecer(com_codigo).ofertas
        await CS.publicar(com_codigo)
        s["n_cod"] = no_canal(c)
        campanha = CS.msg(PROMOTOM, "🚨 SHOPEE FIGURINHAS\n\nColecione e ganhe cupons\n"
                          "https://s.shopee.com.br/fig",
                          urls_longas=[CS.m_url("figurinhas", "an_1")])
        s["camp"] = enriquecer(campanha).ofertas
        await CS.publicar(campanha)
        s["n_camp"] = no_canal(c)
        prod = produto(FUMOTOM, "22593482107")
        s["prod"] = enriquecer(prod).ofertas
        await CS.publicar(prod)
        s["n_prod"] = no_canal(c)
    c = cenario(corpo)
    r.check(any("|cup|" in o for o in s["cod"]), "05.c4.ancora_com_codigo", str(s["cod"]))
    r.check(s["n_cod"] == 1, "05.c4.promotom_com_codigo_cria", str(c.ids))
    r.check(not all("|cupb|" in o for o in s["camp"]), "05.c5.campanha_nao_e_cupb",
            str(s["camp"]))
    r.check(s["n_camp"] == 2, "05.c5.promotom_campanha_cria", str(c.ids))
    r.check(s["n_prod"] == 3, "05.c6.fumotom_produto_cria", str(s["prod"]))
    r.check(reservas() == [], "05.sem_reserva", str(reservas()))


def test_06_c7_samuel_produtos_06_12_nao_criam(r):
    s = {}

    async def corpo(c):
        for i in range(6):
            n = produto(SAMUEL, f"4525{i}0001")
            await CS.publicar(n)
            s.setdefault("vinc", []).append(origem.consultar(SAMUEL, n.msg_id))
    c = cenario(corpo)
    rs = reservas()
    r.check(no_canal(c) == 0, "06.nenhum_post", str(c.ids))
    r.check(not any(s["vinc"]), "06.sem_vinculo", str(s["vinc"]))
    r.check(len(rs) == 6 and all("motivo=FONTE_SO_IMAGEM" in x for x in rs),
            "06.reservadas", str(rs))


def test_07_c8_promotom_cupb_soma_no_post_da_fada(r):
    s = {}

    async def corpo(c):
        await CS.publicar(ml_cupb(FADA_CUPONS, T_FADA_P30, msg_id=19400))
        s["post"] = origem.consultar(FADA_CUPONS, 19400)
        p = ml_cupb(PROMOTOM, T_PROMOTOM_P30)
        s["ofertas"] = enriquecer(p).ofertas
        await CS.publicar(p)
        s["vinc"] = origem.consultar(PROMOTOM, p.msg_id)
    c = cenario(corpo)
    r.check(s["ofertas"] == ["mercadolivre|cupb|p:30"], "07.mesma_ancora", str(s["ofertas"]))
    r.check(no_canal(c) == 1, "07.um_post", str(c.ids))
    r.check(s["post"] and s["vinc"] == s["post"], "07.vinculo_registrado",
            f"{s['post']} {s['vinc']}")
    r.check(reservas() == [], "07.sem_reserva", str(reservas()))


def test_08_c9_renascimento_do_promotom_nao_cria(r):
    s = {}

    async def corpo(c):
        await CS.publicar(ml_cupb(FADA_CUPONS, T_FADA_P30, msg_id=19400))
        s["post"] = origem.consultar(FADA_CUPONS, 19400)
        p = ml_cupb(PROMOTOM, "Voltou! " + T_PROMOTOM_P30)
        await CS.publicar(p)
        s["vinc"] = origem.consultar(PROMOTOM, p.msg_id)
        s["motivos"] = list(CS.MOTIVOS)
    c = cenario(corpo)
    rs = reservas()
    r.check("RENASCIMENTO" in s["motivos"], "08.decisao_renascer", str(s["motivos"]))
    r.check(no_canal(c) == 1, "08.nenhum_post_novo", str(c.ids))
    r.check(len(rs) == 1 and "motivo=CUPOM_SEM_CODIGO" in rs[0], "08.reservada", str(rs))
    r.check(s["vinc"] == s["post"], "08.soma_no_post_vivo", f"{s['post']} {s['vinc']}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "REGRA DE FONTES · quem cria, quem soma, quem é só imagem"))
