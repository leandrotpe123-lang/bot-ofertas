"""
AGENDA DE CUPONS — a lista de cupons por horário é cupom sem código,
qualquer que seja o título.

CASO REAL (12/12/2026, logs da Railway e prévia pública, links expandidos):
  21:40 UTC  Fada dos Cupons 19395 "🚨 Cupons Shopee de hora em hora a partir
             das 19h!" (link → shopee.com.br/m/12-12) → post 46696,
             `shopee|cupb|hora-hora`;
  21:57 UTC  Promotom 117435 "Evento 12.12 Shopee, começa meia-noite" — a
             MESMA agenda (19h Cupom Surpresa, 20h Frete Grátis, 21h/22h/23h
             30/40/50% de Cashback), links [Assine Shopee VIP → /shopeevip,
             Confira aqui → /m/12-12] → post 46702,
             `shopee|url|https://shopee.com.br/shopeevip`.
  O classificador só via cupom pelo TÍTULO: a da Promotom virou "evento",
  ancorou no 1º link (o anúncio) e a regra de fontes (cupom sem código só da
  Fada) não a barrava. Mesmo modelo no 11.11 (Promotom 113820).

POR QUE NÃO "MESMA PÁGINA = MESMA OFERTA" (medido, 11–13/12): a /m/12-12
teve ao menos 7 ofertas diferentes em 5 h (a agenda, os cupons das 20h, 21h,
22h e 23h, a roleta) e a /m/cupom-de-desconto, 8 ou mais num dia — a própria
Fada postou "COMEÇOU 12.12" e "Cupom 50% Shopee VIP" com 2 min de diferença,
na mesma página. Juntar pela página fundiria ofertas distintas.

  01  classificador: as agendas reais (Fada 19395, Samuel 132851, Promotom
      117435 e 113820) casam; quase-agendas reais e formas de borda não
  02  identidade: a agenda da Promotom (12.12 e 11.11) tem a MESMA âncora
      da Fada (`shopee|cupb|hora-hora`), em qualquer ordem dos links
  03  caso real pela entrada: Fada 19395 cria; Promotom 117435 é barrada
      (CUPOM_SEM_CODIGO_SO_DA_FADA) — um post só (antes: dois)
  04  11.11 sem a agenda da Fada: a da Promotom é barrada (a regra do dono:
      cupom sem código só pelo canal da Fada) — nenhum post
  05  mesma agenda, mesma identidade: a da Fada com o título "Evento…" cria;
      a dela com o título "…de hora em hora" cai no MESMO post
  06  o que não é agenda não muda: "Roleta Shopee no APP" (Promotom 117450)
      segue evento e cria; Samuel 132852 (horários numa linha só) segue evento

    python tests/test_agenda_de_cupons.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_regra_fontes as RF                                  # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402

from pipeline import origem                                     # noqa: E402
from pipeline.assunto_especie import eh_agenda_de_cupons        # noqa: E402
from pipeline.enriquecimento import enriquecer                  # noqa: E402
from pipeline.natureza import natureza                          # noqa: E402

PROMOTOM, FADA_CUPONS, SAMUEL = RF.PROMOTOM, RF.FADA_CUPONS, RF.SAMUEL
CS = RF.CS

# Os links como chegam DEPOIS de expandidos (s.shopee.com.br → 301).
VIP = ("https://shopee.com.br/shopeevip?mmp_pid=an_18139140007"
       "&utm_medium=affiliates&utm_source=an_18139140007")
M1212 = ("https://shopee.com.br/m/12-12?mmp_pid=an_18382610042"
         "&utm_medium=affiliates&utm_source=an_18382610042")
M1111 = ("https://shopee.com.br/m/11-11?mmp_pid=an_18382610042"
         "&utm_medium=affiliates&utm_source=an_18382610042")

# Textos REAIS (t.me/s, com as quebras de linha).
T_19395 = ("🚨 Cupons Shopee de hora em hora a partir das 19h!\n\n⏰ Resgate hoje para "
           "usar amanhã entre às 0h e 2h da manhã\n\n⚠️ Usuários Shopee VIP poderão "
           "resgatar todos os cupons a partir das 19h!\n\n• 19h - CUPOM SURPRESA\n• 20h - "
           "frete grátis acima de R$10\n• 21h - 30% de cashback\n• 22h - 40% de cashback \n"
           "• 23h - 50% de cashback \n\n👇 Resgate os cupons aqui:\n"
           "https://s.shopee.com.br/1qeIkPwpWc")
T_117435 = ("Evento 12.12 Shopee, começa meia-noite\n\nResgate os cupons nos horários. Os "
            "cupons serão válidos a partir de meia noite! Quem tem Shopee Vip resgata todos "
            "os cupons a partir das 19h!\n\n-Assine Shopee Vip, 30 dias grátis aqui:\n"
            "https://s.shopee.com.br/30lPlQTf7P\n\n•19h - Cupom Surpresa\n•20h - Cupom de "
            "Frete Grátis\n•21h - 30% de Cashback, Limite R$ 10 \n•22h - 40% de Cashback, "
            "Limite R$ 10 \n•23h - 50% de Cashback, Limite R$ 10 \n\n-Confira aqui:\n"
            "https://s.shopee.com.br/6fjYWOYxbE")
T_113820 = ("Evento 11.11 Shopee, começa meia-noite\n\nResgate os cupons nos horários. Os "
            "cupons serão válidos a partir de meia noite!\n\n•19h - Cupom Surpresa\n•20h - "
            "Cupom de Frete Grátis\n•21h - 30% de Cashback, Limite R$ 10 \n•22h - 40% de "
            "Cashback, Limite R$ 10 \n•23h - 50% de Cashback, Limite R$ 10 \n\n-Confira "
            "aqui:\nhttps://s.shopee.com.br/3B8ssdEBTu\n\n-Assine Shopee Vip, 30 dias grátis "
            "aqui:\nhttps://s.shopee.com.br/30lPlQTf7P")
T_132851 = ("🔥 Cupons Shopee de hora em hora\n\n🎟 20h - Frete Grátis \n🎟 21h - 30% de "
            "cashback\n🎟 22h - 40% de cashback\n🎟 23h - 50% de cashback\n\n⚠️ Usuários "
            "Shopee VIP já podem resgatar agora:\nhttps://s.shopee.com.br/AAJQfkD1OU\n\nanúncio")
T_132852 = ("🔥 Shopee 12.12 - COMEÇA MEIA NOITE\n\nℹ️ Cupons confirmados nos horários:\n00h, "
            "09h, 10h, 12h, 13h, 16h e 20h\n\n👉 Confira aqui:\nhttps://s.shopee.com.br/"
            "8KrmQ4vSX7\n\n⭐️ Assine Shopee VIP (1 mês Grátis, Cupons até 50% OFF): "
            "https://s.shopee.com.br/3qMR7O9cKq\n\nanúncio")
T_117450 = "Roleta Shopee no APP\n\nhttps://s.shopee.com.br/2BH8jHkDpY"
T_117443 = ("Próximos Cupons, resgate agora e use meia-noite\n\n•30% OFF Mercado Livre\n"
            "-Tutorial para resgate:\n1 Entre no APP do Meli aqui: https://meli.la/1M4yad2\n"
            "2 Clique em \"Mais\" no rodapé do APP\n3 Depois clique em \"Cupons do 12.12\"\n"
            "4 Resgate o cupom\n\n•Frete Grátis Shopee\nhttps://s.shopee.com.br/6fjYWOYxbE"
            "\n\n-Anúncio")
AGENDA = "shopee|cupb|hora-hora"


def shopee(chat, texto, urls, msg_id=None):
    return CS.msg(chat, texto, urls_longas=urls, plat="shopee", msg_id=msg_id)


# ══════════════════════════════════════════════════════════════════
def test_01_classificador(r):
    agendas = {"fada_19395": T_19395, "samuel_132851": T_132851,
               "promotom_117435": T_117435, "promotom_113820": T_113820}
    for rot, t in agendas.items():
        r.check(eh_agenda_de_cupons(t), f"01.agenda.{rot}")
    nao = {
        "samuel_132852_horarios_numa_linha": T_132852,
        "promotom_117450_roleta": T_117450,
        "promotom_117443_proximos_cupons": T_117443,
        "um_item_so": "Evento Shopee\n\n•19h - Cupom Surpresa\n\nhttps://s.shopee.com.br/x",
        "produto_com_horario": ("Fone JBL Tune 520BT\n\n19h - Fone JBL R$ 199\n"
                                "20h - Fone JBL R$ 189\nhttps://s.shopee.com.br/y"),
        "horario_no_meio_da_linha": ("Evento Shopee\n\nHoje 19h - Cupom Surpresa\n"
                                     "Amanhã 20h - Cupom de Frete\nhttps://s.shopee.com.br/z"),
        "so_o_titulo": "19h - Cupom Surpresa e 20h - Cupom de Frete\nhttps://s.shopee.com.br/w",
    }
    for rot, t in nao.items():
        r.check(not eh_agenda_de_cupons(t), f"01.nao_agenda.{rot}")


def test_02_mesma_ancora_da_fada(r):
    fada = enriquecer(shopee(FADA_CUPONS, T_19395, [M1212])).ofertas
    r.check(fada == [AGENDA], "02.fada_inalterada", str(fada))
    for rot, t, urls in (("117435_vip_primeiro", T_117435, [VIP, M1212]),
                         ("117435_so_a_pagina", T_117435, [M1212]),
                         ("113820_vip_segundo", T_113820, [M1111, VIP])):
        n = shopee(PROMOTOM, t, urls)
        r.check(natureza(n) == "cupom" and enriquecer(n).ofertas == [AGENDA],
                f"02.{rot}", f"{natureza(n)} {enriquecer(n).ofertas}")


def test_03_caso_real_12_12_um_post_so(r):
    s = {}

    async def corpo(c):
        await RF.pela_entrada(shopee(FADA_CUPONS, T_19395, [M1212], msg_id=19395))
        s["fada"] = origem.consultar(FADA_CUPONS, 19395)
        await RF.pela_entrada(shopee(PROMOTOM, T_117435, [VIP, M1212], msg_id=117435))
        s["promotom"] = origem.consultar(PROMOTOM, 117435)
    c = RF.cenario(corpo)
    b = RF.barradas()
    r.check(s["fada"] and RF.no_canal(c) == 1, "03.um_post_so", str(c.ids))
    r.check(not s["promotom"] and len(b) == 1 and "id=117435" in b[0]
            and "motivo=CUPOM_SEM_CODIGO_SO_DA_FADA " in b[0] and AGENDA in b[0],
            "03.promotom_barrada_na_entrada", str(b))


def test_04_11_11_sem_a_agenda_da_fada(r):
    s = {}

    async def corpo(c):
        await RF.pela_entrada(shopee(PROMOTOM, T_113820, [M1111, VIP], msg_id=113820))
        s["promotom"] = origem.consultar(PROMOTOM, 113820)
    c = RF.cenario(corpo)
    r.check(RF.no_canal(c) == 0 and not s["promotom"] and len(RF.barradas()) == 1,
            "04.barrada_nenhum_post", f"{c.ids} {RF.barradas()}")


def test_05_mesma_agenda_mesmo_post(r):
    s = {}

    async def corpo(c):
        await RF.pela_entrada(shopee(FADA_CUPONS, T_117435, [VIP, M1212], msg_id=90117))
        s["evento"] = origem.consultar(FADA_CUPONS, 90117)
        await RF.pela_entrada(shopee(FADA_CUPONS, T_19395, [M1212], msg_id=90118))
        s["hora"] = origem.consultar(FADA_CUPONS, 90118)
    c = RF.cenario(corpo)
    r.check(RF.no_canal(c) == 1 and s["evento"] and s["hora"] == s["evento"],
            "05.um_post_so", f"{c.ids} {s}")


def test_06_o_que_nao_e_agenda_nao_muda(r):
    s = {}

    async def corpo(c):
        n = shopee(PROMOTOM, T_117450, [M1212], msg_id=117450)
        s["roleta"] = (natureza(n), enriquecer(n).ofertas)
        await RF.pela_entrada(n)
        s["roleta_post"] = origem.consultar(PROMOTOM, 117450)
        sam = shopee(SAMUEL, T_132852, [M1212, VIP], msg_id=132852)
        s["samuel"] = natureza(sam)
    c = RF.cenario(corpo)
    nat, of = s["roleta"]
    r.check(nat == "evento" and of and of[0].startswith("shopee|url|"),
            "06.roleta_segue_evento", f"{nat} {of}")
    r.check(RF.no_canal(c) == 1 and s["roleta_post"] and RF.barradas() == [],
            "06.roleta_cria", f"{c.ids} {RF.barradas()}")
    r.check(s["samuel"] == "evento", "06.samuel_132852_segue_evento", s["samuel"])


if __name__ == "__main__":
    sys.exit(rodar(globals(), "AGENDA DE CUPONS · a lista por horário é cupom sem código"))
