"""
VALOR COMPLETO — o mesmo valor junta; valor diferente separa (regra do dono,
21/11). Cupom SEM código: o nome é o texto de cada fonte; o valor COMPLETO
("R$ 20 em R$ 60", "50% OFF, limite R$ 20") é o mesmo em todas.

  · identidade (resolucao_identidade): o nomeado leva também o valor
    completo como chave; valor de uma ponta só ("50%", "R$ 40") ou lido com
    dúvida não entra ao lado do nome;
  · família (familia._filtrar_valor): valores completos dos DOIS lados sem
    nenhum em comum → cupons diferentes, mesmo com o nome igual; e a junção
    SÓ pelo valor exige que os nomes não briguem (régua da Frente M).

Casos reais (prévia pública e logs da Railway):
  16/11 11:59  Fada 18649 "CUPONS RENOVADOS! SHOPEE OFICIAL" × Samuel 128093
               "Cupons Renovados! Shopee", os dois R$ 100 OFF em R$ 999.
  10/11 18:59  Promotom 113824 "Cupom Shopee 50% OFF, Limite de R$ 20 OFF" ×
               Fumotom 47477 "Disponível pra uso! Cupom Shopee 50% OFF, …".
  14/10 19:01  Promotom 111397 × Samuel 121483 "Próximo Cupom R$ 60 OFF em
               R$ 499 Mercado Livre".
  10/10        Fada 17690 "Novo Cupom Shopee VIP" × Samuel 120349 "Novo Cupom
               50% OFF Shopee VIP"; Fada 17712 "Ainda ativo! … 50% OFF. limite
               R$20" × Samuel 120532 "… VIP ainda Ativo!!" — JÁ juntavam pelo
               nome e não podem separar.
  23/10        Fada 17978 "Cupom Amazon R$20 OFF em R$50 para produtos
               selecionados" — base do veto (variante com outro valor).

  01  retrato das chaves
  02  o mesmo valor junta: os 4 pares reais (2 ordens; simultâneo)
  03  o que já juntava pelo nome continua junto (VIP)
  04  valor completo diferente separa, mesmo com o mesmo nome (Amazon,
      Shopee; outra e mesma fonte)
  05  o valor sozinho não junta categorias (nomes que brigam)
  06  cupom com código e produto: intocados
  07  edição da mesma mensagem que troca o valor: o mesmo post
  08  lista ⊃ item sem nome: junta

    python tests/test_valor_completo.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_encontro_por_destino as D                           # noqa: E402
import test_espelho_cupons as E                                 # noqa: E402
from test_cupom_sem_codigo import FADA, PROMOTOM, SAMUEL        # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from pipeline.identidade_oferta import identidades              # noqa: E402

FUMOTOM = -1003775401737
SHP = "https://shopee.com.br/m/cupom-de-desconto"
ML = "https://www.mercadolivre.com.br/cupons"
AMZ = "https://www.amazon.com.br/promotion/psp/ORVALOR000001"

# ── corpus real (prévia pública; sem crase nenhuma) ──────────────
FADA_18649 = ("🚨 CUPONS RENOVADOS! SHOPEE OFICIAL\n\n👇 Resgate todos os cupons aqui:\n"
              "https://s.shopee.com.br/AAGbdJ9DiM\n\n🎟 R$100 OFF em R$999 (Tech)\n"
              "https://s.shopee.com.br/40YmMTfcfQ")
SAMUEL_128093 = ("🔥 Cupons Renovados! Shopee\n\n⭐️ Resgate todos os cupons aqui:\n"
                 "https://s.shopee.com.br/2LZv1ZWkAW\n\n🎟 R$ 100 OFF em R$ 999 (Tech)\n"
                 "https://s.shopee.com.br/30pbonU4Ho\n\nanúncio")
PROMOTOM_113824 = ("Cupom Shopee 50% OFF, Limite de R$ 20 OFF, resgate agora!\n\n"
                   "https://s.shopee.com.br/7KyGG40C6S")
FUMOTOM_47477 = ("Disponível pra uso! Cupom Shopee 50% OFF, Limite de R$ 20 OFF, resgate agora!\n\n"
                 "https://s.shopee.com.br/7KyGG40C6S")
PROMOTOM_111397 = ("Próximo Cupom R$ 60 OFF em R$ 499 Mercado Livre, resgate agora e use meia-noite\n\n"
                   "•Tutorial para resgate:\n1 Entre no APP do Meli aqui: https://meli.la/1M4yad2\n"
                   "2 Clique em \"Início\" no rodapé do APP\n3 Depois no carrossel no canto superior "
                   "esquerdo clique em \"CUPONS RELÂMPAGO TODOS OS DIAS\"\n4 Resgate o cupom")
SAMUEL_121483 = ("🔥 Próximo Cupom R$ 60 OFF em R$ 499 Mercado Livre\n\n⚠️ Resgate agora e use "
                 "MEIA-NOITE\n\n⭐️ Tutorial para resgate:\n1. Entre no APP do Meli aqui: "
                 "https://meli.la/2YF9dni\n2. Clique em \"Início\" no rodapé do APP\n3. Depois no "
                 "carrossel no canto superior esquerdo clique em \"CUPONS RELÂMPAGO TODOS OS DIAS\"\n"
                 "4. Resgate o cupom\n\nanúncio")
FADA_17690 = ("🚨 Novo Cupom Shopee VIP\n\n✅ Resgate aqui:\nhttps://s.shopee.com.br/40aG8LLgaE\n\n"
              "🔝 Assine aqui (1 Mês Grátis):\nhttps://s.shopee.com.br/AKZmtpLNvr")
SAMUEL_120349 = ("🔥 Novo Cupom 50% OFF Shopee VIP\n\n👉 Resgate aqui:\nhttps://s.shopee.com.br/1LgQRX6iBV"
                 "\n\n⭐️ Teste 30 dias Grátis:\nhttps://s.shopee.com.br/3qMR7O9cKq\n\nanúncio")
FADA_17712 = ("🔥Ainda ativo! Cupom Shopee VIP\n\n🎟 50% OFF. limite R$20\n\n✅ Resgate aqui:\n"
              "https://s.shopee.com.br/40aG8LLgaE\n\n🎁 Ganhe de 1 a 3 meses grátis do VIP: "
              "https://s.shopee.com.br/AKZmtpLNvr")
SAMUEL_120532 = ("🔥 Cupom 50% OFF Shopee VIP ainda Ativo!!\n\n👉 Resgate aqui:\n"
                 "https://s.shopee.com.br/1LgQRX6iBV\n\n⭐️ Assine o VIP (Ganhe de 1 a 3 meses "
                 "Grátis):\nhttps://s.shopee.com.br/3qMR7O9cKq\n\nanúncio")
FADA_17978 = ("🔥 Cupom Amazon R$20 OFF em R$50 para produtos selecionados (Ainda ativo)\n\n"
              "ℹ️ O desconto aparece na finalização do pedido\n\nhttps://link.amazon/B06OOOaeo")


def real(chat, texto, plat, url=None, msg_id=None, codigos=None):
    url = url or {"shopee": SHP, "mercadolivre": ML, "amazon": AMZ}[plat]
    n = D.real(chat, texto, url=url, plat=plat, codigos=codigos)
    if msg_id is not None:
        n = n.__class__(**{**n.__dict__, "msg_id": msg_id})
    return n


def _posts(ns, juntos=False):
    c, out = D._rodar(list(ns), juntos=juntos)
    return D._posts(c), out


PARES_REAIS = (
    ("16_11_oficial", "shopee", (FADA, FADA_18649), (SAMUEL, SAMUEL_128093)),
    ("10_11_50_limite_20", "shopee", (PROMOTOM, PROMOTOM_113824), (FUMOTOM, FUMOTOM_47477)),
    ("14_10_ml_60_499", "mercadolivre", (PROMOTOM, PROMOTOM_111397), (SAMUEL, SAMUEL_121483)),
)


# ══════════════════════════════════════════════════════════════════
def test_01_retrato(r):
    esperado = (
        (FADA_18649, "shopee", ["shopee|cupb|oficial", "shopee|cupb|v:100-999"]),
        (SAMUEL_128093, "shopee", ["shopee|cupb|v:100-999"]),
        (PROMOTOM_113824, "shopee", ["shopee|cupb|p:50-20"]),
        (FUMOTOM_47477, "shopee", ["shopee|cupb|uso", "shopee|cupb|p:50-20"]),
        (PROMOTOM_111397, "mercadolivre", ["mercadolivre|cupb|proximo-use",
                                           "mercadolivre|cupb|v:60-499"]),
        (SAMUEL_121483, "mercadolivre", ["mercadolivre|cupb|proximo",
                                         "mercadolivre|cupb|v:60-499"]),
        # "50%" sem limite é valor de uma ponta só: nunca entra ao lado do nome
        (FADA_17690, "shopee", ["shopee|cupb|vip"]),
        (SAMUEL_120349, "shopee", ["shopee|cupb|vip"]),
        (FADA_17712, "shopee", ["shopee|cupb|vip", "shopee|cupb|p:50-20"]),
        (SAMUEL_120532, "shopee", ["shopee|cupb|vip"]),
        (FADA_17978, "amazon", ["amazon|cupb|produtos-selecionados", "amazon|cupb|v:20-50"]),
    )
    for i, (t, plat, chaves) in enumerate(esperado):
        got = identidades(real(FADA, t, plat))
        r.check(got == chaves, f"01.chaves.{i:02d}.{t.splitlines()[0][:28]}", str(got))


def test_02_o_mesmo_valor_junta(r):
    for rot, plat, (c1, t1), (c2, t2) in PARES_REAIS:
        for ordem in ("dir", "inv", "juntos"):
            a, b = real(c1, t1, plat), real(c2, t2, plat)
            seq = (b, a) if ordem == "inv" else (a, b)
            posts, out = _posts(seq, juntos=(ordem == "juntos"))
            r.check(len(posts) == 1 and out[a.msg_id] == out[b.msg_id],
                    f"02.{rot}.{ordem}", f"{len(posts)} {out}")


def test_03_o_que_juntava_pelo_nome_continua(r):
    for rot, (c1, t1), (c2, t2) in (("vip_novo", (FADA, FADA_17690), (SAMUEL, SAMUEL_120349)),
                                    ("vip_ainda_ativo", (FADA, FADA_17712), (SAMUEL, SAMUEL_120532))):
        for inv in (False, True):
            a, b = real(c1, t1, "shopee"), real(c2, t2, "shopee")
            posts, out = _posts((b, a) if inv else (a, b))
            r.check(len(posts) == 1, f"03.{rot}.{'inv' if inv else 'dir'}", f"{len(posts)} {out}")


def test_04_valor_completo_diferente_separa(r):
    outro_amz = FADA_17978.replace("R$20 OFF em R$50", "R$30 OFF em R$150")
    vip_10 = FADA_17712.replace("50% OFF. limite R$20", "30% OFF. limite R$10")
    for rot, plat, ta, tb in (("amazon_selecionados", "amazon", FADA_17978, outro_amz),
                              ("shopee_vip", "shopee", FADA_17712, vip_10)):
        for fontes in ((FADA, PROMOTOM), (FADA, FADA)):
            for inv in (False, True):
                a, b = real(fontes[0], ta, plat), real(fontes[1], tb, plat)
                posts, out = _posts((b, a) if inv else (a, b))
                r.check(len(posts) == 2 and out[a.msg_id] != out[b.msg_id],
                        f"04.{rot}.{'mesma' if fontes[0] == fontes[1] else 'outra'}_fonte."
                        f"{'inv' if inv else 'dir'}", f"{identidades(a)} {identidades(b)} {out}")


def test_05_o_valor_sozinho_nao_junta_categorias(r):
    moda = "🔥 Cupom Amazon R$ 30 OFF em R$ 150 em Moda\n\nhttps://amzn.to/m"
    casa = "🔥 Cupom Amazon R$ 30 OFF em R$ 150 em Casa\n\nhttps://amzn.to/c"
    seco = "🔥 Cupom R$ 30 OFF em R$ 150 Amazon\n\nhttps://amzn.to/s"
    for inv in (False, True):
        a, b = real(FADA, moda, "amazon"), real(SAMUEL, casa, "amazon")
        posts, out = _posts((b, a) if inv else (a, b))
        r.check(len(posts) == 2, f"05.moda_x_casa.{'inv' if inv else 'dir'}", f"{len(posts)} {out}")
        # nome de um lado só não briga: junta
        a, b = real(FADA, moda, "amazon"), real(PROMOTOM, seco, "amazon")
        posts, out = _posts((b, a) if inv else (a, b))
        r.check(len(posts) == 1, f"05.moda_x_sem_nome.{'inv' if inv else 'dir'}",
                f"{len(posts)} {out}")


def test_06_codigo_e_produto_intocados(r):
    com_cod = "🔥 Cupom Amazon R$ 20 OFF em R$ 60: VALE20\n\nhttps://amzn.to/v"
    n = real(FADA, com_cod, "amazon", codigos=["VALE20"])
    r.check(identidades(n) == ["amazon|cup|VALE20"], "06.codigo_so_o_codigo", str(identidades(n)))
    sem_cod = real(PROMOTOM, "Cupom R$ 20 em R$ 60 Amazon\n\n1 https://link.amazon/x", "amazon")
    posts, out = _posts((n, sem_cod))
    r.check(len(posts) == 2, "06.codigo_x_sem_codigo_mesmo_valor_nao_junta", f"{len(posts)} {out}")
    prod = real(FADA, "🔥 Fone Bluetooth XYZ\n\n✅ R$ 99\n\nhttps://amzn.to/p", "amazon",
                url="https://www.amazon.com.br/dp/B0VALOR0001")
    r.check(not any("|cupb|" in k for k in identidades(prod)), "06.produto_sem_cupb",
            str(identidades(prod)))


def test_07_edicao_da_mesma_mensagem(r):
    import asyncio
    t1 = "Cupom R$ 20 em R$ 60 Amazon\n\n1 https://link.amazon/a"
    t2 = "Cupom R$ 30 em R$ 90 Amazon\n\n1 https://link.amazon/a"
    out = {}

    async def corpo(c):
        a = real(PROMOTOM, t1, "amazon", msg_id=870901)
        await E.pub(a)
        out["antes"] = E.principal_de(c, a)
        b = real(PROMOTOM, t2, "amazon", msg_id=870901)
        await E.pub(b, is_edit=True)
        out["depois"] = E.principal_de(c, b)
        out["posts"] = len(D._posts(c))
    E.cenario(corpo)
    r.check(out["antes"] == out["depois"] and out["posts"] == 1, "07.mesmo_post", str(out))


def test_08_lista_contem_o_item(r):
    lista = ("🚨 Novos Cupons Shopee\n\n🎟 R$30 OFF em R$299\n🎟 R$90 OFF em R$899\n\n"
             "✅ Resgate aqui: \nhttps://s.shopee.com.br/AAGNE4pfS9")
    item = "🔥 Cupom Shopee\n\n🎟 R$ 30 OFF em R$ 299\n\nhttps://s.shopee.com.br/i"
    for inv in (False, True):
        a, b = real(FADA, lista, "shopee"), real(SAMUEL, item, "shopee")
        posts, out = _posts((b, a) if inv else (a, b))
        r.check(len(posts) == 1, f"08.lista_x_item.{'inv' if inv else 'dir'}", f"{len(posts)} {out}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'fumotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "VALOR COMPLETO · o mesmo valor junta, valor diferente separa"))
