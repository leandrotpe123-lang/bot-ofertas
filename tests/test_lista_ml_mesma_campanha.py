"""
LISTA DO MERCADO LIVRE — a CAMPANHA é o destino; a página é só a vitrine.

DUPLICAÇÃO REAL (produção):
  30/11/2026 (UTC):
    18:00:01  promotom/116751  7HCMELI + KEKMELI, /sec/      → post 44319
    18:00:06  fadadoscupons/19210  mesmos cupons + lista do KEKMELI
              `_Container_14868114-400781003?coupon_campaign_id=14868114`
              → caiu no 44319 (DESTINO_PREVALECE)
    18:01:34  samuelf3lipepromo/131535  mesmos cupons + lista do KEKMELI
              `_Container_cel-tv-cons-77?coupon_campaign_id=14868114`
              → 🧬 [FAMILIA_OUTRO_DESTINO] … recusado por post(s) [44319]
              → post 44321: DUPLICADO (e a cópia no canal de cupons também)
  27/11/2026 (UTC):
    02:00:06  fadadoscupons/18977  L40EL300BF150 + `_Container_14898044`
              (campanha 14898044)                                → post 42269
    02:01:11  samuelf3lipepromo/130235  L40EL300BF150 +
              `_Container_killers-home-electronics` (campanha 14898044)
              → [FAMILIA_OUTRO_DESTINO] → post 42270: DUPLICADO
  Os únicos dois [FAMILIA_OUTRO_DESTINO] de 23 a 30/11 — os dois, mesma
  campanha com página diferente.

CAUSA: a identidade da lista era `lista:<container>:<campanha>`. A regra da
família (familia._acolhe) é "duas CAMPANHAS diferentes com o mesmo cupom não
colapsam" — mas comparava a chave inteira, e página diferente da MESMA
campanha virava "outro destino". A campanha (`coupon_campaign_id`) é a
oferta: o conjunto de itens do cupom; o container é a página que a mostra
(a da campanha, ou uma categoria filtrada por ela).

  01  identidade: containers diferentes da mesma campanha → o MESMO destino;
      campanhas diferentes (mesmo container ou não) → destinos diferentes;
      lista sem campanha → a página, como sempre
  02  real de 30/11 (Promotom → Fada → Samuel): UM post
  03  real de 27/11 (Fada → Samuel) e a ordem inversa: UM post
  04  mesma campanha SEM cupom em comum no texto: UM post (o destino casa)
  05  campanhas diferentes com o mesmo cupom continuam em DOIS posts —
      mesmo container (Frente 7B) e containers diferentes

    python tests/test_lista_ml_mesma_campanha.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_familia_destino import (FADA, PROMOTOM, SAMUEL, SEC, lista,  # noqa: E402
                                  msg, n_posts, publicar)
from test_familia_destino import cenario as _cenario            # noqa: E402
from test_cupom_sem_codigo import _zerar_banco                  # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from plataformas.mercadolivre import links                      # noqa: E402

P116751 = ("Cupom Mercado Livre\n\n15% OFF, Limite de R$ 50 OFF em LOJAS OFICIAIS: 7HCMELI\n"
           "R$ 150 OFF em R$ 1.099 em TVS E CELULARES: KEKMELI\n\n"
           "-Resgate aqui: https://mercadolivre.com/sec/2U6U32Q\n\n-Anúncio")
F19210 = ("🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$150, limite R$50: 7HCMELI\n\n"
          "✅ Resgate aqui:\nhttps://meli.la/2XoB7wc\n\n"
          "📋 Para listas selecionadas (o link é a lista de cada um):\n"
          "🎟 R$150 OFF acima de R$1099: KEKMELI\nhttps://meli.la/1kotMk6")
S131535 = ("🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$ 150, limite R$ 50: 7HCMELI\n"
           "⭐️ Lista: https://meli.la/1Tdnhyd\n\n"
           "🎟 R$ 150 OFF acima de R$ 1099: KEKMELI\n⭐️ Lista: https://meli.la/2356fpd\n\nanúncio")
F18977 = ("🔥 Cupom Mercado Livre\n\n🎟 40% OFF acima de R$300, limite R$150: L40EL300BF150\n\n"
          "✅ Válido na lista, clique em \"Mostrar mais\": https://meli.la/19uZXcY")
S130235 = ("🔥 Cupom Mercado Livre\n\n🎟 40% OFF acima de R$ 300, limite R$ 150: L40EL300BF150\n\n"
           "⭐️ Válido na lista ↓ clique em \"Mostrar mais\":\nhttps://meli.la/1J2ibSU\n\nanúncio")

LISTA_FADA_30 = lista("_Container_14868114-400781003", "14868114")
LISTA_SAMUEL_30 = lista("_Container_cel-tv-cons-77", "14868114")
LISTA_FADA_27 = lista("_Container_14898044", "14898044")
LISTA_SAMUEL_27 = lista("_Container_killers-home-electronics", "14898044")


def cenario(corpo):
    """Cada cenário com o banco zerado: os casos reais repetem cupom e
    campanha de propósito, e um post vivo de um cenário seria a família
    do seguinte."""
    _zerar_banco()
    return _cenario(corpo)


def _destino(url):
    return links.extrai_identidade(url).id_campanha


# ══════════════════════════════════════════════════════════════════
def test_01_identidade_e_a_campanha(r):
    r.check(_destino(LISTA_FADA_30) == _destino(LISTA_SAMUEL_30) is not None,
            "01.mesma_campanha_30_11", f"{_destino(LISTA_FADA_30)} {_destino(LISTA_SAMUEL_30)}")
    r.check(_destino(LISTA_FADA_27) == _destino(LISTA_SAMUEL_27) is not None,
            "01.mesma_campanha_27_11", f"{_destino(LISTA_FADA_27)} {_destino(LISTA_SAMUEL_27)}")
    mesmo_container = (_destino(lista("_Container_promotions-77-full", "13657213")),
                       _destino(lista("_Container_promotions-77-full", "14194174")))
    r.check(mesmo_container[0] != mesmo_container[1], "01.campanhas_diferentes_mesmo_container",
            str(mesmo_container))
    r.check(_destino(lista("_Container_cel-tv-cons-77", "14868114"))
            != _destino(lista("_Container_lojas-oficiais-77", "14189673")),
            "01.campanhas_diferentes_containers_diferentes")
    sem = (_destino("https://lista.mercadolivre.com.br/_Container_vem-pro-mp"),
           _destino("https://lista.mercadolivre.com.br/_Container_esquenta-bf-no-mp"))
    r.check(sem[0] and sem[1] and sem[0] != sem[1] and "vem-pro-mp" in sem[0],
            "01.sem_campanha_a_pagina", str(sem))


def test_02_real_30_11_um_post(r):
    cods = ["7HCMELI", "KEKMELI"]
    prom = msg(PROMOTOM, P116751, [SEC], cods)
    fada = msg(FADA, F19210, [LISTA_FADA_30], cods)
    samu = msg(SAMUEL, S131535, [LISTA_SAMUEL_30], cods)

    async def corpo(c):
        for n in (prom, fada, samu):
            await publicar(n)
    cli = cenario(corpo)
    r.check(cli.novos == 1, "02.um_post", f"novos={cli.novos}")
    r.check(len(n_posts(cods)) == 1, "02.cupons_numa_familia_so", str(n_posts(cods)))


def test_03_real_27_11_nas_duas_ordens(r):
    cod = ["L40EL300BF150"]
    for rot, ordem in (("fada_antes", ((FADA, F18977, LISTA_FADA_27),
                                       (SAMUEL, S130235, LISTA_SAMUEL_27))),
                       ("samuel_antes", ((SAMUEL, S130235, LISTA_SAMUEL_27),
                                         (FADA, F18977, LISTA_FADA_27)))):
        ns = [msg(chat, txt, [url], cod) for chat, txt, url in ordem]

        async def corpo(c, ns=ns):
            for n in ns:
                await publicar(n)
        cli = cenario(corpo)
        r.check(cli.novos == 1, f"03.{rot}.um_post", f"novos={cli.novos}")


def test_04_mesma_campanha_sem_cupom_em_comum(r):
    fada = msg(FADA, F18977, [LISTA_FADA_27], ["L40EL300BF150"])
    samu = msg(SAMUEL, "🔥 Lista de ofertas Mercado Livre\n\n⭐️ https://meli.la/1J2ibSU",
               [LISTA_SAMUEL_27], [])

    async def corpo(c):
        await publicar(fada)
        await publicar(samu)
    cli = cenario(corpo)
    r.check(cli.novos == 1, "04.um_post", f"novos={cli.novos}")


def test_05_campanhas_diferentes_continuam_separadas(r):
    cod = "MESMOCUPOM05"
    txt = f"🔥 Cupom Mercado Livre em Selecionados\n🎟 R$ 50 OFF em R$ 300: {cod}\nhttps://meli.la/x"
    for rot, (la, lb) in (
            ("mesmo_container", (lista("_Container_promotions-77-full", "33657213"),
                                 lista("_Container_promotions-77-full", "34194174"))),
            ("containers_diferentes", (lista("_Container_cel-tv-cons-77", "35868114"),
                                       lista("_Container_lojas-oficiais-77", "36189673")))):
        a, b = msg(PROMOTOM, txt, [la], [cod]), msg(SAMUEL, txt, [lb], [cod])

        async def corpo(c, a=a, b=b):
            await publicar(a)
            await publicar(b)
        cli = cenario(corpo)
        r.check(cli.novos == 2, f"05.{rot}.dois_posts", f"novos={cli.novos}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "LISTA ML · a campanha é o destino"))
