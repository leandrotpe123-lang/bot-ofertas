"""
DESTINO COMUM — a mesma campanha não vira vários posts; a página que a
mensagem exibe liga cupom (com ou sem código) e evento, com o benefício
PROVADO igual, um único candidato e fontes diferentes.

Casos reais (logs da Railway, prévias públicas; o dono apagou o duplicado):
  18/11 13:42  Fada 18688 "🚨 Novo Cupom Amazon 🎟 R$100 OFF acima de R$999
               BLACK100OFF" → post 38499 `amazon|cup|BLACK100OFF`;
               Promotom 114559 "Ganhe R$ 100 em compras acima de R$ 999" →
               post 38500 `amazon|url|…/promotion/psp/A3XDY2NQ3XX9W` — a
               MESMA página. Samuel 128378 (o mesmo código) entrou no 38499.
  16/11 22:01  Fada 18660 / Samuel 128150 "Cupom Amazon R$40 OFF em compras
               acima de R$199: BLACK40" → post 38176; Promotom 114492 "Ganhe
               R$ 40 off em compras acima de R$ 199" → post 38177, a MESMA
               página PSP A5M0OOMG7VRX8.
  17/11 19:30  BLACKPRIME15: o post do cupom deve mostrar a LISTA (PSP) dos
               produtos elegíveis — não o produto usado como veículo.

Três causas, todas genéricas (nenhuma plataforma no código da regra):
  · a ponte só ligava cupom SEM código × evento — o cupom com código
    ficava de fora (familia.encontro_por_destino, lado "codigo");
  · "Ganhe R$ 100 em compras acima de R$ 999" (sem "OFF") não era lido
    como benefício; "Cupom Amazon R$40 OFF em compras acima de R$199"
    tinha o NOME "compras" — a condição virava nome (assunto_oferta);
  · o score somava o produto-veículo como riqueza do cupom (score.py).

  01  BLACK100OFF, 18/11: um post — produção, ordem inversa e simultâneo
  02  BLACK40, 16/11: um post, e o cupom ML do mesmo minuto fica à parte
  03  BLACKPRIME15, 17/11: o post do cupom mostra a LISTA (PSP), nas três
      ordens; o notebook (produto) intacto
  04  NÃO junta: mínimo diferente, outra página, mesma fonte, evento sem
      benefício, a página que serve dois cupons (ambígua)
  05  a evolução: o evento chega depois do cupom e não rebaixa o post; o
      cupom chega depois do evento e o post passa a mostrar o código
  06  proteções: o produto-veículo nunca é página; evento com condição
      ilegível não prova o mesmo lançamento

    python tests/test_destino_comum.py
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, cenario, msg, publicar)
from test_cupom_com_veiculo import _mensagens as _blackprime15  # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from database import db_get_post                                # noqa: E402
from pipeline import origem                                     # noqa: E402

AMZ, ML = "amazon", "mercadolivre"
PSP_100 = "https://www.amazon.com.br/promotion/psp/A3XDY2NQ3XX9W"
PSP_40 = "https://www.amazon.com.br/promotion/psp/A5M0OOMG7VRX8"
FADA_18688 = "🚨 Novo Cupom Amazon\n\n🎟 R$100 OFF acima de R$999 BLACK100OFF\n\nhttps://link.amazon/B0btjKNYm"
PROMOTOM_114559 = "Ganhe R$ 100 em compras acima de R$ 999\nhttps://link.amazon/B08N0o0Ew"
SAMUEL_128378 = ("🔥 Novo Cupom Amazon\n\n🎟 R$ 100 OFF acima de R$ 999 BLACK100OFF\n\n"
                 "⭐️ Resgate aqui:\nhttps://amzn.to/491s92v\n\nanúncio")
FADA_18660 = ("🔥 Cupom Amazon R$40 OFF em compras acima de R$199\n\n🎟 Use o cupom: BLACK40"
              "\n\nhttps://link.amazon/B02okNZwb")
PROMOTOM_114492 = "Ganhe R$ 40 off em compras acima de R$ 199\nhttps://link.amazon/B0afwxYzp"
SAMUEL_128150 = ("🔥 Cupom Amazon R$ 40 OFF em compras acima de R$ 199\n\n🎟 Use o Cupom: BLACK40"
                 "\n\n⭐️ Lista: https://amzn.to/4AGJiKV\n\nanúncio")
PROMOTOM_114491 = ("Próximo Cupom R$ 40 OFF em R$ 199 Mercado Livre\n\n•Tutorial para resgate: \n"
                   "1 Entre no APP do Meli aqui: https://meli.la/1M4yad2")
ORDENS = ("producao", "inversa", "juntos")


def _rodar(fazer, ordem):
    """`fazer()` devolve as mensagens (criadas dentro do cenário, banco
    limpo). Publica na ordem; devolve (novos, posts por mensagem, textos)."""
    out = {}

    async def corpo(c):
        ns = fazer()
        if ordem == "juntos":
            await asyncio.gather(*(publicar(n) for n in ns))
        else:
            for n in (ns if ordem == "producao" else list(reversed(ns))):
                await publicar(n)
        out["novos"] = c.novos
        out["posts"] = [origem.consultar(n.chat, n.msg_id) for n in ns]
        out["textos"] = {p: (db_get_post(p) or {}).get("texto") or "" for p in set(out["posts"])}
    cenario(corpo)
    return out


def _black100():
    return [msg(FADA, FADA_18688, urls_longas=[PSP_100], cupons=["BLACK100OFF"], plat=AMZ),
            msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ),
            msg(SAMUEL, SAMUEL_128378, urls_longas=[PSP_100], cupons=["BLACK100OFF"], plat=AMZ)]


def test_01_black100off_18_11(r):
    for ordem in ORDENS:
        o = _rodar(_black100, ordem)
        texto = next(iter(o["textos"].values()), "")
        r.check(o["novos"] == 1 and len(set(o["posts"])) == 1, f"01.{ordem}.um_post",
                f"novos={o['novos']} posts={o['posts']}")
        r.check("BLACK100OFF" in texto, f"01.{ordem}.post_mostra_o_codigo", texto[:80])


def test_02_black40_16_11(r):
    def fazer():
        return [msg(FADA, FADA_18660, urls_longas=[PSP_40], cupons=["BLACK40"], plat=AMZ),
                msg(PROMOTOM, PROMOTOM_114492, urls_longas=[PSP_40], plat=AMZ),
                msg(SAMUEL, SAMUEL_128150, urls_longas=[PSP_40], cupons=["BLACK40"], plat=AMZ),
                msg(PROMOTOM, PROMOTOM_114491,
                    urls_longas=["https://produto.mercadolivre.com.br/MLB-63220587-tutorial-_JM"],
                    plat=ML)]
    for ordem in ORDENS:
        o = _rodar(fazer, ordem)
        amz = set(o["posts"][:3])
        r.check(len(amz) == 1 and o["posts"][3] not in amz and o["novos"] == 2,
                f"02.{ordem}.um_post_amazon_e_o_ml_a_parte", f"novos={o['novos']} posts={o['posts']}")


def test_03_blackprime15_mostra_a_lista(r):
    for ordem in ORDENS:
        o = _rodar(_blackprime15, ordem)
        cupom = o["posts"][0]
        texto = o["textos"].get(cupom, "")
        r.check({o["posts"][0], o["posts"][2], o["posts"][3]} == {cupom}
                and o["posts"][1] != cupom, f"03.{ordem}.um_post_do_cupom", str(o["posts"]))
        # o texto vencedor é o da Fada: "✅ Lista:" e o link dela, que é o da
        # PSP (o banco de teste guarda o link da fonte; em produção ele sai
        # convertido, como no post 38374: /promotion/psp/A3KWFJYU8DNRWP)
        r.check("Lista" in texto and "B0dS2yrHm" in texto
                and "43L4rFd" not in texto and "4iReZd2" not in texto,
                f"03.{ordem}.o_link_principal_e_a_lista_psp", texto[:120])
        nb = o["textos"].get(o["posts"][1], "")
        r.check("Notebook ASUS" in nb and "Teste aqui" not in nb, f"03.{ordem}.notebook_intacto",
                nb[:60])


def _dois(r, rot, fazer, n_posts=2):
    for ordem in ("producao", "inversa"):
        o = _rodar(fazer, ordem)
        r.check(len(set(o["posts"])) == n_posts and o["novos"] == n_posts,
                f"04.{rot}.{ordem}", f"novos={o['novos']} posts={o['posts']}")


def test_04_nao_junta(r):
    cupom = lambda: msg(FADA, FADA_18688, urls_longas=[PSP_100], cupons=["BLACK100OFF"], plat=AMZ)
    _dois(r, "minimo_diferente", lambda: [
        cupom(), msg(PROMOTOM, "Ganhe R$ 100 em compras acima de R$ 1.299\nhttps://x",
                     urls_longas=[PSP_100], plat=AMZ)])
    _dois(r, "outra_pagina", lambda: [
        cupom(), msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_40], plat=AMZ)])
    _dois(r, "mesma_fonte", lambda: [
        cupom(), msg(FADA, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ)])
    _dois(r, "evento_sem_beneficio", lambda: [
        cupom(), msg(PROMOTOM, "Confira as ofertas da página\nhttps://x", urls_longas=[PSP_100],
                     plat=AMZ)])
    # a página que serve DOIS cupons: o benefício decide (o contrato da ponte,
    # teste 10 de test_encontro_por_destino) — o evento R$100/999 vai para o
    # BLACK100OFF e o BLACK40 fica no dele, nas duas ordens
    _dois(r, "pagina_de_dois_cupons_o_beneficio_decide", lambda: [
        cupom(),
        msg(SAMUEL, "🔥 Cupom Amazon R$ 40 OFF em compras acima de R$ 199\n\n🎟 Use o Cupom: BLACK40",
            urls_longas=[PSP_100], cupons=["BLACK40"], plat=AMZ),
        msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ)], n_posts=2)
    # códigos DIFERENTES com o mesmo benefício na mesma página NUNCA dividem
    # post (o código é a identidade). O evento fica com o primeiro cupom; se
    # chega por último e vê os dois iguais, não escolhe nenhum (ambíguo).
    for ordem in ("producao", "inversa", "juntos"):
        o = _rodar(lambda: [
            msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ),
            cupom(),
            msg(SAMUEL, "🔥 Novo Cupom Amazon\n\n🎟 R$ 100 OFF acima de R$ 999 OUTRO100",
                urls_longas=[PSP_100], cupons=["OUTRO100"], plat=AMZ)], ordem)
        r.check(o["posts"][1] != o["posts"][2], f"04.codigos_diferentes_nunca_juntam.{ordem}",
                str(o["posts"]))


def test_06_protecoes(r):
    # o produto-VEÍCULO de um cupom nunca é a página da campanha
    from pipeline.publicacao import _pagina_exibida
    ns = _blackprime15()
    r.check(_pagina_exibida(ns[2]) == "" and _pagina_exibida(ns[0]) == ""
            and "A3KWFJYU8DNRWP" in _pagina_exibida(ns[3]),
            "06.veiculo_nunca_e_pagina", f"{_pagina_exibida(ns[2])!r} {_pagina_exibida(ns[3])!r}")
    # o evento com condição ilegível ao lado do benefício NÃO prova o mesmo
    # lançamento (bloqueador 1 × destino comum): dúvida → dois posts
    _dois(r, "evento_com_condicao_ilegivel", lambda: [
        msg(FADA, FADA_18688, urls_longas=[PSP_100], cupons=["BLACK100OFF"], plat=AMZ),
        msg(PROMOTOM, "Ganhe R$ 100 em compras acima de R$ 999\nlimie R$ 300\nhttps://x",
            urls_longas=[PSP_100], plat=AMZ)])


def test_05_evolucao(r):
    o = _rodar(lambda: [msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ),
                        msg(FADA, FADA_18688, urls_longas=[PSP_100], cupons=["BLACK100OFF"],
                            plat=AMZ)], "producao")
    texto = next(iter(o["textos"].values()), "")
    r.check(o["novos"] == 1 and "BLACK100OFF" in texto, "05.evento_antes_o_post_ganha_o_codigo",
            texto[:80])
    o = _rodar(lambda: [msg(FADA, FADA_18688, urls_longas=[PSP_100], cupons=["BLACK100OFF"],
                            plat=AMZ),
                        msg(PROMOTOM, PROMOTOM_114559, urls_longas=[PSP_100], plat=AMZ)],
               "producao")
    texto = next(iter(o["textos"].values()), "")
    r.check(o["novos"] == 1 and "BLACK100OFF" in texto, "05.cupom_antes_o_evento_nao_rebaixa",
            texto[:80])


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "DESTINO COMUM · a mesma campanha, um post"))
