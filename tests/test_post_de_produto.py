"""
CONTRATO DO POST DE PRODUTO — um post que EXIBE um produto nunca passa a
exibir texto de outra natureza (cupom, evento) vindo de outra mensagem.

Caso real, 17/11/2026 19:30 (logs da Railway): o cupom BLACKPRIME15 do
Samuel 128258 ("Teste aqui:" → o link do notebook) casou pelo produto com
o post 38370 do Notebook ASUS (Fumotom 49878) e EVOLUIU 8→10: o post do
notebook passou a mostrar só o cupom; título e preço sumiram. O MR !5
fechou a CAUSA daquele dia (a condição "limitado a R$ 300.00" lida como
preço). Este contrato fecha a REGRA: a evolução por score/destino/
composição nunca troca a natureza do post de produto, venha a mensagem de
onde vier.

Furo que continuava aberto (reproduzido aqui sem a trava): a fonte que
NÃO é a líder edita a mensagem de produto para um cupom sem código com o
link da página da campanha. A composição fica indefinida (o cupom sem
código não tem âncora forte), o score do cupom é maior e o post do
notebook EVOLUI para o texto do cupom — mesma perda do 17/11.

Regra (pipeline.publicacao._natureza_preservada): o post exibe chave de
produto e pipeline.natureza diz que a mensagem não é produto → a
composição é tratada como REDUZ: não troca texto nem foto, não compõe
texto retido. Exceção única e anterior: a edição do LÍDER (a mensagem
cujo texto está no ar) espelha a própria fonte (SINCRONIZAR) — a fonte
mudar o próprio post é legítimo (I2: edição nunca cria post novo).

  01  edição de não-líder → cupom sem código com página: o post continua
      o do notebook (texto e foto), nas duas ordens de chegada
  02  edição de não-líder → evento com página e texto mais rico: idem
  03  mensagens NOVAS de cupom/evento da mesma campanha: nunca mexem no
      post do notebook (produção, inversa, simultâneo)
  04  controle positivo: produto × produto continua evoluindo por score
  05  a retenção de texto composto (lista sobre mecanismo) nunca reabre
      a porta, mesmo que componha
  06  exceção explícita: a edição do LÍDER segue a própria fonte

    python tests/test_post_de_produto.py
"""
import asyncio
import os
import sys
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_com_veiculo import (                            # noqa: E402
    AMZ, COD, DP, FUMOTOM, FUMOTOM_49878)
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, MOTIVOS, PROMOTOM, SAMUEL, cenario, msg, publicar)
from _harness_e5 import rodar                                   # noqa: E402
from database import db_get_post                                # noqa: E402
from pipeline import origem, publicacao, retencao_cupons        # noqa: E402
from pipeline.enriquecimento import enriquecer, enriquecer_edicao  # noqa: E402
from pipeline.montagem import montar                            # noqa: E402
from pipeline.natureza import natureza                          # noqa: E402

NOTEBOOK = DP + "B0CYW2N6TX"
PAGINA = "https://www.amazon.com.br/b?node=223186559011"
SAMUEL_NOTEBOOK = ("🔥 Notebook ASUS VivoBook Go 15 Ryzen 5 8GB 512GB\n\n💰 R$ 2219\n\n"
                   "https://amzn.to/4iReZd2\n\nanúncio")
CUPOM_SEM_CODIGO = ("🔥 Cupom Amazon\n\n🎟 R$ 20 OFF em compras acima de R$ 60\n\n"
                    "✅ Resgate aqui:\nhttps://amzn.to/4gbt4QN\n\nanúncio")
EVENTO_RICO = ("🚨 Caça ao Tesouro Prime — cupons escondidos em toda a Amazon!\n\n"
               "🎟 Procure os cupons nas páginas participantes\n"
               "✅ Válido para membros Prime\n✅ Corre que acaba\n\n"
               "https://amzn.to/4gbt4QN\n\nanúncio")


async def _editar(n):
    await publicacao.enviar(await montar(n), n, enr=enriquecer_edicao(n), is_edit=True)


def _texto(p):
    return (db_get_post(p) or {}).get("texto") or ""


def _edicao_de_nao_lider(texto_novo, urls_novas, ordem):
    """Fumotom (notebook com código) e Samuel (o mesmo notebook) no mesmo
    post; o SAMUEL edita para `texto_novo`. Na ordem de produção o líder é
    o Fumotom desde o início; na inversa o Samuel chega antes, o Fumotom
    evolui o post (score maior) e passa a ser o líder."""
    out = {}

    async def corpo(c):
        fum = msg(FUMOTOM, FUMOTOM_49878, urls_longas=[NOTEBOOK], cupons=COD, plat=AMZ)
        sam = msg(SAMUEL, SAMUEL_NOTEBOOK, urls_longas=[NOTEBOOK], plat=AMZ)
        for n in ((fum, sam) if ordem == "producao" else (sam, fum)):
            await publicar(n)
        post = origem.consultar(fum.chat, fum.msg_id)
        out["mesmo_post"] = post == origem.consultar(sam.chat, sam.msg_id)
        out["antes"] = _texto(post)
        edits_antes = len(c.edits)
        editada = msg(SAMUEL, texto_novo, urls_longas=urls_novas, plat=AMZ, msg_id=sam.msg_id)
        out["natureza"] = natureza(editada)
        MOTIVOS.clear()
        await _editar(editada)
        out["depois"] = _texto(post)
        out["motivos"] = list(MOTIVOS)
        out["edits"] = len(c.edits) - edits_antes
        out["novos"] = c.novos
        out["vinculo"] = origem.consultar(sam.chat, sam.msg_id) == post
    cenario(corpo)
    return out


def _checa_preservado(r, rot, o, natureza_esperada):
    r.check(o["mesmo_post"] and o["natureza"] == natureza_esperada,
            f"{rot}.cenario", f"mesmo_post={o['mesmo_post']} natureza={o['natureza']}")
    r.check(o["depois"] == o["antes"] and "Notebook ASUS" in o["depois"],
            f"{rot}.post_do_notebook_intacto", o["depois"][:70])
    r.check(o["edits"] == 0, f"{rot}.nem_texto_nem_foto_trocados", f"edits={o['edits']}")
    r.check(o["motivos"] == ["COMPOSICAO_PERDERIA_IDENTIDADE"],
            f"{rot}.motivo", str(o["motivos"]))
    r.check(o["novos"] == 1 and o["vinculo"], f"{rot}.sem_post_novo_I2",
            f"novos={o['novos']} vinculo={o['vinculo']}")


def test_01_edicao_para_cupom_sem_codigo(r):
    for ordem in ("producao", "inversa"):
        o = _edicao_de_nao_lider(CUPOM_SEM_CODIGO, [PAGINA], ordem)
        _checa_preservado(r, f"01.{ordem}", o, "cupom")


def test_02_edicao_para_evento(r):
    for ordem in ("producao", "inversa"):
        o = _edicao_de_nao_lider(EVENTO_RICO, [PAGINA], ordem)
        _checa_preservado(r, f"02.{ordem}", o, "evento")


def test_03_mensagens_novas_nunca_tocam_o_notebook(r):
    for ordem in ("producao", "inversa", "juntos"):
        out = {}

        async def corpo(c):
            ns = [msg(FUMOTOM, FUMOTOM_49878, urls_longas=[NOTEBOOK], cupons=COD, plat=AMZ),
                  msg(PROMOTOM, CUPOM_SEM_CODIGO, urls_longas=[NOTEBOOK], plat=AMZ),
                  msg(FADA, CUPOM_SEM_CODIGO.replace("🔥", "🚨"), urls_longas=[PAGINA], plat=AMZ),
                  msg(SAMUEL, EVENTO_RICO, urls_longas=[PAGINA], plat=AMZ)]
            if ordem == "juntos":
                await asyncio.gather(*(publicar(n) for n in ns))
            else:
                for n in (ns if ordem == "producao" else ns[::-1]):
                    await publicar(n)
            out["posts"] = [origem.consultar(n.chat, n.msg_id) for n in ns]
            out["texto"] = _texto(out["posts"][0])
            out["nat"] = [natureza(n) for n in ns]
        cenario(corpo)
        p = out["posts"]
        r.check(out["nat"] == ["produto", "cupom", "cupom", "evento"], f"03.{ordem}.naturezas",
                str(out["nat"]))
        r.check(p[0] not in p[1:], f"03.{ordem}.notebook_em_post_proprio", str(p))
        r.check("Notebook ASUS" in out["texto"] and "R$ 2219" in out["texto"]
                and "Cupom Amazon" not in out["texto"] and "Caça" not in out["texto"],
                f"03.{ordem}.texto_do_notebook", out["texto"][:70])


def test_04_produto_continua_evoluindo(r):
    """A trava é de NATUREZA, não congela o produto: o mesmo notebook com
    um texto mais rico (código) continua evoluindo o post."""
    out = {}

    async def corpo(c):
        sam = msg(SAMUEL, SAMUEL_NOTEBOOK, urls_longas=[NOTEBOOK], plat=AMZ)
        fum = msg(FUMOTOM, FUMOTOM_49878, urls_longas=[NOTEBOOK], cupons=COD, plat=AMZ)
        e_sam, _ = await publicar(sam)
        MOTIVOS.clear()
        e_fum, _ = await publicar(fum)
        post = origem.consultar(sam.chat, sam.msg_id)
        out.update(mesmo=post == origem.consultar(fum.chat, fum.msg_id),
                   scores=(e_sam.score, e_fum.score), motivos=list(MOTIVOS),
                   texto=_texto(post), novos=c.novos)
    cenario(corpo)
    r.check(out["mesmo"] and out["novos"] == 1, "04.um_post", str(out["novos"]))
    r.check(out["scores"][1] > out["scores"][0] and out["motivos"] == ["EVOLUI"],
            "04.evolui", f"{out['scores']} {out['motivos']}")
    r.check("BLACKPRIME15" in out["texto"], "04.texto_mais_rico_no_ar", out["texto"][:90])


TECLADO = "https://www.mercadolivre.com.br/teclado/p/MLB51435621"
LISTA_ML = ("https://lista.mercadolivre.com.br/_Container_13655781-335801003"
            "?coupon_campaign_id=C-1Q2W")


def test_05_retencao_nao_reabre_a_porta(r):
    """O único caminho que recalcula a composição depois da trava é a
    retenção de texto composto (lista COM destino sobre post sem destino).
    Hoje ela já recusa reter chave de produto; aqui ela é FORÇADA a
    compor, e a natureza preservada ainda assim não a chama: o post do
    produto fica. (Defesa em profundidade: se a retenção mudar, o
    contrato não muda junto.)"""
    chamadas, out = [], {}
    real = retencao_cupons.reter

    def _reter_forcado(cand, pub, faltantes, *, limite):
        chamadas.append(tuple(faltantes))
        return retencao_cupons.Retencao(texto=cand, retidas=tuple(faltantes))

    async def corpo(c):
        fum = msg(FUMOTOM, "🔥 Teclado Mecânico Redragon Kumara\n\n💰 R$ 199\n\nhttps://meli.la/1",
                  urls_longas=[TECLADO], plat="mercadolivre")
        sam = msg(SAMUEL, "Teclado Redragon Kumara R$ 199\nhttps://meli.la/2",
                  urls_longas=[TECLADO], plat="mercadolivre")
        await publicar(fum)
        await publicar(sam)
        post = origem.consultar(fum.chat, fum.msg_id)
        out["mesmo_post"] = post == origem.consultar(sam.chat, sam.msg_id)
        out["antes"] = _texto(post)
        editada = msg(SAMUEL, "🔥 Cupom Mercado Livre\n\n🎟 R$ 20 OFF acima de R$ 60: TECLA20\n\n"
                              "✅ Lista:\nhttps://meli.la/3", urls_longas=[LISTA_ML],
                      cupons=["TECLA20"], plat="mercadolivre", msg_id=sam.msg_id)
        out["natureza"], out["destinos"] = natureza(editada), enriquecer(editada).destinos
        edits_antes = len(c.edits)
        await _editar(editada)
        out["depois"], out["edits"] = _texto(post), len(c.edits) - edits_antes

    retencao_cupons.reter = _reter_forcado
    try:
        cenario(corpo)
    finally:
        retencao_cupons.reter = real
    r.check(out["mesmo_post"] and out["natureza"] == "cupom" and out["destinos"],
            "05.cenario", f"{out['mesmo_post']} {out['natureza']} {out['destinos']}")
    r.check(out["depois"] == out["antes"] and out["edits"] == 0, "05.post_intacto",
            f"edits={out['edits']} {out['depois'][:60]}")
    r.check(chamadas == [], "05.retencao_nao_chamada", str(chamadas))


def test_06_lider_segue_a_propria_fonte(r):
    """Exceção documentada (decisão SINCRONIZAR, acima da trava): o líder
    que muda a PRÓPRIA mensagem é espelhado; a edição não cria post novo."""
    out = {}

    async def corpo(c):
        fum = msg(FUMOTOM, FUMOTOM_49878, urls_longas=[NOTEBOOK], cupons=COD, plat=AMZ)
        await publicar(fum)
        post = origem.consultar(fum.chat, fum.msg_id)
        MOTIVOS.clear()
        await _editar(msg(FUMOTOM, CUPOM_SEM_CODIGO, urls_longas=[PAGINA], plat=AMZ,
                          msg_id=fum.msg_id))
        out.update(motivos=list(MOTIVOS), texto=_texto(post), novos=c.novos)
    cenario(corpo)
    r.check(out["motivos"] == ["SINCRONIZACAO"] and "R$ 20 OFF" in out["texto"]
            and out["novos"] == 1, "06.sincroniza", f"{out['motivos']} {out['texto'][:50]}")


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "CONTRATO DO POST DE PRODUTO · produto nunca vira cupom/evento"))
