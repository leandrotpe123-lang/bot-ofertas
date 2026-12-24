"""
CASO REAL 47696 (23/12/2026, 00:48 de Brasília) — a Smart TV LG saiu no canal
principal com a IMAGEM DOS CARDS DE CUPOM.

O que os logs de produção mostram (UTC):
  02:59:52  Fada dos Cupons 19606 — a lista "Resgatar todos (6)", com a
            página geral de cupons (shopee|url|…/m/cupom-de-desconto) e a
            foto dos cards → post de cupom -2189, no canal de cupons.
  03:40:39  Fada Promoções 16104 (Cadeira Syberflex): o encurtador não
            respondeu ao link do PRODUTO nas duas passagens
            (timeout_expansao, 3 s) — sobrou só a página → casou com -2189
            pela página e EVOLUIU o post de cupom com o texto da cadeira
            (img_nova=não).
  03:48:33  Fada Promoções 16105 (Smart TV): a 1ª passagem, também sem
            resposta no link do produto, casou com -2189 pela página
            (SCORE_NAO_EVOLUI) — e o vínculo de ORIGEM foi gravado (I1:
            "todo evento que casa alvo existente, inclusive descartes").
  03:48:35  a edição trouxe o SKU 1929663743.58269443382; pelo vínculo
            (fix=-2189, ofertas_compartilhadas=[]) EVOLUIU o post de cupom
            com o texto da TV, SEM trocar a imagem (troca_midia=nao), e a
            mudança de natureza o levou ao canal principal: post 47696.

O texto exato das mensagens não está nos logs; os daqui reproduzem o que os
logs MOSTRAM de cada passagem: a identidade (shopee|url|…/m/cupom-de-desconto
nas três), o score (4 → 6 → 8) e quantos links converteram (1/1, 1/2, 1/2 e
2/2). Na main (dd011bb) V01 reproduz o incidente passo a passo: EVOLUI 4→6
img_nova=não, SCORE_NAO_EVOLUI, OVERLAP_MATCH ofertas_compartilhadas=[]
fix=-1, EVOLUI 6→8 img_nova=não, MUDOU_DE_CANAL — a TV no principal com a
imagem m19606.

  V01  REPRODUÇÃO pelo caminho real (montar → publicacao.enviar), com o
       pedido de conversão e a série de reinjeção como o pipeline os faz:
       enquanto o link do produto está sem resposta, nada decide e nada se
       vincula; a cadeira nunca toca o post de cupom; a TV nasce no
       principal com a foto DELA; o post de cupom fica intacto
  V02  (c) o produto que NUNCA converte (sem nova passagem): não se junta ao
       post da página — vira post próprio
  V03  (a) a página não junta produtos diferentes, nem a mensagem só-página
       a um post que já mostra produto; página de campanha específica
       (/m/11-11) continua juntando
  V04  (b) o que é de fato a mesma coisa continua junto: página × página
       (duas fontes) e o mesmo cupom com código, pela chave dele
  V05  vínculo PROVISÓRIO: o descarte por encontro fraco grava provisório; a
       edição que mostra um PRODUTO que o post não tem é reavaliada pela
       família (post próprio, foto dela); o líder (vínculo confirmado) segue
       sincronizando — com a imagem DELE; confirmado nunca rebaixa
  V06  (d) a troca de imagem falha na sincronização que faz do cupom um
       produto: a edição é ATÔMICA — nem o texto muda —, o post NÃO muda de
       canal e a origem da mídia NÃO é gravada; a escrita seguinte com a
       imagem aplicada o leva, com a foto certa. E as variantes: o produto
       SEM imagem não muda o texto do post de cupom com imagem; o download
       que falha (Portão A) também não; o post que ficou no canal de cupons
       já mostrando produto (estado de antes desta frente) troca e muda
  V07  decisão pura: o texto do produto entra com a imagem dele
       (TROCA/natureza, exigida na evolução e na sincronização); sem a
       imagem dele, o post de cupom com imagem não muda de texto
       (NATUREZA_SEM_IMAGEM); post sem imagem segue as saídas de sempre; no
       descarte, nenhuma imagem do produto entra no post de cupom
       (PRESERVA/natureza); sem o fato, nada muda
  V08  a edição de um post JÁ publicado com o link sem resposta não o
       rebaixa: espera a nova passagem
  V09  banco: o vínculo legado e o de nascimento são confirmados; o
       provisório é guardado e lido; o vínculo confirmado não rebaixa
  V10  a página genérica vem da plataforma (host/caminho, sem esquema,
       "www.", parâmetros nem barra final); campanha específica e live não
  V11  a normalização real conta os links sem conversão (o "1/2" do log):
       1 quando o do produto não converte, 0 com todos convertidos
  V12  as guardas de borda: a mensagem que é MAIS que a página não se junta
       ao post só-página, nem a de conversão incompleta (a família também
       confere); o descarte que chega por uma ponte com prova (destino,
       código, número, lançamento) não é vínculo fraco; com identidade
       FORTE a mensagem segue agora mesmo com link pendente (a regra de
       sempre: "a que converteu segue agora")
  V13  a sequência INVERSA (revisão do PR #56): o produto incompleto vira
       post próprio primeiro (série esgotada) — com a identidade do TEXTO,
       sem a página —; o anúncio completo só-página que chega depois NÃO
       entra nele, e o seguinte junta-se ao anúncio (a página não fica
       presa ao post do produto); o SKU que aparece depois evolui o post do
       próprio produto
  V14  as defesas de baixo: a trava de canal no aplicador (sem a imagem do
       produto o post não sai do canal de cupons, com ela sai); a
       sincronização comum (sem troca de natureza) cuja imagem não entra não
       grava a origem da mídia; a mensagem que chegasse com a página e
       conversão incompleta (fora da normalização) também não junta

Execução (standalone):  python3 tests/test_vinculo_fraco_47696.py
"""
from __future__ import annotations

import asyncio
import os
import sys
import types
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_espelho_cupons as E                                 # noqa: E402
from _harness_e5 import rodar, Resultado                        # noqa: E402

import config                                                   # noqa: E402
import globals as g                                             # noqa: E402
import transitorio                                              # noqa: E402
from database import (db_exibida, db_get_post, db_ofertas_de_post,  # noqa: E402
                      db_origem_provisorio, db_registrar_post)
from database_conexao import _db                                # noqa: E402
from pipeline import canais, familia, origem, reinjecao         # noqa: E402
from pipeline import midia_politica as mp                       # noqa: E402
from pipeline.decisao import EVOLUIR, IGNORAR, decidir          # noqa: E402
from pipeline.enriquecimento import enriquecer                # noqa: E402
from pipeline.normalizacao_identidade import (ancora_da_conversao,  # noqa: E402
                                              eh_pagina_generica)
from pipeline.score_escala import V_CONTEUDO                  # noqa: E402

CANAL, PRINCIPAL = E.CANAL, E.GRUPO_DESTINO
FADA_CUPONS = config.GRUPO_ID["fadadoscupons"]
FADA_PROMOS = config.GRUPO_ID["fadapromos"]
PROMOTOM = config.GRUPO_ID["promotom"]

PAGINA = "https://shopee.com.br/m/cupom-de-desconto"
M_1111 = "https://shopee.com.br/m/11-11"
TV_URL = "https://shopee.com.br/product/1929663743/58269443382"
CADEIRA_URL = "https://shopee.com.br/product/1505860882/53169298071"

LISTA_19606 = "🚨 RESGATE TODOS AQUI 👇\n\nhttps://s.shopee.com.br/AAHdNLxGSX"
PAGINA_PROMOTOM = "🔥 Shopee — todas as lojas\n\nhttps://s.shopee.com.br/AAHdN1"
CADEIRA_16104 = ("🔥 Cadeira Ergonômica de Escritório Giratória Malha Mesh Respirável "
                 "Syberflex\n\n✅ R$ 227\n🎟 Resgate todos os cupons desta página + Pix:\n"
                 "https://s.shopee.com.br/6L703CSkau\n\nhttps://s.shopee.com.br/115SfDbbl6")
TV_16105 = ("🔥 Smart TV LG 4K UHD OLED evo AI WebOS 26 2026\n\n✅ R$ 6025\n"
            "🎟 Resgate todos os cupons desta página:\nhttps://s.shopee.com.br/gSDjokmQ1\n\n"
            "https://s.shopee.com.br/8fUupt5mW3")
FONE = ("🔥 Fone Bluetooth JBL Tune 520BT\n\n✅ R$ 199\n🎟 Resgate todos os cupons desta "
        "página:\nhttps://s.shopee.com.br/gSDjo2\n\nhttps://s.shopee.com.br/fone1")
CAMPANHA_1111_A = "🔥 Shopee 11.11 — começou\n\nhttps://s.shopee.com.br/1111a"
CAMPANHA_1111_B = "🚨 11.11 da Shopee no ar, aproveite\n\nhttps://s.shopee.com.br/1111b"
CUPOM_FONE10_A = "🎟 Cupom FONE10 — R$ 10 OFF\n\nhttps://s.shopee.com.br/cpA"
CUPOM_FONE10_B = "🚨 Use FONE10 e ganhe R$ 10 OFF\n\nhttps://s.shopee.com.br/cpB"


def n_(chat, texto, urls, msg_id, *, sem_conversao=0, foto=True, cupons=()):
    """A mensagem normalizada como produção a viu: as URLs que CONVERTERAM,
    quantas ficaram sem conversão (o "1/2" do log) e a foto dela (a tag da
    mídia é m<msg_id>)."""
    n = E.msg(chat, texto, urls_longas=urls, msg_id=msg_id, cupons=cupons)
    if foto:
        n = E.foto(n)
    # Como normalizar(): a página genérica que sobrou de uma conversão
    # incompleta não é âncora (normalizacao_identidade.ancora_da_conversao).
    return replace(n, links_sem_conversao=sem_conversao,
                   ancora_url=ancora_da_conversao(n.ancora_url, sem_conversao))


async def passagem(n, *, score, is_edit=False, sem_resposta=False):
    """Uma passagem como o pipeline a faz (orchestrator_pipeline): o pedido
    de conversão aberto antes de normalizar; a Shopee, sem resposta do
    encurtador, pede "sem_resposta"; com pedido, a próxima nova passagem da
    série é agendada, sem ele a série acaba — e só então a publicação."""
    pedido = transitorio.abrir()
    if sem_resposta:
        transitorio.pedir("sem_resposta")
    if pedido.motivo:
        reinjecao.agendar(n.chat, n.msg_id, pedido.motivo)
    else:
        reinjecao.concluir(n.chat, n.msg_id)
    await E.pub(n, score=score, is_edit=is_edit)
    await E.drenar()


def com_reinjecao(corpo):
    """A série de reinjeção INSTALADA, como no processo: a nova passagem
    agendada fica esperando (o teste conduz as passagens à mão)."""
    async def envolto(c):
        reinjecao._resetar_para_teste()
        dormir = reinjecao._dormir
        reinjecao._dormir = lambda _s: asyncio.Event().wait()
        reinjecao.instalar(object(), {int(FADA_PROMOS): object(),
                                      int(FADA_CUPONS): object(),
                                      int(PROMOTOM): object()},
                           lambda *_a, **_k: None)
        try:
            await corpo(c)
        finally:
            reinjecao._resetar_para_teste()
            reinjecao._dormir = dormir
    return envolto


def _midia(m):
    return getattr(getattr(m, "media", None), "tag", None)


def _ar(c, canal):
    return {i: (m.message, _midia(m)) for i, m in c.no_canal(canal).items()}


def _e_a_lista(publicado, tag):
    """O post de cupom como a lista o deixou: o texto DELA (nada de produto)
    e a imagem DELA."""
    texto, midia = publicado
    return "RESGATE TODOS AQUI" in texto and "R$" not in texto and midia == tag


def _com(publicados, trecho):
    return [(i, t, m) for i, (t, m) in publicados.items() if trecho in t]


# ══════════════════════════════════════════════════════════════════
def test_V01_reproducao_do_caso_47696(r: Resultado):
    out = {}
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 19606)
    cadeira = n_(FADA_PROMOS, CADEIRA_16104, [PAGINA], 16104, sem_conversao=1)
    tv_1 = n_(FADA_PROMOS, TV_16105, [PAGINA], 16105, sem_conversao=1)
    tv_2 = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 16105)

    async def corpo(c):
        await passagem(lista, score=4)
        out["cupom"] = E.principal_de(c, lista)
        await passagem(cadeira, score=6, sem_resposta=True)
        await passagem(cadeira, score=6, is_edit=True, sem_resposta=True)
        out["cadeira_pendente"] = (E.principal_de(c, cadeira), dict(_ar(c, CANAL)),
                                   dict(_ar(c, PRINCIPAL)))
        await passagem(tv_1, score=6, sem_resposta=True)
        out["tv_1"] = E.principal_de(c, tv_1)
        await passagem(tv_2, score=8, is_edit=True)
        out["vinculos"] = {k: origem.consultar(n.chat, n.msg_id)
                           for k, n in (("lista", lista), ("cadeira", cadeira), ("tv", tv_2))}
        out["serie"] = (reinjecao.em_curso(cadeira.chat, cadeira.msg_id),
                        reinjecao.em_curso(tv_2.chat, tv_2.msg_id))
        out["principal"], out["cupons"] = _ar(c, PRINCIPAL), _ar(c, CANAL)
        out["estado_cupom"] = db_get_post(out["cupom"]) if out["cupom"] else None
    E.cenario(com_reinjecao(corpo))
    cupom, vinc, principal, cupons = out["cupom"], out["vinculos"], out["principal"], out["cupons"]
    r.check(cupom is not None and cupom < 0, "V01.lista_nasce_no_canal_de_cupons", str(cupom))
    vinc_cad, cupons_cad, principal_cad = out["cadeira_pendente"]
    r.check(vinc_cad is None and len(cupons_cad) == 1
            and _e_a_lista(list(cupons_cad.values())[0], "m19606") and not principal_cad,
            "V01.cadeira_sem_resposta_nada_decide_nada_vincula", str(out["cadeira_pendente"])[:300])
    r.check(out["tv_1"] is None, "V01.tv_1a_leitura_nao_se_liga_ao_post_de_cupom", str(out["tv_1"]))
    r.check(len(cupons) == 1 and _e_a_lista(list(cupons.values())[0], "m19606"),
            "V01.post_de_cupom_intacto_texto_e_imagem", str(cupons)[:300])
    r.check("RESGATE TODOS AQUI" in ((out["estado_cupom"] or {}).get("texto") or ""),
            "V01.banco_do_cupom_intacto", str((out["estado_cupom"] or {}).get("texto"))[:80])
    r.check(vinc["lista"] == cupom and vinc["cadeira"] is None,
            "V01.cadeira_nunca_se_liga_a_nada", str(vinc))
    tv = _com(principal, "Smart TV")
    r.check(len(principal) == 1 and len(tv) == 1 and tv[0][2] == "m16105",
            "V01.tv_no_principal_com_a_foto_dela", str(principal)[:300])
    r.check(bool(tv) and vinc["tv"] is not None and vinc["tv"] > 0
            and canais.real(vinc["tv"]) == tv[0][0]
            and not db_origem_provisorio(str(FADA_PROMOS), 16105),
            "V01.tv_ligada_ao_post_dela_confirmado", str(vinc))
    r.check(out["serie"] == (True, False), "V01.cadeira_segue_na_serie_tv_concluiu",
            str(out["serie"]))


def test_V02_c_produto_que_nunca_converte_nao_vai_ao_post_da_pagina(r: Resultado):
    """Sem nova passagem (falha que não passa sozinha, ou a série esgotada),
    a mensagem segue com o que converteu — a regra de sempre —, mas a página
    que sobrou não a junta ao post de cupom: a conversão ficou incompleta."""
    out = {}
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 39606)
    cadeira = n_(FADA_PROMOS, CADEIRA_16104, [PAGINA], 36104, sem_conversao=1)

    async def corpo(c):
        out["ident"] = enriquecer(cadeira).ofertas
        await passagem(lista, score=4)
        out["cupom"] = E.principal_de(c, lista)
        await passagem(cadeira, score=6)            # sem pedido: segue agora
        out["cadeira"] = E.principal_de(c, cadeira)
        out["cupons"] = _ar(c, CANAL)
        out["texto_cupom"] = (db_get_post(out["cupom"]) or {}).get("texto", "")
    E.cenario(com_reinjecao(corpo))
    r.check(len(out["ident"]) == 1 and out["ident"][0].startswith("shopee|txt|"),
            "V02.identidade_do_texto_nao_a_pagina", str(out["ident"]))
    r.check(out["cadeira"] is not None and out["cadeira"] != out["cupom"],
            "V02.post_proprio_nunca_o_da_pagina", str(out))
    lista_no_ar = out["cupons"].get(canais.real(out["cupom"]))
    r.check(lista_no_ar is not None and _e_a_lista(lista_no_ar, "m39606")
            and "RESGATE TODOS AQUI" in out["texto_cupom"],
            "V02.post_de_cupom_intacto", str(out["cupons"])[:300])


def test_V03_a_pagina_nao_junta_coisas_diferentes(r: Resultado):
    out = {}
    # (a1) dois produtos DIFERENTES, cada um só com a página (link do produto
    # sem conversão): dois posts
    cadeira = n_(FADA_PROMOS, CADEIRA_16104, [PAGINA], 46104, sem_conversao=1)
    fone = n_(PROMOTOM, FONE, [PAGINA], 46105, sem_conversao=1)
    # (a2) a mensagem SÓ página não se junta ao post que já mostra produto
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 49606)
    lider = n_(FADA_PROMOS, PAGINA_PROMOTOM, [PAGINA], 46200)
    lider_tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 46200)
    so_pagina = n_(PROMOTOM, "🔥 TODAS AS LOJAS — resgate aqui 👇\n\nhttps://s.shopee.com.br/x9",
                   [PAGINA], 46300)
    # (a3) página de campanha ESPECÍFICA continua sendo identidade
    c1111_a = n_(FADA_CUPONS, CAMPANHA_1111_A, [M_1111], 46401)
    c1111_b = n_(PROMOTOM, CAMPANHA_1111_B, [M_1111], 46402)

    async def corpo(c):
        out["ident_a1"] = (enriquecer(cadeira).ofertas, enriquecer(fone).ofertas)
        await passagem(cadeira, score=6)
        await passagem(fone, score=6)
        out["a1"] = (E.principal_de(c, cadeira), E.principal_de(c, fone))
    E.cenario(com_reinjecao(corpo))

    async def corpo2(c):
        await passagem(lista, score=4)
        await passagem(lider, score=6)                       # página × página: evolui
        await passagem(lider_tv, score=8, is_edit=True)      # o líder vira a TV
        out["tv"] = E.principal_de(c, lider_tv)
        out["ident_so_pagina"] = enriquecer(so_pagina).ofertas
        await passagem(so_pagina, score=4)
        out["so_pagina"] = E.principal_de(c, so_pagina)
    E.cenario(com_reinjecao(corpo2))

    async def corpo3(c):
        await passagem(c1111_a, score=4)
        await passagem(c1111_b, score=6)
        out["a3"] = (E.principal_de(c, c1111_a), E.principal_de(c, c1111_b))
    E.cenario(com_reinjecao(corpo3))
    ia, ib = out["ident_a1"]
    r.check(ia != ib and all(len(i) == 1 and i[0].startswith("shopee|txt|") for i in (ia, ib)),
            "V03.a1_incompletas_sem_a_pagina_identidades_distintas", str(out["ident_a1"]))
    a, b = out["a1"]
    r.check(a is not None and b is not None and a != b, "V03.a1_produtos_diferentes_separados",
            str(out["a1"]))
    r.check(out["tv"] is not None and out["tv"] > 0, "V03.a2_premissa_post_da_tv_no_principal",
            str(out["tv"]))
    r.check(out["ident_so_pagina"] == [f"shopee|url|{PAGINA}"],
            "V03.a2_premissa_mensagem_e_so_a_pagina", str(out["ident_so_pagina"]))
    r.check(out["so_pagina"] is not None and out["so_pagina"] != out["tv"],
            "V03.a2_so_pagina_nao_entra_no_post_de_produto", str(out))
    x, y = out["a3"]
    r.check(x is not None and x == y, "V03.a3_campanha_especifica_continua_junta", str(out["a3"]))


def test_V04_b_o_que_e_igual_continua_junto(r: Resultado):
    out = {}
    pag_a = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 59606)
    pag_b = n_(PROMOTOM, PAGINA_PROMOTOM, [PAGINA], 59607)
    cup_a = n_(FADA_CUPONS, CUPOM_FONE10_A, [PAGINA], 59701, cupons=["FONE10"])
    cup_b = n_(PROMOTOM, CUPOM_FONE10_B, [PAGINA], 59702, cupons=["FONE10"])

    async def corpo(c):
        out["ident_b1"] = (enriquecer(pag_a).ofertas, enriquecer(pag_b).ofertas)
        await passagem(pag_a, score=4)
        await passagem(pag_b, score=4)
        out["pagina"] = (E.principal_de(c, pag_a), E.principal_de(c, pag_b))
    E.cenario(com_reinjecao(corpo))

    async def corpo2(c):
        await passagem(cup_a, score=6)
        await passagem(cup_b, score=6)
        out["cupom"] = (E.principal_de(c, cup_a), E.principal_de(c, cup_b))
    E.cenario(com_reinjecao(corpo2))
    hub = [f"shopee|url|{PAGINA}"]
    r.check(out["ident_b1"] == (hub, hub), "V04.b1_premissa_duas_mensagens_so_pagina",
            str(out["ident_b1"]))
    a, b = out["pagina"]
    # DECISÃO (familia, PÁGINA GENÉRICA): página × página junta textos
    # DIFERENTES — o caso 46738 aceito pelo dono.
    r.check(a is not None and a == b, "V04.b1_pagina_x_pagina_textos_diferentes_um_post",
            str(out["pagina"]))
    a, b = out["cupom"]
    r.check(a is not None and a == b, "V04.b2_mesmo_codigo_um_post", str(out["cupom"]))


def test_V05_vinculo_provisorio(r: Resultado):
    out = {}
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 69606)
    pag = n_(PROMOTOM, PAGINA_PROMOTOM, [PAGINA], 69607)
    pag_tv = n_(PROMOTOM, TV_16105, [PAGINA, TV_URL], 69607)

    async def corpo(c):
        await passagem(lista, score=6)
        out["cupom"] = E.principal_de(c, lista)
        await passagem(pag, score=4)                          # SCORE_NAO_EVOLUI
        out["ligou"] = (E.principal_de(c, pag), db_origem_provisorio(str(PROMOTOM), 69607))
        await passagem(pag_tv, score=8, is_edit=True)          # mostra a TV
        out["depois"] = (E.principal_de(c, pag_tv), db_origem_provisorio(str(PROMOTOM), 69607))
        out["principal"], out["cupons"] = _ar(c, PRINCIPAL), _ar(c, CANAL)
    E.cenario(com_reinjecao(corpo))
    r.check(out["ligou"] == (out["cupom"], True), "V05.descarte_por_encontro_fraco_e_provisorio",
            str(out["ligou"]))
    r.check(len(out["cupons"]) == 1 and _e_a_lista(list(out["cupons"].values())[0], "m69606"),
            "V05.post_de_cupom_intacto", str(out["cupons"])[:300])
    tv = _com(out["principal"], "Smart TV")
    vinc, prov = out["depois"]
    r.check(len(tv) == 1 and tv[0][2] == "m69607" and vinc is not None and vinc > 0
            and canais.real(vinc) == tv[0][0] and prov is False,
            "V05.reavaliado_post_proprio_com_a_foto_dela", str(out)[:400])

    # Controle: o LÍDER (vínculo confirmado) segue o caso 46738 — a edição
    # sincroniza o post, que vira produto e muda de canal com a imagem DELE.
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 69706)
    lider = n_(FADA_PROMOS, PAGINA_PROMOTOM, [PAGINA], 69707)
    lider_tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 69707)

    async def corpo2(c):
        await passagem(lista, score=4)
        await passagem(lider, score=6)                        # EVOLUI: líder
        out["lider_prov"] = db_origem_provisorio(str(FADA_PROMOS), 69707)
        await passagem(lider_tv, score=8, is_edit=True)
        out["lider"] = (E.principal_de(c, lider_tv), _ar(c, PRINCIPAL), _ar(c, CANAL))
    E.cenario(com_reinjecao(corpo2))
    vinc, principal, cupons = out["lider"]
    tv = _com(principal, "Smart TV")
    r.check(out["lider_prov"] is False, "V05.lider_confirmado", str(out["lider_prov"]))
    r.check(vinc is not None and vinc > 0 and len(tv) == 1 and tv[0][2] == "m69707"
            and not cupons, "V05.lider_sincroniza_e_muda_com_a_imagem_dele",
            f"{vinc} {principal} {cupons}"[:300])

    # Confirmado não rebaixa: o criador descartado depois segue confirmado.
    async def corpo3(c):
        n = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 69806)
        await passagem(n, score=6)
        await passagem(n, score=4, is_edit=True)
        out["criador"] = (E.principal_de(c, n), db_origem_provisorio(str(FADA_CUPONS), 69806))
    E.cenario(com_reinjecao(corpo3))
    r.check(out["criador"][0] is not None and out["criador"][1] is False,
            "V05.criador_nunca_provisorio", str(out["criador"]))


def _falha_midia(estado):
    """Regra do Telegram falso: a edição COM arquivo falha enquanto
    estado["falha"]."""
    def regra(dest, op, kw):
        if op == "edit_message" and kw.get("file") is not None and estado["falha"]:
            return 0.0, RuntimeError("MEDIA_EMPTY")
        return 0.0, None
    return regra


def test_V06_d_troca_de_imagem_falha_nao_muda_de_canal(r: Resultado):
    out = {}
    estado = {"falha": True}
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 79606)
    lider = n_(FADA_PROMOS, PAGINA_PROMOTOM, [PAGINA], 79607)
    lider_tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 79607)

    async def corpo(c):
        await passagem(lista, score=4)
        out["cupom"] = E.principal_de(c, lista)
        await passagem(lider, score=6)                        # líder
        out["midia_antes"] = ((db_get_post(out["cupom"]) or {}).get("midia_chat"),
                              g.midia_aceita_get(out["cupom"]))
        await passagem(lider_tv, score=8, is_edit=True)       # a imagem não entra
        out["falhou"] = (E.principal_de(c, lider_tv), _ar(c, PRINCIPAL), _ar(c, CANAL),
                         (db_get_post(out["cupom"]) or {}).get("midia_chat"),
                         g.midia_aceita_get(out["cupom"]))
        estado["falha"] = False
        await passagem(lider_tv, score=8, is_edit=True)       # agora entra
        out["entrou"] = (E.principal_de(c, lider_tv), _ar(c, PRINCIPAL), _ar(c, CANAL))
    E.cenario(com_reinjecao(corpo), cli=E.Cliente(regra=_falha_midia(estado)))
    cupom = out["cupom"]
    vinc, principal, cupons, midia_chat, aceita = out["falhou"]
    r.check(vinc == cupom and not principal and len(cupons) == 1,
            "V06.sem_a_imagem_nao_muda_de_canal", f"{vinc} {principal} {cupons}"[:300])
    no_ar = list(cupons.values())[0] if cupons else ("", None)
    r.check("Smart TV" not in no_ar[0] and "todas as lojas" in no_ar[0] and no_ar[1] == "m79606",
            "V06.atomica_nem_o_texto_vira_produto", str(cupons)[:200])
    r.check((midia_chat, aceita) == out["midia_antes"],
            "V06.origem_da_midia_nao_gravada", f"{(midia_chat, aceita)} antes={out['midia_antes']}")
    vinc, principal, cupons = out["entrou"]
    tv = _com(principal, "Smart TV")
    r.check(vinc is not None and vinc > 0 and len(tv) == 1 and tv[0][2] == "m79607"
            and not cupons, "V06.com_a_imagem_aplicada_muda_com_a_foto_certa",
            f"{vinc} {principal} {cupons}"[:300])


def _cupom_com_lider(c, out, base):
    """O post de cupom da lista (Fada dos Cupons, foto m<base>) com o líder
    da Fada Promoções (página × página, evolui): o cenário 46738."""
    async def montar():
        lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], base)
        await passagem(lista, score=4)
        out["cupom"] = E.principal_de(c, lista)
        await passagem(n_(FADA_PROMOS, PAGINA_PROMOTOM, [PAGINA], base + 1), score=6)
    return montar()


def _intacto(c, out, tag):
    """O post de cupom segue de cupom: texto do líder (a página), a foto da
    lista, no canal de cupons; nada no principal."""
    cupons, principal = _ar(c, CANAL), _ar(c, PRINCIPAL)
    no_ar = cupons.get(canais.real(out["cupom"]), ("", None))
    return (not principal and "Smart TV" not in no_ar[0] and "todas as lojas" in no_ar[0]
            and no_ar[1] == tag), f"{cupons} {principal}"[:300]


def test_V06b_produto_sem_imagem_nao_vira_o_post_de_cupom(r: Resultado):
    """O líder edita a mensagem para a TV SEM foto: o post de cupom tem a foto
    da lista e a do produto não vem — o texto não vira produto sozinho."""
    out = {}

    async def corpo(c):
        await _cupom_com_lider(c, out, 89606)
        tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 89607, foto=False)
        await passagem(tv, score=8, is_edit=True)
        out["ok"] = _intacto(c, out, "m89606")
        out["vinc"] = E.principal_de(c, tv)
    E.cenario(com_reinjecao(corpo))
    ok, prova = out["ok"]
    r.check(ok, "V06b.post_de_cupom_intacto", prova)
    r.check(out["vinc"] == out["cupom"], "V06b.vinculo_do_lider_segue", str(out))


def test_V06c_download_falha_nao_vira_o_post_de_cupom(r: Resultado):
    """O criador (não mais o líder) edita a lista para a TV com foto: a
    evolução troca a natureza, mas o download falha no Portão A — a decisão
    refeita sem a imagem não muda o texto."""
    out = {}

    async def corpo(c):
        await _cupom_com_lider(c, out, 89706)

        async def falha(*_a, **_k):
            raise ConnectionError("download caiu")
        c.download_media = falha
        tv = n_(FADA_CUPONS, TV_16105, [PAGINA, TV_URL], 89706)
        await passagem(tv, score=8, is_edit=True)
        out["ok"] = _intacto(c, out, "m89706")
    E.cenario(com_reinjecao(corpo))
    ok, prova = out["ok"]
    r.check(ok, "V06c.post_de_cupom_intacto", prova)


def test_V06d_post_de_cupom_que_ja_mostra_produto_troca_e_muda(r: Resultado):
    """Estado de ANTES desta frente: o post vive no canal de cupons, já com o
    texto do produto e a foto da lista. A edição seguinte do líder, com a
    foto, troca a imagem e o leva ao principal."""
    out = {}
    sku = "shopee|1929663743.58269443382"

    async def corpo(c):
        await _cupom_com_lider(c, out, 89806)
        cupom = out["cupom"]
        est = db_get_post(cupom)
        db_registrar_post(cupom, [f"shopee|url|{PAGINA}", sku], 8, "🔥 Smart TV LG (antigo)",
                          "shopee", est["lider"], est["janela_fim"], est["edit_count"],
                          exibidas=[sku], lider_msg=89807)
        tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 89807)
        await passagem(tv, score=8, is_edit=True)
        out["fim"] = (E.principal_de(c, tv), _ar(c, PRINCIPAL), _ar(c, CANAL))
    E.cenario(com_reinjecao(corpo))
    vinc, principal, cupons = out["fim"]
    tv = _com(principal, "Smart TV")
    r.check(vinc is not None and vinc > 0 and len(tv) == 1 and tv[0][2] == "m89807"
            and not cupons, "V06d.troca_e_muda_com_a_foto_certa", f"{vinc} {principal} {cupons}"[:300])


def _norm_decisao(chat, msg_id=1):
    """Mensagem normalizada de verdade (a decisão é pura e lê o contrato)."""
    return replace(n_(chat, TV_16105, [PAGINA, TV_URL], msg_id), midia_key=f"k-{msg_id}")


def test_V07_decisao_natureza_pura(r: Resultado):
    estado = {"score": 4, "janela_fim": 9e12, "lider": str(FADA_CUPONS), "lider_msg": 1,
              "edit_count": 0, "texto": "lista", "ts": 0, "midia_chat": str(FADA_CUPONS),
              "score_versao": V_CONTEUDO}
    montada = types.SimpleNamespace(texto="TV", imagem=None, msg_id=2)
    norm = _norm_decisao(FADA_PROMOS, 2)
    base = dict(midia_key_aceita="k-1", midia_candidata=True)
    d0 = decidir(norm, montada, 8, dict(estado), 1.0, False, **base)
    d1 = decidir(norm, montada, 8, dict(estado), 1.0, False, muda_natureza=True, **base)
    r.check(d0.acao == EVOLUIR and not d0.trocar_midia
            and d0.motivo_midia == mp.PRESERVA_MESMA_CLASSE,
            "V07.sem_o_fato_nada_muda", f"{d0.acao} {d0.motivo_midia}")
    r.check(d1.acao == EVOLUIR and d1.trocar_midia and d1.motivo_midia == mp.TROCA_NATUREZA
            and d1.exigir_imagem and d1.muda_natureza,
            "V07.evolucao_leva_a_imagem_do_produto", f"{d1.acao} {d1.motivo_midia} {d1.exigir_imagem}")
    d2 = decidir(norm, montada, 2, dict(estado), 1.0, False, muda_natureza=True, **base)
    r.check(d2.acao == IGNORAR and not d2.trocar_midia and d2.motivo_midia == mp.PRESERVA_NATUREZA,
            "V07.descarte_nao_poe_a_imagem_do_produto_no_cupom", f"{d2.acao} {d2.motivo_midia}")
    d3 = decidir(norm, montada, 8, dict(estado), 1.0, False, muda_natureza=True,
                 midia_key_aceita="k-2", midia_candidata=True)
    r.check(not d3.trocar_midia and d3.motivo_midia == mp.PRESERVA_MIDIA_IGUAL,
            "V07.mesma_imagem_sem_troca", d3.motivo_midia)
    d4 = decidir(norm, montada, 8, dict(estado), 1.0, False, muda_natureza=True,
                 midia_key_aceita="k-1", midia_candidata=False)
    r.check(d4.acao == IGNORAR and d4.motivo == "NATUREZA_SEM_IMAGEM" and not d4.trocar_midia
            and d4.muda_natureza, "V07.sem_a_imagem_do_produto_o_texto_nao_muda",
            f"{d4.acao} {d4.motivo} {d4.motivo_midia}")
    sem_midia = dict(estado, midia_chat=mp.SEM_MIDIA)
    d5 = decidir(norm, montada, 8, dict(sem_midia), 1.0, False, muda_natureza=True,
                 midia_key_aceita="", midia_candidata=False)
    r.check(d5.acao == EVOLUIR and not d5.trocar_midia,
            "V07.post_sem_imagem_muda_o_texto_sem_imagem", f"{d5.acao} {d5.motivo_midia}")
    d6 = decidir(norm, montada, 8, dict(sem_midia), 1.0, False, muda_natureza=True,
                 midia_key_aceita="", midia_candidata=True)
    r.check(d6.acao == EVOLUIR and d6.trocar_midia and d6.motivo_midia == mp.TROCA_POST_SEM_MIDIA,
            "V07.post_sem_imagem_saida_de_sempre", f"{d6.acao} {d6.motivo_midia}")
    # Sincronização do LÍDER: a troca de natureza é atômica; sem ela, nada muda
    lider = dict(estado, lider=str(FADA_PROMOS), lider_msg=2)
    s1 = decidir(norm, montada, 8, dict(lider), 1.0, True, muda_natureza=True, **base)
    s0 = decidir(norm, montada, 8, dict(lider), 1.0, True, **base)
    r.check(s1.acao == "SINCRONIZAR" and s1.motivo_midia == mp.TROCA_NATUREZA and s1.exigir_imagem,
            "V07.sincronizacao_exige_a_imagem_do_produto",
            f"{s1.acao} {s1.motivo_midia} {s1.exigir_imagem}")
    r.check(s0.acao == "SINCRONIZAR" and not s0.exigir_imagem,
            "V07.sincronizacao_sem_o_fato_como_sempre", f"{s0.acao} {s0.exigir_imagem}")
    s2 = decidir(norm, montada, 8, dict(lider, midia_chat=mp.SEM_MIDIA), 1.0, True,
                 muda_natureza=True, midia_key_aceita="", midia_candidata=True)
    r.check(s2.acao == "SINCRONIZAR" and s2.motivo_midia == mp.TROCA_POST_SEM_MIDIA
            and not s2.exigir_imagem, "V07.sincronizacao_post_sem_imagem_nao_exige",
            f"{s2.acao} {s2.motivo_midia} {s2.exigir_imagem}")
    so = decidir(norm, montada, 8, dict(estado), 1.0, False, muda_natureza=True,
                 so_imagem=True, **base)
    r.check(so.acao == IGNORAR and not so.trocar_midia,
            "V07.fonte_so_imagem_nao_poe_produto_no_cupom", f"{so.acao} {so.motivo_midia}")


def test_V08_edicao_com_link_sem_resposta_nao_rebaixa_o_post(r: Resultado):
    out = {}
    tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 86105)
    tv_sem = n_(FADA_PROMOS, TV_16105 + "\n\nAtualizado", [PAGINA], 86105, sem_conversao=1)

    async def corpo(c):
        await passagem(tv, score=8)
        chave = E.principal_de(c, tv)
        out["antes"] = ((db_get_post(chave) or {}).get("texto"), _ar(c, PRINCIPAL))
        await passagem(tv_sem, score=8, is_edit=True, sem_resposta=True)
        out["depois"] = ((db_get_post(chave) or {}).get("texto"), _ar(c, PRINCIPAL),
                         E.principal_de(c, tv_sem))
        out["chave"] = chave
    E.cenario(com_reinjecao(corpo))
    texto, ar, vinc = out["depois"]
    r.check(texto == out["antes"][0] and ar == out["antes"][1] and vinc == out["chave"],
            "V08.post_intacto_esperando_a_nova_passagem", str(out)[:300])


def test_V09_banco_do_vinculo(r: Resultado):
    E._zerar_banco()
    with _db() as db:
        cols = {row[1]: row for row in db.execute("PRAGMA table_info(origem_post)")}
        db.execute("INSERT INTO origem_post(chat,msg_id,dest,ts) VALUES('legado',1,10,0)")
    col = cols.get("provisorio")
    r.check(col is not None and col[3] == 1 and str(col[4]) == "0",
            "V09.coluna_not_null_padrao_0", str(col))
    r.check(db_origem_provisorio("legado", 1) is False, "V09.legado_confirmado")
    db_registrar_post(20, ["shopee|x"], 4, "t", "shopee", "c", 9e12, 0,
                      chat_origem="nasc", msg_id_origem=2)
    r.check(origem.consultar("nasc", 2) == 20 and db_origem_provisorio("nasc", 2) is False,
            "V09.nascimento_confirmado")
    origem.registrar("enc", 3, 30, provisorio=True)
    r.check(db_origem_provisorio("enc", 3) is True, "V09.provisorio_guardado")
    origem.registrar("enc", 3, 30, provisorio=False)
    r.check(db_origem_provisorio("enc", 3) is False, "V09.confirma")
    origem.registrar("enc", 3, 30, provisorio=True)
    r.check(db_origem_provisorio("enc", 3) is False, "V09.confirmado_nao_rebaixa_no_mesmo_post")
    origem.registrar("enc", 3, 31, provisorio=True)
    r.check(origem.consultar("enc", 3) == 31 and db_origem_provisorio("enc", 3) is True,
            "V09.outro_post_por_encontro_fraco_e_provisorio")
    E._zerar_banco()


def test_V10_pagina_generica_da_plataforma(r: Resultado):
    casos = {
        "shopee|url|https://shopee.com.br/m/cupom-de-desconto": True,
        "shopee|url|https://www.shopee.com.br/m/cupom-de-desconto/?mmp_pid=x": True,
        "shopee|url|shopee.com.br/m/cupom-de-desconto": True,
        "shopee|url|https://shopee.com.br/m/11-11": False,
        "shopee|url|https://shopee.com.br/m/figurinhas?mmp_pid=an_1": False,
        "shopee|url|https://live.shopee.com.br/live/7199917": False,
        "shopee|1929663743.58269443382": False,
        "shopee|cupb|geral": False,
        "": False,
    }
    errados = {k: v for k, v in casos.items() if familia.eh_pagina_generica(k) is not v}
    r.check(not errados, "V10.pagina_generica_so_a_declarada", str(errados))
    r.check(not familia.eh_chave_container("shopee|url|https://shopee.com.br/m/cupom-de-desconto"),
            "V10.pagina_nao_e_container")
    r.check(eh_pagina_generica(PAGINA) and not eh_pagina_generica(M_1111)
            and not eh_pagina_generica(""), "V10.decisao_unica_de_url")
    r.check(ancora_da_conversao(PAGINA, 1) == "" and ancora_da_conversao(PAGINA, 0) == PAGINA
            and ancora_da_conversao(M_1111, 1) == M_1111,
            "V10.so_a_pagina_generica_de_conversao_incompleta_perde_a_ancora")


def test_V11_normalizacao_conta_os_links_sem_conversao(r: Resultado):
    from pipeline import normalizacao
    from pipeline.ingestao import MensagemBruta, links_de

    async def resolver(converter, msg_id=0, texto=""):
        """Afiliação simulada (sem rede): converte só a página de cupons —
        o link do produto ficou sem resposta."""
        mapa = {u: PAGINA for u in converter if "gSDjokmQ1" in u}
        return mapa, dict(mapa), ["shopee"] * len(mapa)

    async def resolver_tudo(converter, msg_id=0, texto=""):
        mapa = {u: (PAGINA if "gSDjokmQ1" in u else TV_URL) for u in converter}
        return mapa, dict(mapa), ["shopee"] * len(mapa)

    async def resolver_campanha(converter, msg_id=0, texto=""):
        """Sobrou uma página de campanha ESPECÍFICA (não a genérica)."""
        mapa = {u: M_1111 for u in converter if "gSDjokmQ1" in u}
        return mapa, dict(mapa), ["shopee"] * len(mapa)

    real = normalizacao.resolver_e_afiliar
    out, ancora, ident = {}, {}, {}
    try:
        for nome, fn in (("parcial", resolver), ("completa", resolver_tudo),
                         ("campanha", resolver_campanha)):
            normalizacao.resolver_e_afiliar = fn
            b = MensagemBruta(msg_id=116105, chat=str(FADA_PROMOS), texto=TV_16105,
                              links=links_de(TV_16105), tem_midia=False, media_obj=None)
            n = asyncio.run(normalizacao.normalizar(b))
            out[nome] = (getattr(n, "links_sem_conversao", None), len(getattr(n, "mapa", {}) or {}))
            ancora[nome] = getattr(n, "ancora_url", None)
            ident[nome] = enriquecer(n).ofertas if n else None
    finally:
        normalizacao.resolver_e_afiliar = real
    r.check(out.get("parcial") == (1, 1), "V11.um_sem_conversao", str(out))
    r.check(out.get("completa") == (0, 2), "V11.completa_zero", str(out))
    r.check(ancora.get("parcial") == "" and len(ident.get("parcial") or []) == 1
            and ident["parcial"][0].startswith("shopee|txt|"),
            "V11.pagina_que_sobrou_nao_e_ancora_identidade_do_texto", f"{ancora} {ident}")
    r.check("11-11" in (ancora.get("campanha") or "")
            and ident.get("campanha") == [f"shopee|url|{ancora.get('campanha')}"],
            "V11.campanha_especifica_segue_ancora", f"{ancora} {ident}")


def test_V12_guardas_de_borda(r: Resultado):
    from pipeline import publicacao
    from pipeline.decisao import Decisao
    out = {}

    async def corpo(c):
        lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 129606)
        await passagem(lista, score=4)
        out["cupom"] = cupom = E.principal_de(c, lista)
        hub = f"shopee|url|{PAGINA}"
        # mais que a página: a página + outra âncora (sintético na família)
        out["mais"] = familia.post_da_familia([hub, "shopee|cupb|x"], titulo="x")
        out["so"] = familia.post_da_familia([hub], titulo="x")
        out["incompleta"] = familia.post_da_familia([hub], titulo="x", completa=False)
        ign = Decisao(IGNORAR, "SCORE_NAO_EVOLUI")
        out["ponte"] = publicacao._encontro_fraco(ign, [hub], cupom, pontes=True)
        out["fraco"] = publicacao._encontro_fraco(ign, [hub], cupom, pontes=False)
        out["evolui"] = publicacao._encontro_fraco(Decisao(EVOLUIR, "EVOLUI"), [hub], cupom,
                                                   pontes=False)
        # forte com link pendente: segue agora (nenhuma espera)
        tv = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 126105, sem_conversao=1)
        await passagem(tv, score=8, sem_resposta=True)
        out["forte"] = (E.principal_de(c, tv), reinjecao.em_curso(tv.chat, tv.msg_id))
    E.cenario(com_reinjecao(corpo))
    r.check(out["so"] == out["cupom"] and out["mais"] is None,
            "V12.mais_que_a_pagina_nao_se_junta", str(out))
    r.check(out["incompleta"] is None, "V12.familia_tambem_confere_a_completude", str(out))
    r.check(out["ponte"] is False and out["fraco"] is True and out["evolui"] is False,
            "V12.ponte_com_prova_e_evolucao_nao_sao_fracas", str(out))
    vinc, pendente = out["forte"]
    r.check(vinc is not None and vinc > 0 and pendente is True,
            "V12.forte_segue_agora_com_link_pendente", str(out["forte"]))


def test_V13_produto_incompleto_primeiro_nao_vira_alvo_da_pagina(r: Resultado):
    """Revisão do PR #56 (sequência inversa): o produto que não converteu
    vira post próprio PRIMEIRO (série esgotada: segue com o que converteu);
    o anúncio completo só-página que chega depois não pode entrar nele."""
    out = {}
    hub = f"shopee|url|{PAGINA}"
    cadeira = n_(FADA_PROMOS, CADEIRA_16104, [PAGINA], 136104, sem_conversao=1)
    cadeira_sku = n_(FADA_PROMOS, CADEIRA_16104, [PAGINA, CADEIRA_URL], 136104)
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 139606)
    outra = n_(PROMOTOM, PAGINA_PROMOTOM, [PAGINA], 139607)

    async def corpo(c):
        await passagem(cadeira, score=6)                      # sem pedido: segue agora
        out["produto"] = p = E.principal_de(c, cadeira)
        out["ancoras_produto"] = set(db_ofertas_de_post(p)) | db_exibida(p) if p else set()
        await passagem(lista, score=4)                        # anúncio completo, depois
        out["anuncio"] = E.principal_de(c, lista)
        await passagem(outra, score=4)                        # outro anúncio da página
        out["outra"] = E.principal_de(c, outra)
        await passagem(cadeira_sku, score=8, is_edit=True)    # o SKU aparece
        out["fim"] = (E.principal_de(c, cadeira_sku), _ar(c, PRINCIPAL), _ar(c, CANAL))
    E.cenario(com_reinjecao(corpo))
    p, a = out["produto"], out["anuncio"]
    r.check(p is not None and hub not in out["ancoras_produto"],
            "V13.post_do_produto_incompleto_nao_guarda_a_pagina",
            f"{p} {sorted(out['ancoras_produto'])}")
    r.check(a is not None and a != p, "V13.anuncio_completo_nao_entra_no_post_do_produto",
            str(out))
    r.check(out["outra"] == a, "V13.a_pagina_junta_os_anuncios_nao_fica_presa_ao_produto",
            str(out))
    vinc, principal, cupons = out["fim"]
    cad = _com(principal, "Cadeira")
    r.check(vinc is not None and vinc > 0 and len(cad) == 1 and cad[0][2] == "m136104"
            and canais.real(vinc) == cad[0][0],
            "V13.o_sku_evolui_o_post_do_proprio_produto", f"{vinc} {principal}"[:300])
    lista_no_ar = cupons.get(canais.real(a)) if a else None
    r.check(lista_no_ar is not None and _e_a_lista(lista_no_ar, "m139606"),
            "V13.anuncio_intacto", str(cupons)[:300])


def test_V14_defesas_de_baixo(r: Resultado):
    from pipeline import publicacao_aplicadores as apl
    out = {}
    lista = n_(FADA_CUPONS, LISTA_19606, [PAGINA], 149606)

    async def corpo(c):
        await passagem(lista, score=4)
        cupom = E.principal_de(c, lista)
        sku = ["shopee|1929663743.58269443382"]
        # a trava do aplicador, direto: sem a imagem, fica; com ela, muda
        out["sem"] = await apl._no_canal_certo(cupom, sku, "teste", midia_do_produto=False)
        out["com"] = await apl._no_canal_certo(cupom, sku, "teste", midia_do_produto=True)
        out["canais"] = (canais.canal(out["sem"]), canais.canal(out["com"]))
    E.cenario(com_reinjecao(corpo))
    r.check(out["sem"] < 0 and out["canais"] == (canais.CUPONS, canais.PRINCIPAL),
            "V14.trava_do_aplicador", str(out))

    # sincronização comum: a fonte põe foto no post que nasceu texto; o
    # Telegram não põe mídia em mensagem de texto → só o texto muda, e a
    # origem da mídia não é gravada
    texto = n_(FADA_PROMOS, TV_16105, [PAGINA, TV_URL], 149701, foto=False)
    com_foto = n_(FADA_PROMOS, TV_16105 + "\n\nCom foto", [PAGINA, TV_URL], 149701)

    async def corpo2(c):
        await passagem(texto, score=8)
        chave = E.principal_de(c, texto)
        out["antes"] = (db_get_post(chave) or {}).get("midia_chat")
        await passagem(com_foto, score=8, is_edit=True)
        out["depois"] = ((db_get_post(chave) or {}).get("midia_chat"),
                         (db_get_post(chave) or {}).get("texto", ""), _ar(c, PRINCIPAL))
    E.cenario(com_reinjecao(corpo2))
    midia_chat, txt, ar = out["depois"]
    r.check(out["antes"] == "" and midia_chat == "" and "Com foto" in txt
            and all(m is None for _t, m in ar.values()),
            "V14.sincronizacao_sem_a_imagem_nao_grava_a_origem", str(out)[:300])

    # defesa na publicação: página + conversão incompleta, sem a normalização
    async def corpo3(c):
        await passagem(lista, score=4)
        out["lista"] = E.principal_de(c, lista)
        cru = replace(n_(FADA_PROMOS, CADEIRA_16104, [PAGINA], 149801), links_sem_conversao=1)
        out["cru_ident"] = enriquecer(cru).ofertas
        await passagem(cru, score=6)
        out["cru"] = E.principal_de(c, cru)
    E.cenario(com_reinjecao(corpo3))
    r.check(out["cru_ident"] == [f"shopee|url|{PAGINA}"] and out["cru"] != out["lista"],
            "V14.publicacao_entrega_a_completude_a_familia", str(out)[:300])


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CASO 47696 · vínculo fraco, natureza e imagem · árvore real"))
