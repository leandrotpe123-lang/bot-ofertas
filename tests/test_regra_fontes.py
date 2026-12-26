"""
REGRA DE FONTES — quem entra, quem cria e quem é só imagem.

Regra do dono (Léo, 12/12/2026):
  (a) cupom SEM código (toda âncora `<plat>|cupb|…`) só entra pela Fada dos
      Cupons (config.CRIADORES_CUPOM_SEM_CODIGO). De qualquer outra fonte —
      Promotom, Fada Promoções, quem for — é DESCARTADO na entrada
      (pipeline.fontes): não cria, não se liga ao post da Fada, não troca
      texto nem imagem, não assume e não gasta a reserva de reativação.
      Mensagem MISTA (cupom com código e, junto, cupom sem código) de outra
      fonte também: "por mais que tenha um código, não deixa passar. Só o
      da Fada.";
      Campanha, cupom com código e produto seguem como antes: quem mandar
      primeiro cria;
  (b) o Samuel (config.FONTES_SO_IMAGEM) é SÓ IMAGEM: nunca cria post, nunca
      troca o texto de um post e nunca assume o post quando a chefe apaga.
      A imagem dele segue a política de mídia (midia_politica), intacta:
      troca a foto da Promotom/Fumotom (imagem ruim) e a de post sem foto;
      a de outro grupo (Fada Promoções…) fica. Não gasta a reserva de
      reativação de quem pode.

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
  entrada 02  C1 Promotom 117443 sem post vivo → descartada na entrada
  (todos  03  C2 Fada dos Cupons 19400/19396 → cria
  pela    04  C3 Fada Promoções só `cupb` → descartada
  entrada 05  C4/C5/C6 Promotom com código, Promotom campanha, Fumotom
  real)       produto → criam
          06  C7 Samuel, 6 produtos de 06/12 → nenhum post (FONTE_SO_IMAGEM)
          07  C8 Promotom `cupb` com o post da Fada vivo → não se liga, não
              decide, não toca o post (nem texto, nem imagem, nem sucessão)
          08  C9 Promotom `cupb` com "voltou" no post vivo → idem
  decisão 09  D1 Samuel com score maior e imagem melhor → IGNORAR, só imagem
          10  D2 Samuel PARCIAL/REDUZ ([24423]) → nem texto nem imagem
          11  D3/D4 Samuel líder editando, Samuel com "voltou" → IGNORAR
          12  D5 ciclo morto: edição → JANELA_ENCERRADA; nova → PUBLICAR
          13  D6 so_imagem False × True: sem estado e ciclo morto, iguais
              campo a campo; ciclo vivo, só imagem (e PRESERVA na
              composição REDUZ/PARCIAL ou com retenção)
          14  caminho real: o Samuel casa o post do Promotom → texto intacto
  sucessão 15  S1 post 46363 → a Fada dos Cupons assume, o Samuel é pulado
          16  S2/S4 posts 45674, 46703, 46747 → o post sai (SO_IMAGEM), sem
              lembrar o Samuel como apagado e sem [ORIGEM_APAGADA] dele
          17  S3 legado: Samuel líder presente, outra origem apaga → nada muda
  reserva 18  "voltou" da Promotom (descartado) não gasta a reserva: o
              "voltou" da Fada logo depois cria o post
          19  "voltou" do Samuel (cupom com código) não gasta a reserva: o
              "voltou" da Promotom logo depois cria o post
  imagem  20  Samuel × dono da foto: Promotom/Fumotom → TROCA; post sem
              foto → TROCA; Fada Promoções → PRESERVA
  edição  21  edição de cupom sem código da Promotom → descartada
  mista   22  cupom com código + item sem código na MESMA mensagem
              (Promotom, Fada Promoções, Fumotom, Samuel) → descartada
              inteira; as âncoras são o código e o item (ver 31)
          23  a mesma mista da Fada dos Cupons → cria
          24  cupons com código REAIS de dois links (Promotom 116810 e
              116814, Samuel 133191 com dois códigos) e layouts legítimos
              (código depois do link, o mesmo cupom com outro link) → criam
          25  edição de mista da Promotom → descartada
          26  contrato das âncoras: só `cupb` de várias lojas e `cup`+`cupb`
              → descartadas; produto, ou a Fada dos Cupons → seguem
  ofertas 27  Ofertas Convertidas (grupo de TESTE do Léo, 14/12/2026): cupom
  conver-     sem código entra e cria, com a MESMA âncora da Fada
  tidas   28  mista das Ofertas Convertidas entra e cria; âncora do código
              intacta
          29  não é atalho: a mesma oferta por outra fonte (antes ou depois)
              e o reenvio dela mesma não duplicam — cupom sem código, cupom
              com código e produto
          30  oferta de fato diferente publica normal
  mista   31  identidade do item sem código (revisão independente, 14/12):
  (item)      a mista leva, além do código, a âncora que o item teria
              SOZINHO, na plataforma do link dele; nunca a genérica
          32  Ofertas Convertidas manda a mista; depois a Fada manda o item
              sozinho → o item cai no post da mista (nenhum post novo)
          33  a Fada manda o item; depois Ofertas Convertidas manda a mista →
              o post EVOLUI para a mista: o código novo não se perde, o
              item não duplica
          34  oferta diferente segue publicando (outro cupom ML, outro código)
          35  item de link sem plataforma conhecida não ancora; o item sem
              nome nem benefício nunca leva "geral"
          36  2ª revisão: duas plataformas, campanha só com NOME (sem número),
              nas duas ordens dos links — o nome do item é lido na plataforma
              DELE e na linha DELE (nunca no cabeçalho): a âncora é a do item
              sozinho, e a Fada com o item cai no mesmo post, nos dois sentidos

    python tests/test_regra_fontes.py
"""
import logging
import os
import sys
import time
import types
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# A sucessão busca a mensagem na fonte com o Telethon REAL: este import
# vem ANTES do harness de cupom (que instalaria o Telethon falso).
import test_sucessao_esquecimento as S                          # noqa: E402
import test_cupom_sem_codigo as CS                              # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402

import config                                                   # noqa: E402
from database import db_get_post                                # noqa: E402
from database_conexao import _db                                # noqa: E402
from pipeline import origem, origem_apagada                     # noqa: E402
from pipeline.decisao import decidir                            # noqa: E402
from pipeline.enriquecimento import enriquecer                  # noqa: E402
from pipeline.midia_politica import (                           # noqa: E402
    PRESERVA_COMPOSICAO, PRESERVA_MESMA_CLASSE, TROCA_POST_SEM_MIDIA, TROCA_UPGRADE)
from pipeline.score_escala import V_CONTEUDO                    # noqa: E402

PROMOTOM = str(config.GRUPO_ID["promotom"])
FUMOTOM = str(config.GRUPO_ID["fumotom"])
SAMUEL = str(config.GRUPO_ID["SamuelF3lipePromo"])
FADA_PROMOS = str(config.GRUPO_ID["fadapromos"])
FADA_CUPONS = str(config.GRUPO_ID["fadadoscupons"])
OFERTAS_CONV = str(config.GRUPO_ID["ofertasconvertidas"])

# Como o boot (identidade.precarregar_usernames): id → @username de cada fonte.
# A política de mídia lê a imagem ruim (Promotom/Fumotom) por aqui.
from pipeline import identidade                                 # noqa: E402
identidade._CHAT_USERNAME.update({v: k.lower() for k, v in config.GRUPO_ID.items()})

# O Samuel como fonte monitorada da sucessão (o harness dela tem as outras).
S.ENTS["SamuelF3lipePromo"] = S._canal(1768101197, "SamuelF3lipePromo")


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
for _nome in ("ENVIO", "SISTEMA", "DEDUP"):
    logging.getLogger(_nome).addHandler(LOG)


def linhas(trecho):
    return [x for x in LOG.linhas if trecho in x]


def reservas():
    return linhas("[CRIACAO_RESERVADA]")


def barradas():
    return linhas("motivo=CUPOM_SEM_CODIGO_SO_DA_FADA")


async def pela_entrada(n, is_edit=False):
    """`n` entra pela ENTRADA real (orchestrator_pipeline._pipeline): só a
    ingestão e a normalização (rede) são trocadas e entregam esta mensagem."""
    import datetime as dt
    from pipeline import orchestrator_pipeline as op
    bruta = types.SimpleNamespace(chat=str(n.chat), msg_id=n.msg_id, links=["x"],
                                  texto=n.texto_limpo)
    ev = types.SimpleNamespace(
        chat_id=int(n.chat),
        message=types.SimpleNamespace(id=n.msg_id, edit_date=None,
                                      date=dt.datetime.now(dt.timezone.utc)))

    async def ingerir(_ev):
        return bruta

    async def normalizar(_b):
        return n
    antes = (op.ingerir, op.normalizar)
    op.ingerir, op.normalizar = ingerir, normalizar
    try:
        await op._pipeline(ev, is_edit=is_edit)
    finally:
        op.ingerir, op.normalizar = antes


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
    # Ofertas Convertidas: grupo de TESTE do Léo (decisão de 14/12/2026).
    # Super Ofertas: "como se fosse o de teste, o que vier passa" (26/12/2026).
    r.check(config.CRIADORES_CUPOM_SEM_CODIGO == frozenset(
                {FADA_CUPONS, OFERTAS_CONV, str(config.GRUPO_ID["superofertasbr"])}),
            "01.criadores_cupom_sem_codigo", str(config.CRIADORES_CUPOM_SEM_CODIGO))
    r.check(not ({PROMOTOM, FUMOTOM, SAMUEL, FADA_PROMOS} & config.CRIADORES_CUPOM_SEM_CODIGO),
            "01.exceção_só_dos_grupos_que_passam_direto", str(config.CRIADORES_CUPOM_SEM_CODIGO))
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
        await pela_entrada(n)
        s["vinculo"] = origem.consultar(PROMOTOM, 117443)
        s["motivos"] = list(CS.MOTIVOS)
    c = cenario(corpo)
    r.check(s["ofertas"] and all(o.startswith("mercadolivre|cupb|") for o in s["ofertas"]),
            "02.toda_ancora_e_cupb", str(s["ofertas"]))
    r.check(no_canal(c) == 0, "02.nenhum_post", str(c.ids))
    r.check(not s["vinculo"] and s["motivos"] == [], "02.sem_vinculo_nem_decisao",
            f"{s['vinculo']} {s['motivos']}")
    b = barradas()
    r.check(len(b) == 1 and "id=117443" in b[0] and f"chat={PROMOTOM}" in b[0],
            "02.descartada_na_entrada", str(b))


def test_03_c2_fada_dos_cupons_cria(r):
    s = {}

    async def corpo(c):
        for mid in (19400, 19396):
            n = ml_cupb(FADA_CUPONS, T_FADA_P30.replace("2Fada30", f"F{mid}"), msg_id=mid)
            s[mid] = enriquecer(n).ofertas
            CS._zerar_banco()                  # cada uma sem post vivo
            await pela_entrada(n)
            s[f"v{mid}"] = origem.consultar(FADA_CUPONS, mid)
    c = cenario(corpo)
    r.check(s[19400] == ["mercadolivre|cupb|p:30"], "03.ancora_real", str(s[19400]))
    r.check(no_canal(c) == 2 and s["v19400"] and s["v19396"], "03.cria", str(c.ids))
    r.check(barradas() == [] and reservas() == [], "03.sem_descarte",
            str(barradas() + reservas()))


def test_04_c3_fada_promocoes_cupb_nao_cria(r):
    async def corpo(c):
        await pela_entrada(ml_cupb(FADA_PROMOS, T_FADA_P30))
    c = cenario(corpo)
    b = barradas()
    r.check(no_canal(c) == 0, "04.nenhum_post", str(c.ids))
    r.check(len(b) == 1 and f"chat={FADA_PROMOS}" in b[0], "04.descartada", str(b))


def test_05_c4_c5_c6_quem_manda_primeiro_cria(r):
    s = {}

    async def corpo(c):
        com_codigo = CS.msg(PROMOTOM, "🎟 Cupom Shopee R$ 20 OFF: PROMO20\n"
                            "https://s.shopee.com.br/cod", cupons=["PROMO20"])
        s["cod"] = enriquecer(com_codigo).ofertas
        await pela_entrada(com_codigo)
        s["n_cod"] = no_canal(c)
        campanha = CS.msg(PROMOTOM, "🚨 SHOPEE FIGURINHAS\n\nColecione e ganhe cupons\n"
                          "https://s.shopee.com.br/fig",
                          urls_longas=[CS.m_url("figurinhas", "an_1")])
        s["camp"] = enriquecer(campanha).ofertas
        await pela_entrada(campanha)
        s["n_camp"] = no_canal(c)
        prod = produto(FUMOTOM, "22593482107")
        s["prod"] = enriquecer(prod).ofertas
        await pela_entrada(prod)
        s["n_prod"] = no_canal(c)
    c = cenario(corpo)
    r.check(any("|cup|" in o for o in s["cod"]), "05.c4.ancora_com_codigo", str(s["cod"]))
    r.check(s["n_cod"] == 1, "05.c4.promotom_com_codigo_cria", str(c.ids))
    r.check(not all("|cupb|" in o for o in s["camp"]), "05.c5.campanha_nao_e_cupb",
            str(s["camp"]))
    r.check(s["n_camp"] == 2, "05.c5.promotom_campanha_cria", str(c.ids))
    r.check(s["n_prod"] == 3, "05.c6.fumotom_produto_cria", str(s["prod"]))
    r.check(barradas() == [] and reservas() == [], "05.sem_descarte",
            str(barradas() + reservas()))


def test_06_c7_samuel_produtos_06_12_nao_criam(r):
    s = {}

    async def corpo(c):
        for i in range(6):
            n = produto(SAMUEL, f"4525{i}0001")
            await pela_entrada(n)
            s.setdefault("vinc", []).append(origem.consultar(SAMUEL, n.msg_id))
    c = cenario(corpo)
    rs = reservas()
    r.check(no_canal(c) == 0, "06.nenhum_post", str(c.ids))
    r.check(not any(s["vinc"]), "06.sem_vinculo", str(s["vinc"]))
    r.check(len(rs) == 6 and all("motivo=FONTE_SO_IMAGEM" in x for x in rs),
            "06.reservadas", str(rs))


def _post_da_fada_e_promotom(texto_promotom, fada_id):
    """O post vivo da Fada dos Cupons e, depois, a Promotom com o mesmo
    cupom sem código (âncora `mercadolivre|cupb|p:30`). `fada_id` único por
    teste: a idempotência da entrada (chat:msg_id) vive no processo."""
    s = {}

    async def corpo(c):
        fada = ml_cupb(FADA_CUPONS, T_FADA_P30, msg_id=fada_id)
        await pela_entrada(fada)
        s["post"] = origem.consultar(FADA_CUPONS, fada_id)
        s["antes"] = (db_get_post(s["post"]) or {}).get("texto")
        s["edits_antes"] = len(c.edits)
        CS.MOTIVOS.clear()
        p = ml_cupb(PROMOTOM, texto_promotom)
        s["ofertas"] = enriquecer(p).ofertas
        await pela_entrada(p)
        s["vinc"] = origem.consultar(PROMOTOM, p.msg_id)
        s["motivos"] = list(CS.MOTIVOS)
        e = db_get_post(s["post"]) or {}
        s.update(depois=e.get("texto"), lider=(e.get("lider"), e.get("lider_msg")),
                 edits=len(c.edits) - s["edits_antes"])
    return s, cenario(corpo)


def test_07_c8_promotom_cupb_nao_entra_no_post_da_fada(r):
    s, c = _post_da_fada_e_promotom(T_PROMOTOM_P30 + "\n\n🔥 Corre que acaba!", 19401)
    r.check(s["ofertas"] == ["mercadolivre|cupb|p:30"], "07.mesma_ancora", str(s["ofertas"]))
    r.check(no_canal(c) == 1 and s["edits"] == 0, "07.um_post_intocado",
            f"{c.ids} edits={s['edits']}")
    r.check(not s["vinc"], "07.nao_se_liga", str(s["vinc"]))
    r.check(s["motivos"] == [], "07.nem_chega_a_decidir", str(s["motivos"]))
    r.check(s["post"] and s["depois"] == s["antes"] and s["lider"] == (FADA_CUPONS, 19401),
            "07.texto_e_lider_da_fada", f"{s['lider']}")
    r.check(len(barradas()) == 1, "07.descartada", str(barradas()))


def test_08_c9_voltou_da_promotom_nao_entra(r):
    s, c = _post_da_fada_e_promotom("Voltou! " + T_PROMOTOM_P30, 19403)
    r.check(s["post"] and no_canal(c) == 1 and s["edits"] == 0,
            "08.nenhum_post_novo_nem_edicao",
            f"{c.ids} edits={s['edits']}")
    r.check(not s["vinc"] and s["motivos"] == [], "08.nao_se_liga_nem_decide",
            f"{s['vinc']} {s['motivos']}")
    r.check(len(barradas()) == 1, "08.descartada", str(barradas()))


# ══════════════════════════════════════════════════════════════════
# DECISÃO (pura)
# ══════════════════════════════════════════════════════════════════
T_POST = "🔥 Fone JBL Tune 520BT\n\n💵 R$ 199\nhttps://s.shopee.com.br/jbl"
T_SAMUEL = "🔥 Fone JBL Tune 520BT\n\n💵 R$ 189 no Pix\n🎟 Cupom: JBL10\nhttps://s.shopee.com.br/jbl2"


def _estado(midia_chat, lider=PROMOTOM, lider_msg=117286, score=13, vivo=True):
    agora = time.time()
    return {"msg_id_dest": 45808, "score": score,
            "janela_fim": agora + (900 if vivo else -900),
            "edit_count": 0, "lider": str(lider), "lider_msg": lider_msg,
            "ts": agora - 60, "midia_chat": midia_chat, "texto": T_POST,
            "score_versao": V_CONTEUDO}


def _decidir(chat, estado, score=16, is_edit=False, texto=T_SAMUEL, msg_id=132604,
             composicao=None, **fatos):
    n = replace(CS.msg(chat, texto), msg_id=msg_id, tem_midia=True,
                midia_key=f"k-{msg_id}")
    montada = types.SimpleNamespace(imagem=None, texto=texto, msg_id=msg_id)
    return decidir(n, montada, score, dict(estado), time.time(), is_edit,
                   midia_candidata=True, composicao=composicao, **fatos)


def test_09_d1_samuel_score_maior_so_imagem(r):
    """45808/45916/46295/46327: o Samuel, com score maior, EVOLUÍA o texto
    do post do Promotom (imagem ruim). Agora: texto intacto, a imagem sobe."""
    est = _estado(PROMOTOM)
    antes = _decidir(SAMUEL, est)
    r.check((antes.acao, antes.motivo) == ("EVOLUIR", "EVOLUI"), "09.antes_evoluia",
            f"{antes.acao} {antes.motivo}")
    for comp in (None, "IGUAL", "AMPLIA"):
        d = _decidir(SAMUEL, est, composicao=comp, so_imagem=True)
        r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM"),
                f"09.{comp}.ignorar", f"{d.acao} {d.motivo}")
        r.check(d.trocar_midia and d.motivo_midia == TROCA_UPGRADE,
                f"09.{comp}.troca_upgrade", f"{d.trocar_midia} {d.motivo_midia}")
        r.check(d.na_janela and d.score_atual == 13 and d.novo_score == 0,
                f"09.{comp}.score_do_post_intacto", f"{d.novo_score}")


def test_10_d2_samuel_parcial_reduz_preserva(r):
    """[24423]: a foto do Samuel 118773 subiu no post 110373 do Promotom.
    PARCIAL/REDUZ (e retenção): nem texto, nem imagem."""
    for est in (_estado(PROMOTOM), _estado("")):
        for comp in ("PARCIAL", "REDUZ"):
            d = _decidir(SAMUEL, est, composicao=comp, msg_id=118773, so_imagem=True)
            r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM")
                    and d.trocar_midia is False and d.motivo_midia == PRESERVA_COMPOSICAO
                    and not d.permite_substituir and not d.exigir_imagem,
                    f"10.{comp}.{est['midia_chat'] or 'sem_midia'}",
                    f"{d.acao} {d.motivo} {d.trocar_midia} {d.motivo_midia}")
        d = _decidir(SAMUEL, est, composicao="IGUAL", retencao=True, so_imagem=True)
        r.check(d.trocar_midia is False and d.motivo_midia == PRESERVA_COMPOSICAO,
                f"10.retencao.{est['midia_chat'] or 'sem_midia'}", d.motivo_midia)


def test_11_d3_d4_samuel_nao_sincroniza_nem_renasce(r):
    legado = _estado(SAMUEL, lider=SAMUEL, lider_msg=None)
    antes = _decidir(SAMUEL, legado, is_edit=True)
    r.check(antes.acao == "SINCRONIZAR", "11.antes_sincronizava", antes.acao)
    for est in (legado, _estado(SAMUEL, lider=SAMUEL, lider_msg=132604)):
        d = _decidir(SAMUEL, est, is_edit=True, so_imagem=True)
        r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM"),
                f"11.d3.lider_msg={est['lider_msg']}", f"{d.acao} {d.motivo}")
    voltou = "Voltou! " + T_SAMUEL
    antes = _decidir(SAMUEL, _estado(PROMOTOM), texto=voltou)
    r.check(antes.acao == "RENASCER", "11.antes_renascia", antes.acao)
    d = _decidir(SAMUEL, _estado(PROMOTOM), texto=voltou, so_imagem=True)
    r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM"), "11.d4.nao_renasce",
            f"{d.acao} {d.motivo}")
    d = _decidir(SAMUEL, _estado(PROMOTOM), composicao="IGUAL", so_imagem=True,
                 mesma_fonte=True)
    r.check(d.acao == "IGNORAR", "11.mesma_fonte_nao_renasce", d.acao)


def test_12_d5_ciclo_morto_igual(r):
    morto = _estado(PROMOTOM, vivo=False)
    d = _decidir(SAMUEL, morto, is_edit=True, so_imagem=True)
    r.check((d.acao, d.motivo, d.trocar_midia) == ("IGNORAR", "JANELA_ENCERRADA", False),
            "12.edicao", f"{d.acao} {d.motivo} {d.trocar_midia}")
    d = _decidir(SAMUEL, morto, so_imagem=True)
    r.check((d.acao, d.motivo, d.trocar_midia)
            == ("PUBLICAR", "JANELA_ENCERRADA_NOVO_CICLO", False),
            "12.nova", f"{d.acao} {d.motivo} {d.trocar_midia}")


def test_13_d6_so_imagem_so_age_no_ciclo_vivo(r):
    """O fato `so_imagem` comparado de verdade: False × True nas mesmas
    combinações (fonte × estado × composição × retenção × edição/nova ×
    texto). Sem estado e com ciclo morto a decisão é a MESMA, campo a campo
    — o fato só age no ciclo vivo. No ciclo vivo: IGNORAR/FONTE_SO_IMAGEM,
    nenhum score novo, nada de substituir nem exigir imagem; com REDUZ/
    PARCIAL ou retenção, a imagem também fica (PRESERVA/composicao)."""
    estados = {"sem_estado": None, "morto": _estado(PROMOTOM, vivo=False),
               "vivo_promotom": _estado(PROMOTOM), "vivo_sem_midia": _estado(""),
               "vivo_lider_samuel": _estado(SAMUEL, lider=SAMUEL)}
    n = {"igual_fora_do_ciclo": 0, "vivo": 0, "vivo_preserva": 0}
    erros = []
    for chat in (SAMUEL, PROMOTOM, FADA_CUPONS):
        for rot, est in estados.items():
            for comp in (None, "IGUAL", "AMPLIA", "PARCIAL", "REDUZ"):
                for retencao in (False, True):
                    for is_edit in (False, True):
                        for texto in (T_SAMUEL, "Voltou! " + T_SAMUEL, T_POST):
                            kw = dict(is_edit=is_edit, texto=texto, composicao=comp,
                                      retencao=retencao)
                            a = _decidir(chat, est or {}, so_imagem=False, **kw)
                            b = _decidir(chat, est or {}, so_imagem=True, **kw)
                            caso = f"{rot}/{comp}/ret={retencao}/edit={is_edit}"
                            if not rot.startswith("vivo"):
                                n["igual_fora_do_ciclo"] += 1
                                if vars(a) != vars(b):
                                    erros.append(f"{caso}: {vars(a)} != {vars(b)}")
                                continue
                            n["vivo"] += 1
                            if not ((b.acao, b.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM")
                                    and b.novo_score == 0 and not b.permite_substituir
                                    and not b.exigir_imagem):
                                erros.append(f"{caso}: {b.acao} {b.motivo} {b.novo_score}")
                            if comp in ("REDUZ", "PARCIAL") or retencao:
                                n["vivo_preserva"] += 1
                                if b.trocar_midia or b.motivo_midia != PRESERVA_COMPOSICAO:
                                    erros.append(f"{caso}: midia {b.trocar_midia} "
                                                 f"{b.motivo_midia}")
    r.check(not erros and n["igual_fora_do_ciclo"] and n["vivo"] and n["vivo_preserva"],
            "13.so_age_no_ciclo_vivo", f"{n} erros={len(erros)} {erros[:3]}")


def test_14_caminho_real_samuel_casa_post_do_promotom(r):
    s = {}

    async def corpo(c):
        p = produto(PROMOTOM, "45808", texto=T_POST, msg_id=117286)
        await CS.publicar(p, score=13)
        s["post"] = origem.consultar(PROMOTOM, 117286)
        CS.MOTIVOS.clear()
        sam = produto(SAMUEL, "45808", texto=T_SAMUEL, msg_id=132604)
        await CS.publicar(sam, score=16)
        s["motivos"] = list(CS.MOTIVOS)
        s["vinc"] = origem.consultar(SAMUEL, 132604)
        s["estado"] = db_get_post(s["post"])
    c = cenario(corpo)
    r.check(s["motivos"] == ["FONTE_SO_IMAGEM"], "14.decisao", str(s["motivos"]))
    r.check(no_canal(c) == 1 and c.edits == [], "14.texto_intacto", str(c.edits)[:200])
    r.check(s["vinc"] == s["post"], "14.vinculado", f"{s['post']} {s['vinc']}")
    e = s["estado"]
    r.check(e["lider"] == PROMOTOM and e["lider_msg"] == 117286 and e["score"] == 13,
            "14.lider_e_score_do_promotom", f"{e['lider']} {e['lider_msg']} {e['score']}")


# ══════════════════════════════════════════════════════════════════
# SUCESSÃO
# ══════════════════════════════════════════════════════════════════
def _suc(corpo):
    LOG.linhas.clear()

    async def com_banco_limpo(d, f, e):
        CS._zerar_banco()
        await corpo(d, f, e)
    return S.cenario(com_banco_limpo)


def test_15_s1_post_46363_fada_assume(r):
    s = {}
    T = "🔥 Kit Cupons Mercado Livre — Air Fryer R$ 199\n\nhttps://link.amazon/X46363"

    async def corpo(d, f, e):
        chefe = S.msg(PROMOTOM, T, "46363.1", msg_id=117286)
        fada = S.msg(FADA_CUPONS, T + "\n(Fada)", "46363.1", msg_id=19368)
        sam = S.msg(SAMUEL, T + "\n(Samuel)", "46363.1", msg_id=132604)
        for n in (chefe, fada, sam):
            await S.na_fonte(f, e, n)
        p = d.criados[0]
        s.update(p=p, criados=list(d.criados), edits_antes=list(d.edits),
                 origens=sorted(origem.consultar(n.chat, n.msg_id) for n in (chefe, fada, sam)))
        s["r"] = await S.apaga_na_fonte(f, chefe)
    d, f, e = _suc(corpo)
    p = s["p"]
    r.check(s["criados"] == [p] and s["edits_antes"] == [] and s["origens"] == [p] * 3,
            "15.um_post_tres_origens", str(s))
    r.check(f.buscas == [(FADA_CUPONS, [19368])], "15.samuel_pulado", str(f.buscas))
    r.check(S.lider(p) == (FADA_CUPONS, 19368), "15.fada_assume", str(S.lider(p)))
    r.check(s["r"] == [] and d.deletes == [] and len(d.criados) == 1, "15.post_fica")
    r.check(len(d.edits) == 1 and "(Fada)" in d.edits[0][1]
            and "(Samuel)" not in d.edits[0][1], "15.espelha_a_fada", str(d.edits)[:200])


def test_16_s2_s4_so_sobrou_o_samuel_o_post_sai(r):
    for post, chefe_chat, chefe_id, sam_id in (
            (45674, FADA_CUPONS, 19304, 132181),
            (46703, PROMOTOM, 117436, 132846),
            (46747, FADA_CUPONS, 19412, 132868)):
        s = {}
        T = f"🔥 Oferta do post {post} R$ 49\n\nhttps://link.amazon/X{post}"

        async def corpo(d, f, e):
            chefe = S.msg(chefe_chat, T, f"{post}.1", msg_id=chefe_id)
            sam = S.msg(SAMUEL, T + "\n(Samuel)", f"{post}.1", msg_id=sam_id)
            await S.na_fonte(f, e, chefe)
            await S.na_fonte(f, e, sam)
            s["p"] = d.criados[0]
            s["vinc"] = origem.consultar(SAMUEL, sam_id)
            s["r"] = await S.apaga_na_fonte(f, chefe)
        d, f, e = _suc(corpo)
        p = s["p"]
        r.check(s["vinc"] == p, f"16.{post}.samuel_ligado", str(s["vinc"]))
        r.check(f.buscas == [], f"16.{post}.samuel_nao_buscado", str(f.buscas))
        r.check(d.deletes == [p] and len(d.criados) == 1 and d.edits == [],
                f"16.{post}.post_sai_sem_assumir", f"{d.deletes} {d.edits}")
        r.check((db_get_post(p) or {}).get("delete_status") == "ok",
                f"16.{post}.encerrado", str(db_get_post(p)))
        r.check(len(linhas(f"[SO_IMAGEM_REMOVIDO] post:{p}")) == 1,
                f"16.{post}.remocao_rotulada", str(linhas("REMOVIDO")))
        r.check(any("só sobrou fonte só imagem" in x and f"post:{p}" in x
                    for x in linhas("[SUCESSAO]")), f"16.{post}.log_sucessao",
                str(linhas("[SUCESSAO]")))
        r.check(not origem_apagada.apagada(SAMUEL, sam_id), f"16.{post}.samuel_nao_lembrado")
        r.check(origem_apagada.apagada(chefe_chat, chefe_id), f"16.{post}.chefe_lembrada")
        r.check(not any(("amuel" in x or SAMUEL in x) for x in linhas("[ORIGEM_APAGADA]")),
                f"16.{post}.s4.sem_origem_apagada_do_samuel", str(linhas("[ORIGEM_APAGADA]")))
        r.check(len(linhas("[SO_IMAGEM] @")) == 1 and "removendo do canal"
                in linhas("[SO_IMAGEM] @")[0], f"16.{post}.log_so_imagem",
                str(linhas("[SO_IMAGEM]")))


def test_17_s3_legado_samuel_lider_presente(r):
    s = {}
    T = "🔥 Oferta legado R$ 59\n\nhttps://link.amazon/XLEGADO"

    async def corpo(d, f, e):
        prom = S.msg(PROMOTOM, T, "leg.1", msg_id=117300)
        sam = S.msg(SAMUEL, T + "\n(Samuel)", "leg.1", msg_id=132700)
        await S.na_fonte(f, e, prom)
        await S.na_fonte(f, e, sam)
        p = d.criados[0]
        # post de ANTES da regra: o Samuel era o líder (estado gravado como
        # o banco o guarda; db_transferir_lideranca só transfere da líder
        # que saiu, então não serve para montar o legado)
        with _db() as db:
            s["transf"] = db.execute(
                "UPDATE post_estado SET lider=?, lider_msg=? WHERE msg_id_dest=?",
                (SAMUEL, 132700, p)).rowcount == 1
        s.update(p=p, edits=list(d.edits))
        s["r"] = await S.apaga_na_fonte(f, prom)
    d, f, e = _suc(corpo)
    p = s["p"]
    r.check(s["transf"], "17.legado_montado")
    r.check(S.lider(p) == (SAMUEL, 132700), "17.samuel_segue_lider", str(S.lider(p)))
    r.check(f.buscas == [] and d.deletes == [] and d.edits == s["edits"]
            and s["r"] == [], "17.nada_muda", f"{f.buscas} {d.deletes} {d.edits}")


# ══════════════════════════════════════════════════════════════════
# RESERVA DE REATIVAÇÃO — quem não pode criar não gasta a de quem pode
# ══════════════════════════════════════════════════════════════════
def test_18_voltou_da_promotom_nao_gasta_a_reserva_da_fada(r):
    """A deduplicação reserva o "voltou" por identidade (10 min p/ cupom).
    Barrado só na publicação, o "voltou" da Promotom gastaria a reserva e o
    da Fada, logo depois, cairia como REATIVACAO_FLOOD: nenhum post."""
    s = {}

    async def corpo(c):
        await pela_entrada(ml_cupb(PROMOTOM, "Voltou! " + T_PROMOTOM_P30))
        s["n_promotom"] = no_canal(c)
        fada = ml_cupb(FADA_CUPONS, "Voltou! " + T_FADA_P30, msg_id=19402)
        await pela_entrada(fada)
        s["post"] = origem.consultar(FADA_CUPONS, 19402)
    c = cenario(corpo)
    r.check(s["n_promotom"] == 0 and len(barradas()) == 1, "18.promotom_descartada",
            str(barradas()))
    r.check(not linhas("REATIVACAO_FLOOD"), "18.sem_flood", str(linhas("REATIVACAO")))
    r.check(no_canal(c) == 1 and s["post"], "18.a_fada_cria", str(c.ids))


def test_19_voltou_do_samuel_nao_gasta_a_reserva(r):
    """O Samuel nunca cria nem renasce post: o "voltou" dele (cupom COM
    código, que entra para a imagem) não reserva a reativação."""
    s = {}
    T = "Voltou! 🎟 Cupom Mercado Livre 30% OFF acima de R$119: 7NMELI\nhttps://meli.la/{}"

    async def corpo(c):
        sam = CS.msg(SAMUEL, T.format("sam"), cupons=["7NMELI"], plat="mercadolivre",
                     msg_id=132868)
        s["ofertas"] = enriquecer(sam).ofertas
        await pela_entrada(sam)
        s["n_samuel"] = no_canal(c)
        prom = CS.msg(PROMOTOM, T.format("prom"), cupons=["7NMELI"], plat="mercadolivre")
        await pela_entrada(prom)
        s["post"] = origem.consultar(PROMOTOM, prom.msg_id)
    c = cenario(corpo)
    r.check(any("|cup|" in o for o in s["ofertas"]), "19.cupom_com_codigo", str(s["ofertas"]))
    r.check(s["n_samuel"] == 0 and len(reservas()) == 1, "19.samuel_nao_cria",
            str(reservas()))
    r.check(not linhas("REATIVACAO_FLOOD"), "19.sem_flood", str(linhas("REATIVACAO")))
    r.check(no_canal(c) == 1 and s["post"], "19.a_promotom_cria", str(c.ids))


# ══════════════════════════════════════════════════════════════════
# IMAGEM DO SAMUEL — troca a foto ruim (Promotom/Fumotom), a de outro fica
# ══════════════════════════════════════════════════════════════════
def test_20_samuel_imagem_por_dono_da_foto(r):
    casos = ((PROMOTOM, True, TROCA_UPGRADE), (FUMOTOM, True, TROCA_UPGRADE),
             ("", True, TROCA_POST_SEM_MIDIA),
             (FADA_PROMOS, False, PRESERVA_MESMA_CLASSE),
             (FADA_CUPONS, False, PRESERVA_MESMA_CLASSE))
    for dono, troca, motivo in casos:
        d = _decidir(SAMUEL, _estado(dono), composicao="IGUAL", so_imagem=True)
        r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM")
                and bool(d.trocar_midia) == troca and d.motivo_midia == motivo,
                f"20.{dono or 'sem_foto'}", f"{d.acao} {d.trocar_midia} {d.motivo_midia}")


# ══════════════════════════════════════════════════════════════════
# EDIÇÃO
# ══════════════════════════════════════════════════════════════════
def test_21_edicao_de_cupom_sem_codigo_da_promotom(r):
    s = {}

    async def corpo(c):
        p = ml_cupb(PROMOTOM, T_PROMOTOM_P30)
        await pela_entrada(p, is_edit=True)
        s["vinc"] = origem.consultar(PROMOTOM, p.msg_id)
    c = cenario(corpo)
    r.check(no_canal(c) == 0 and not s["vinc"] and len(barradas()) == 1,
            "21.edicao_descartada", f"{c.ids} {barradas()}")


# ══════════════════════════════════════════════════════════════════
# MISTA — cupom com código + cupom sem código na mesma mensagem
# ══════════════════════════════════════════════════════════════════
# O exemplo do Léo: a mista é vista pelos itens do texto. Desde a revisão
# de 14/12 o item sem código também vira âncora — a que ele teria sozinho
# (`mercadolivre|cupb|p:30`, ver 31); antes, só `shopee|cup|SHOPEE20`.
T_MISTA = ("Próximos Cupons, resgate agora e use meia-noite\n\n"
           "•30% OFF Mercado Livre\nhttps://meli.la/1M4yad2\n\n"
           "•R$ 20 OFF em R$ 60 Shopee: `SHOPEE20`\nhttps://s.shopee.com.br/sh20")
T_MISTA_ML = ("Cupons Mercado Livre\n\n20% OFF em Livros: `MELIRC`\n"
              "https://meli.la/livros\n\n30% OFF Moda, resgate aqui:\n"
              "https://meli.la/moda")
MISTAS = ((T_MISTA, "SHOPEE20", "shopee"), (T_MISTA_ML, "MELIRC", "mercadolivre"))


def mistas():
    return linhas("motivo=CUPOM_SEM_CODIGO_SO_DA_FADA_MISTA")


def test_22_mista_de_outra_fonte_e_descartada_inteira(r):
    s = {"of": [], "vinc": []}

    async def corpo(c):
        for chat in (PROMOTOM, FADA_PROMOS, FUMOTOM, SAMUEL):
            for texto, cod, plat in MISTAS:
                n = CS.msg(chat, texto, cupons=[cod], plat=plat)
                s["of"].append(enriquecer(n).ofertas)
                await pela_entrada(n)
                s["vinc"].append(origem.consultar(chat, n.msg_id))
    c = cenario(corpo)
    esperadas = [["shopee|cup|SHOPEE20", "mercadolivre|cupb|p:30"],
                 ["mercadolivre|cup|MELIRC", "mercadolivre|cupb|p:30"]] * 4
    r.check(s["of"] == esperadas, "22.ancoras_codigo_e_item", str(s["of"]))
    r.check(no_canal(c) == 0 and not any(s["vinc"]), "22.nenhum_post_nem_vinculo",
            f"{c.ids} {s['vinc']}")
    r.check(len(mistas()) == 8 and len(barradas()) == 8, "22.descartadas_como_mista",
            str(barradas()))
    r.check(not reservas() and not linhas("REATIVACAO"), "22.nada_alem_do_descarte",
            str(reservas()))


def test_23_mista_da_fada_dos_cupons_cria(r):
    s = {}

    async def corpo(c):
        for texto, cod, plat in MISTAS:
            CS._zerar_banco()
            n = CS.msg(FADA_CUPONS, texto, cupons=[cod], plat=plat)
            await pela_entrada(n)
            s[cod] = origem.consultar(FADA_CUPONS, n.msg_id)
    c = cenario(corpo)
    r.check(no_canal(c) == 2 and all(s.values()), "23.cria", f"{c.ids} {s}")
    r.check(barradas() == [], "23.sem_descarte", str(barradas()))


# Cupons COM código de dois ou mais links: textos REAIS do t.me/s (com a
# crase do código, como o pipeline os vê) e dois layouts legítimos.
T_116810 = ("Cupom Shopee\n\nR$ 150 OFF em R$ 999: `3SQU3NT41212`\n\n-Resgate aqui:\n"
            "https://s.shopee.com.br/70GSVaUJxC\n\n-Link carrinho:\n"
            "https://s.shopee.com.br/7fW9IpEnZG\n\n-Anúncio")
T_116814 = ("Cupom Mercado Livre 20% OFF, Limite de R$ 300 OFF: `LOGITECHG20`\n\n"
            "https://meli.la/1WHvKV2\n\n-Mouse Logitech G PRO 2 LIGHTSPEED Wireless "
            "44K DPI = R$ 387\nhttps://meli.la/14szBCB\n\n-Mouse Logitech G PRO X "
            "Superlight 2 DEX SE Wireless = R$ 559 (Sem Juros)\nhttps://meli.la/27hDxhW"
            "\n\n-Anúncio")
T_133191 = ("🔥 **Cupons Mercado Livre**\n\n🎟 **R$ 250 OFF** acima de **R$ 1599**: "
            "`57MELI`\n👉 Lista: https://meli.la/1nRRtv3\n\n🎟 **R$ 190 OFF** acima de "
            "**R$ 899**: `QEMELI1`\n👉 Lista: https://meli.la/17bKPgH\n\nanúncio")
T_CODIGO_DEPOIS = ("Cupom 10% OFF Amazon\n\nResgate: https://amzn.to/res10\n"
                   "Código: `AMZ10`\nCarrinho: https://amzn.to/car10")
T_MESMO_CUPOM = ("Cupom Shopee R$ 20 OFF em R$ 60: `SH0P20`\nhttps://s.shopee.com.br/a20"
                 "\n\nResgate o cupom de R$ 20 OFF em R$ 60 aqui:\n"
                 "https://s.shopee.com.br/b20")
LEGITIMOS = ((116810, T_116810, ["3SQU3NT41212"], "shopee"),
             (116814, T_116814, ["LOGITECHG20"], "mercadolivre"),
             # em produção o Samuel 133191 registrou só QEMELI1: o 57MELI
             # é reconhecido pela posição de código do item
             (133191, T_133191, ["QEMELI1"], "mercadolivre"),
             (90001, T_CODIGO_DEPOIS, ["AMZ10"], "amazon"),
             (90002, T_MESMO_CUPOM, ["SH0P20"], "shopee"))


def test_24_cupom_com_codigo_de_varios_links_nao_e_mista(r):
    s = {}

    async def corpo(c):
        for mid, texto, cods, plat in LEGITIMOS:
            CS._zerar_banco()
            n = CS.msg(PROMOTOM, texto, cupons=cods, plat=plat, msg_id=mid)
            await pela_entrada(n)
            s[mid] = origem.consultar(PROMOTOM, mid)
    c = cenario(corpo)
    r.check(barradas() == [], "24.nenhum_descarte", str(barradas()))
    r.check(no_canal(c) == len(LEGITIMOS) and all(s.values()), "24.todos_criam",
            f"{c.ids} {s}")


def test_25_edicao_de_mista_da_promotom(r):
    s = {}

    async def corpo(c):
        n = CS.msg(PROMOTOM, T_MISTA, cupons=["SHOPEE20"])
        await pela_entrada(n, is_edit=True)
        s["vinc"] = origem.consultar(PROMOTOM, n.msg_id)
    c = cenario(corpo)
    r.check(no_canal(c) == 0 and not s["vinc"] and len(mistas()) == 1,
            "25.edicao_descartada", f"{c.ids} {barradas()}")


def test_26_contrato_das_ancoras(r):
    from pipeline.fontes import cupom_sem_codigo_barrado as barrado
    casos = (
        (PROMOTOM, ["mercadolivre|cupb|p:30"], "CUPOM_SEM_CODIGO_SO_DA_FADA"),
        (PROMOTOM, ["mercadolivre|cupb|p:30", "shopee|cupb|frete"],
         "CUPOM_SEM_CODIGO_SO_DA_FADA"),
        (FADA_PROMOS, ["shopee|cup|SH20", "mercadolivre|cupb|p:30"],
         "CUPOM_SEM_CODIGO_SO_DA_FADA_MISTA"),
        (PROMOTOM, ["shopee|cup|SH20"], ""),
        (PROMOTOM, ["shopee|338371559", "shopee|cupb|frete"], ""),
        (FADA_CUPONS, ["mercadolivre|cupb|p:30", "shopee|cupb|frete"], ""),
        (FADA_CUPONS, ["shopee|cup|SH20", "mercadolivre|cupb|p:30"], ""),
        (OFERTAS_CONV, ["mercadolivre|cupb|p:30", "shopee|cupb|frete"], ""),
        (OFERTAS_CONV, ["shopee|cup|SH20", "mercadolivre|cupb|p:30"], ""),
        (PROMOTOM, [], ""),
    )
    for chat, ofertas, esperado in casos:
        got = barrado(chat, ofertas)
        r.check(got == esperado, f"26.{chat}.{'+'.join(ofertas) or 'vazio'}", got)


# ══════════════════════════════════════════════════════════════════
# OFERTAS CONVERTIDAS — o grupo de TESTE do Léo (decisão de 14/12/2026)
# ══════════════════════════════════════════════════════════════════
# Tudo o que o Léo publica lá passa pelo portão de fontes, cupom sem código
# e mista inclusive. Só o portão: link, identidade, deduplicação contra as
# outras fontes e filtros seguem iguais — não é atalho do pipeline.
T_OC_PROD = "🔥 Fone Bluetooth {}\n\n💵 R$ 89\nhttps://s.shopee.com.br/{}"
T_COD = "🎟 Cupom Shopee R$ 20 OFF: PROMO20\nhttps://s.shopee.com.br/{}"


def test_27_ofertas_convertidas_cupom_sem_codigo_cria(r):
    s = {}

    async def corpo(c):
        oc = ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc1456"), msg_id=1456)
        s["oc"] = enriquecer(oc).ofertas
        s["fada"] = enriquecer(ml_cupb(FADA_CUPONS, T_FADA_P30)).ofertas
        await pela_entrada(oc)
        s["post"] = origem.consultar(OFERTAS_CONV, 1456)
        ed = ml_cupb(OFERTAS_CONV, "Voltou! " + T_FADA_P30, msg_id=1457)
        await pela_entrada(ed, is_edit=True)          # edição: o mesmo portão
    c = cenario(corpo)
    r.check(s["oc"] == ["mercadolivre|cupb|p:30"] and s["oc"] == s["fada"],
            "27.mesma_ancora_da_fada", f"{s['oc']} {s['fada']}")
    r.check(no_canal(c) == 1 and s["post"] == c.ids[0], "27.cria", f"{c.ids} {s['post']}")
    r.check(barradas() == [], "27.nem_nova_nem_edicao_descartadas", str(barradas()))


def test_28_ofertas_convertidas_mista_cria(r):
    s = {}

    async def corpo(c):
        for texto, cod, plat in MISTAS:
            CS._zerar_banco()
            n = CS.msg(OFERTAS_CONV, texto, cupons=[cod], plat=plat)
            s[f"of_{cod}"] = enriquecer(n).ofertas
            await pela_entrada(n)
            s[cod] = origem.consultar(OFERTAS_CONV, n.msg_id)
    c = cenario(corpo)
    r.check(s["of_SHOPEE20"] == ["shopee|cup|SHOPEE20", "mercadolivre|cupb|p:30"]
            and s["of_MELIRC"] == ["mercadolivre|cup|MELIRC", "mercadolivre|cupb|p:30"],
            "28.ancora_do_codigo_intacta_e_a_do_item", f"{s['of_SHOPEE20']} {s['of_MELIRC']}")
    r.check(no_canal(c) == 2 and s["SHOPEE20"] and s["MELIRC"], "28.cria", f"{c.ids} {s}")
    r.check(barradas() == [], "28.sem_descarte", str(barradas()))


def _dupla(primeira, segunda):
    """`primeira` e, com o post dela vivo, `segunda`: (ids no canal, post
    de cada uma) — num cenário próprio, banco zerado."""
    s = {}

    async def corpo(c):
        await pela_entrada(primeira)
        s["p1"] = origem.consultar(primeira.chat, primeira.msg_id)
        await pela_entrada(segunda)
        s["p2"] = origem.consultar(segunda.chat, segunda.msg_id)
    c = cenario(corpo)
    return list(c.ids), s["p1"], s["p2"]


def test_29_ofertas_convertidas_nao_e_atalho_mesma_oferta_nao_duplica(r):
    casos = (
        ("cupb_oc_antes_da_fada",
         ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc30")),
         ml_cupb(FADA_CUPONS, T_FADA_P30)),
        ("cupb_fada_antes_da_oc",
         ml_cupb(FADA_CUPONS, T_FADA_P30),
         ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc30b"))),
        ("cupb_oc_reenviado_pela_oc",
         ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc30c")),
         ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc30d"))),
        ("codigo_oc_antes_da_promotom",
         CS.msg(OFERTAS_CONV, T_COD.format("oc20"), cupons=["PROMO20"]),
         CS.msg(PROMOTOM, T_COD.format("pr20"), cupons=["PROMO20"])),
        ("codigo_promotom_antes_da_oc",
         CS.msg(PROMOTOM, T_COD.format("pr21"), cupons=["PROMO20"]),
         CS.msg(OFERTAS_CONV, T_COD.format("oc21"), cupons=["PROMO20"])),
        ("produto_oc_antes_do_fumotom",
         produto(OFERTAS_CONV, "22593400001", T_OC_PROD.format("OC", "22593400001")),
         produto(FUMOTOM, "22593400001")),
        ("produto_fumotom_antes_da_oc",
         produto(FUMOTOM, "22593400002"),
         produto(OFERTAS_CONV, "22593400002", T_OC_PROD.format("OC", "22593400002"))),
    )
    for rot, primeira, segunda in casos:
        r.check(enriquecer(primeira).ofertas == enriquecer(segunda).ofertas,
                f"29.{rot}.mesma_identidade",
                f"{enriquecer(primeira).ofertas} {enriquecer(segunda).ofertas}")
        ids, p1, p2 = _dupla(primeira, segunda)
        # a segunda cai na família do post pelo caminho normal (DUP_SILENCIOSO
        # / SCORE_NAO_EVOLUI) e fica ligada a ele: nenhum post novo
        r.check(len(ids) == 1 and p1 == ids[0] and p2 == ids[0],
                f"29.{rot}.um_post_so", f"ids={ids} p1={p1} p2={p2}")
        r.check(barradas() == [], f"29.{rot}.sem_descarte", str(barradas()))


def test_30_ofertas_convertidas_oferta_diferente_publica(r):
    casos = (
        ("cupb_outro_beneficio",
         ml_cupb(OFERTAS_CONV, T_FADA_P30.replace("2Fada30", "oc31")),
         ml_cupb(FADA_CUPONS, "🔥 Cupom 20% OFF Mercado Livre\n\n✅ Resgate aqui:\n"
                              "https://meli.la/2Fada20")),
        ("codigo_outro",
         CS.msg(OFERTAS_CONV, T_COD.format("oc22"), cupons=["PROMO20"]),
         CS.msg(PROMOTOM, "🎟 Cupom Shopee R$ 40 OFF: PROMO40\n"
                          "https://s.shopee.com.br/pr40", cupons=["PROMO40"])),
        ("produto_outro",
         produto(OFERTAS_CONV, "22593400003", T_OC_PROD.format("OC", "22593400003")),
         produto(FUMOTOM, "22593400004")),
    )
    for rot, primeira, segunda in casos:
        r.check(enriquecer(primeira).ofertas != enriquecer(segunda).ofertas,
                f"30.{rot}.identidades_diferentes",
                f"{enriquecer(primeira).ofertas} {enriquecer(segunda).ofertas}")
        ids, p1, p2 = _dupla(primeira, segunda)
        r.check(len(ids) == 2 and p1 == ids[0] and p2 == ids[1],
                f"30.{rot}.dois_posts", f"ids={ids} p1={p1} p2={p2}")


# ══════════════════════════════════════════════════════════════════
# MISTA — o item sem código também tem identidade (revisão de 14/12)
# ══════════════════════════════════════════════════════════════════
T_ITEM_ML30 = "🔥 Cupom 30% OFF Mercado Livre\n\n✅ Resgate aqui:\nhttps://meli.la/1M4yad2"


def _mista_oc():
    return CS.msg(OFERTAS_CONV, T_MISTA, cupons=["SHOPEE20"], plat="shopee")


def test_31_mista_ancora_o_item_como_sozinho(r):
    mista = enriquecer(_mista_oc()).ofertas
    item = enriquecer(ml_cupb(FADA_CUPONS, T_ITEM_ML30)).ofertas
    r.check(mista == ["shopee|cup|SHOPEE20", "mercadolivre|cupb|p:30"],
            "31.codigo_e_item", str(mista))
    r.check(item == ["mercadolivre|cupb|p:30"] and item[0] in mista,
            "31.item_igual_ao_sozinho", f"{item} {mista}")
    ml = enriquecer(CS.msg(OFERTAS_CONV, T_MISTA_ML, cupons=["MELIRC"],
                           plat="mercadolivre")).ofertas
    r.check(ml and ml[0] == "mercadolivre|cup|MELIRC" and len(ml) == 2
            and ml[1].startswith("mercadolivre|cupb|") and "geral" not in ml[1],
            "31.mista_ml_um_item", str(ml))


def _duas(primeira, segunda):
    s = {}

    async def corpo(c):
        for rot, n in (("1", primeira), ("2", segunda)):
            CS.MOTIVOS.clear()
            await pela_entrada(n)
            s[rot] = (origem.consultar(n.chat, n.msg_id), list(CS.MOTIVOS))
        post = s["1"][0]
        e = db_get_post(post) or {}
        s["texto"] = e.get("texto", "")
    c = cenario(corpo)
    return list(c.ids), s


def test_32_mista_antes_do_item_sozinho(r):
    ids, s = _duas(_mista_oc(), ml_cupb(FADA_CUPONS, T_ITEM_ML30))
    r.check(len(ids) == 1 and s["1"][0] == s["2"][0] == ids[0], "32.um_post_so",
            f"{ids} {s}")
    r.check("SHOPEE20" in s["texto"] and "30% OFF Mercado Livre" in s["texto"],
            "32.as_duas_ofertas_no_ar", s["texto"][:120])
    r.check(barradas() == [], "32.sem_descarte", str(barradas()))


def test_33_item_sozinho_antes_da_mista(r):
    ids, s = _duas(ml_cupb(FADA_CUPONS, T_ITEM_ML30), _mista_oc())
    r.check(len(ids) == 1 and s["1"][0] == s["2"][0] == ids[0], "33.um_post_so",
            f"{ids} {s}")
    r.check(s["2"][1] == ["EVOLUI"] and "SHOPEE20" in s["texto"]
            and "30% OFF Mercado Livre" in s["texto"],
            "33.evolui_e_o_codigo_nao_se_perde", f"{s['2'][1]} {s['texto'][:120]}")


def test_34_oferta_diferente_segue_publicando(r):
    outro_ml = ml_cupb(FADA_CUPONS, "🔥 Cupom 20% OFF Mercado Livre\n\n✅ Resgate aqui:\n"
                                    "https://meli.la/2Fada20")
    ids, _s = _duas(_mista_oc(), outro_ml)
    r.check(len(ids) == 2, "34.outro_cupom_ml", str(ids))
    outro_cod = CS.msg(FADA_CUPONS, "🎟 Cupom Shopee R$ 40 OFF: PROMO40\n"
                                    "https://s.shopee.com.br/pr40", cupons=["PROMO40"])
    ids, _s = _duas(_mista_oc(), outro_cod)
    r.check(len(ids) == 2, "34.outro_codigo", str(ids))


def test_35_sem_plataforma_ou_sem_identidade_nao_ancora(r):
    from pipeline.resolucao_identidade import _chaves_sem_codigo
    t = T_MISTA.replace("https://meli.la/1M4yad2", "https://cutt.ly/xyz123")
    of = enriquecer(CS.msg(OFERTAS_CONV, t, cupons=["SHOPEE20"], plat="shopee")).ofertas
    r.check(of == ["shopee|cup|SHOPEE20"], "35.link_sem_plataforma_nao_ancora", str(of))
    r.check(_chaves_sem_codigo("shopee", "geral", (), com_geral=False) == [],
            "35.item_nunca_leva_geral")
    r.check(_chaves_sem_codigo("shopee", "geral", (), com_geral=True)
            == ["shopee|cupb|geral"], "35.mensagem_inteira_como_sempre")


T_COD_SH20 = "• Cupom Shopee R$ 20 OFF em R$ 60: `SHOPEE20`\nhttps://s.shopee.com.br/sh20"


def test_36_duas_plataformas_nome_sem_numero_nas_duas_ordens(r):
    for nome, chave in (("Moda Feminina", "moda-feminina"), ("Moda", "moda"),
                        ("Eletrônicos e Games", "eletronicos-games")):
        item = f"• Cupom {nome} Mercado Livre\nhttps://meli.la/moda1"
        sozinho = ml_cupb(FADA_CUPONS, f"🔥 Cupom {nome} Mercado Livre\n\n"
                                       f"✅ Resgate aqui:\nhttps://meli.la/moda1")
        r.check(enriquecer(sozinho).ofertas == [f"mercadolivre|cupb|{chave}"],
                f"36.{chave}.sozinho", str(enriquecer(sozinho).ofertas))
        # na produção, empate de links → a plataforma do 1º (normalizacao)
        for ordem, texto, plat in (
                ("ml_primeiro", f"Cupons do dia\n\n{item}\n\n{T_COD_SH20}", "mercadolivre"),
                ("shopee_primeiro", f"Cupons do dia\n\n{T_COD_SH20}\n\n{item}", "shopee")):
            mista = CS.msg(OFERTAS_CONV, texto, cupons=["SHOPEE20"], plat=plat)
            of = enriquecer(mista).ofertas
            r.check(f"mercadolivre|cupb|{chave}" in of and not any("geral" in o for o in of),
                    f"36.{chave}.{ordem}.ancora_do_item", str(of))
            for sentido in ("mista_primeiro", "item_primeiro"):
                m = CS.msg(OFERTAS_CONV, texto, cupons=["SHOPEE20"], plat=plat)
                i = ml_cupb(FADA_CUPONS, f"🔥 Cupom {nome} Mercado Livre\n\n"
                                         f"✅ Resgate aqui:\nhttps://meli.la/moda1")
                ids, st = _duas(*((m, i) if sentido == "mista_primeiro" else (i, m)))
                r.check(len(ids) == 1 and "SHOPEE20" in st["texto"],
                        f"36.{chave}.{ordem}.{sentido}.um_post_com_o_codigo",
                        f"{ids} {st['texto'][:80]}")


def test_37_d7_lista_de_cupom_do_samuel_entra_no_post_sem_lista(r):
    """Decisão do dono (14/12/2026): "se tiver lista, eu preciso do link da
    lista" — e pode vir do Samuel. A ÚNICA exceção à fonte só imagem: o
    candidato é CUPOM com DESTINO (a lista de cada cupom), o post não exibe
    destino e a composição não perde nada → DESTINO_PREVALECE, também na
    edição (a passagem reinjetada entra como edição). Todo o resto do
    Samuel segue só imagem."""
    from pipeline.decisao import _MAX_EDITS
    lista = dict(so_imagem=True, destino_candidato=True, destino_post=False,
                 cupom_com_destino=True)
    for est in (_estado(PROMOTOM), _estado("")):
        for comp in ("AMPLIA", "IGUAL", None):
            for is_edit in (False, True):
                d = _decidir(SAMUEL, est, composicao=comp, is_edit=is_edit, **lista)
                r.check((d.acao, d.motivo, d.novo_score) == ("EVOLUIR", "DESTINO_PREVALECE", 16)
                        and d.permite_substituir,
                        f"37.prevalece.{comp}.edit={is_edit}.{est['midia_chat'] or 'sem_midia'}",
                        f"{d.acao} {d.motivo} {d.novo_score}")
    d = _decidir(SAMUEL, _estado(PROMOTOM), composicao="AMPLIA", retencao=True, **lista)
    r.check((d.acao, d.motivo) == ("EVOLUIR", "DESTINO_PREVALECE") and d.trocar_midia is False
            and d.motivo_midia == PRESERVA_COMPOSICAO, "37.retencao_texto_sim_imagem_nao",
            f"{d.acao} {d.motivo} {d.trocar_midia} {d.motivo_midia}")
    d = _decidir(SAMUEL, _estado(PROMOTOM), texto="Voltou! " + T_SAMUEL, composicao="AMPLIA",
                 **lista)
    r.check((d.acao, d.motivo) == ("EVOLUIR", "DESTINO_PREVALECE"), "37.voltou_nao_renasce",
            f"{d.acao} {d.motivo}")
    # o resto do Samuel continua só imagem
    for rot, kw in (("post_ja_exibe_destino", dict(lista, destino_post=True)),
                    ("nao_e_cupom_com_destino", dict(lista, cupom_com_destino=False)),
                    ("candidato_sem_destino", dict(lista, destino_candidato=False)),
                    ("fatos_ausentes", dict(so_imagem=True, cupom_com_destino=True))):
        d = _decidir(SAMUEL, _estado(PROMOTOM), composicao="AMPLIA", **kw)
        r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM"), f"37.so_imagem.{rot}",
                f"{d.acao} {d.motivo}")
    for comp in ("PARCIAL", "REDUZ"):
        d = _decidir(SAMUEL, _estado(PROMOTOM), composicao=comp, **lista)
        r.check((d.acao, d.motivo) == ("IGNORAR", "FONTE_SO_IMAGEM") and d.trocar_midia is False,
                f"37.{comp}.nada", f"{d.acao} {d.motivo} {d.trocar_midia}")
    # a lista não conta o teto de edições (decisão do dono, 15/12/2026)
    cheio = dict(_estado(PROMOTOM), edit_count=_MAX_EDITS)
    d = _decidir(SAMUEL, cheio, composicao="AMPLIA", **lista)
    r.check((d.acao, d.motivo) == ("EVOLUIR", "DESTINO_PREVALECE"), "37.lista_fora_do_teto",
            f"{d.acao} {d.motivo}")
    morto = _estado(PROMOTOM, vivo=False)
    for is_edit, esperado in ((True, "JANELA_ENCERRADA"), (False, "JANELA_ENCERRADA_NOVO_CICLO")):
        d = _decidir(SAMUEL, morto, composicao="AMPLIA", is_edit=is_edit, **lista)
        r.check(d.motivo == esperado, f"37.ciclo_morto.edit={is_edit}", d.motivo)
    # o fato novo só age na fonte só imagem: nas outras, a decisão é a MESMA
    erros = []
    for chat in (PROMOTOM, FADA_CUPONS):
        for comp in (None, "IGUAL", "AMPLIA", "PARCIAL", "REDUZ"):
            for dc, dp in ((True, False), (True, True), (False, False), (False, True)):
                for is_edit in (False, True):
                    kw = dict(composicao=comp, is_edit=is_edit, destino_candidato=dc,
                              destino_post=dp)
                    a = _decidir(chat, _estado(PROMOTOM), **kw)
                    b = _decidir(chat, _estado(PROMOTOM), cupom_com_destino=True, **kw)
                    if vars(a) != vars(b):
                        erros.append(f"{chat}/{comp}/{dc}{dp}/{is_edit}")
    r.check(erros == [], "37.outras_fontes_identicas", erros[:3])


if __name__ == "__main__":
    sys.exit(rodar(globals(), "REGRA DE FONTES · quem cria, quem soma, quem é só imagem"))
