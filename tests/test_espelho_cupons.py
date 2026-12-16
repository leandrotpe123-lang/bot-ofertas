"""
CANAL DE CUPONS — o harness de cenário dos canais e a classificação da
NATUREZA do post (pipeline.espelho_cupons).

[Limpeza, 16/12/2026] O espelho (a cópia do post de cupom no canal de
cupons, o modo anterior CANAIS_SEPARADOS=0 e a manutenção das cópias dos
posts de antes da separação) saiu por decisão do dono; os testes que eram
DELE saíram junto (02, 05–20, 22–25: cópia na publicação, edição espelhada,
substituição, fusão e falha do lado de lá, fila por post, encerramento,
log da cópia, propriedade "os dois canais iguais no fim", troca de mídia
por referência, cópia apagada). O que segue valendo continua aqui, na regra
dos canais (pipeline.canais): o post vive num canal só.

Este arquivo é também o HARNESS de cenário que os testes de família,
campanha, lista ML, curadoria, canais e mudança de canal importam
(`cenario`, `pub`, `Cliente`, o corpus real).

CORPUS REAL (t.me/s, texto fiel): Fada 17525 (30/90) e 17529 (PROMOML,
com foto), Promotom 110370 (seco) e 110373 (12 códigos ML), Samuel
118773 (listas), cupom da live (Samuel 118656), AOC 32" da live
7199917, Amazon psp A1P4S4HG0ZKYIC, Shopee Figurinhas (Fada 17527).
Links curtos são bloqueados aqui: URLs longas de produto/lista sintéticas.

  01  classificação pura sobre o corpus (cupom × produto × campanha ×
      cashback × live × página Amazon)
  03  produto → só no principal, nenhuma operação no canal de cupons; a
      página Amazon PSP (campanha) → só no canal de cupons
  04  desligado (sem CANAL_CUPONS) → o post de cupom vive no principal,
      zero operação no canal de cupons
  21  CANAL_CUPONS igual ao canal principal → desligado

    python tests/test_espelho_cupons.py
"""
import asyncio
import os
import sys
import time
import types
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _telethon_fakes import afetadas                        # noqa: E402
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, _isolar_loop, _zerar_banco, msg)
from _harness_e5 import rodar                                   # noqa: E402
import client as modulo_client                                  # noqa: E402
from config import GRUPO_DESTINO                                # noqa: E402
from pipeline import canais, convergencia, espelho_cupons, publicacao  # noqa: E402
from pipeline.enriquecimento import enriquecer, enriquecer_edicao  # noqa: E402
from pipeline.montagem import montar                            # noqa: E402
from pipeline.resolucao_identidade import eh_identidade_cupom   # noqa: E402

CANAL = "FullPromotionCupons"
convergencia._ESPERA_BASE_S = 0.0

# O preparo da imagem que o Telethon faz no send_file (redimensionar/
# converter) — aqui identidade, mas REGISTRADO: o upload único tem de
# passar por ele, senão o post de cupom sairia diferente dos outros.
_PREPAROS = []


def _resize_falso(file, is_image):
    _PREPAROS.append(is_image)
    return file


_uploads = types.ModuleType("telethon.client.uploads")
_uploads._resize_photo_if_needed = _resize_falso
sys.modules.setdefault("telethon.client", types.ModuleType("telethon.client"))
sys.modules["telethon.client.uploads"] = _uploads
import telethon.utils as _tutils                                # noqa: E402
if not hasattr(_tutils, "is_image"):                 # mesma regra: extensão do nome
    _tutils.is_image = lambda f: str(getattr(f, "name", "")).lower().endswith(
        (".png", ".jpg", ".jpeg"))

# ── corpus real ───────────────────────────────────────────────────
SECO_110370 = ("Cupons Shopee\n\n-Resgate aqui:\n1 https://s.shopee.com.br/2B5snGi9NX\n"
               "2 https://s.shopee.com.br/qaVCprDoA")
RICO_17525 = ("🚨 Novos Cupons Shopee\n\n🎟 R$30 OFF em R$299\n🎟 R$90 OFF em R$899\n\n"
              "✅ Resgate aqui: \nhttps://s.shopee.com.br/AAGNE4pfS9")
# [Adoção por página] O seco e o rico da rodada exibem a página REAL dela
# (`/m/cupom-de-desconto`: link 1 do Promotom e link da Fada nos logs de
# 01/10), já limpa como a Shopee a entrega (limpa_url). A adoção genérico ×
# assinatura exige a mesma página dos dois lados (test_adocao_por_pagina).
PAGINA_RODADA = "https://shopee.com.br/m/cupom-de-desconto"


def rodada(chat, texto):
    return msg(chat, texto, urls_longas=[PAGINA_RODADA])

ML_110373 = ("Cupom Mercado Livre\n\n8% OFF em R$ 150, Limite de R$ 300 OFF: PROMOAQU\n"
             "10% OFF em R$ 79, Limite de R$ 100 OFF: PROMOML\n\n"
             "-Resgate aqui: https://mercadolivre.com/sec/2U6U32Q")
ML_17529 = ("🔥 Cupom Mercado Livre\n\n🎟 10% OFF acima de R$79, limite R$100: PROMOML\n\n"
            "✅ Resgate aqui:\nhttps://meli.la/2XoB7wc\n\nMais cupons aqui 👇")
LISTA_118773 = ("🔥 Cupons Mercado Livre\n\n🎟 15% OFF acima de R$ 79, limite R$ 60: TEMPROMO\n"
                "👉 Lista: https://meli.la/2SxES6P")
CUPOM_LIVE_118656 = ("🔥 Cupom R$ 10 OFF em R$ 50 Shopee\n\n🎟 Resgate o cupom na Live "
                     "shopee_br (sacola laranja) no APP aqui:\nhttps://s.shopee.com.br/20vruIAJxg")
AOC32 = ("🔥 Smart TV 32 Polegadas HD 32S5155/78G Roku TV AOC\n\n💵 R$ 699\n"
         "🎟 Resgate todos os cupons na Live (sacola laranja) no APP aqui:\n"
         "https://s.shopee.com.br/9AP2eWq9OA")
PSP = ("🔥 20% off em Brinquedos\n\nhttps://amzn.to/4jz1ssz\n\nanúncio")
FIGURINHAS_17527 = ("🚨 SHOPEE FIGURINHAS \n\n-Colecione figurinhas e ganhe cupons de até R$100 OFF\n\n"
                    "https://s.shopee.com.br/2LYirRO4lB")
CASHBACK = "🔥 Moedas Shopee: até 25% de cashback em moedas\nhttps://s.shopee.com.br/zzz"
PRODUTO_COM_CUPOM = ("🔥 Fone JBL Tune 520BT\n\n💵 R$ 199\n🎟 Use o cupom FONE10\n"
                     "https://s.shopee.com.br/abc")

LIVE_URL = "https://live.shopee.com.br/live/7199917"
PRODUTO_URL = "https://shopee.com.br/product/338371559/22593482107"
LISTA_URL = ("https://lista.mercadolivre.com.br/_Container_cupom-tempromo"
             "?coupon_campaign_id=13800001")
PSP_URL = "https://www.amazon.com.br/promotion/psp/A1P4S4HG0ZKYIC?tag=fullpromotion-20"
CAMPANHA_URL = "https://shopee.com.br/m/figurinhas?mmp_pid=an_1"


# ══════════════════════════════════════════════════════════════════
# Telegram falso, por canal — mídia rastreada por REFERÊNCIA
# ══════════════════════════════════════════════════════════════════
class _Midia:
    def __init__(self, tag):
        self.tag = tag


class _Handle:
    """Resultado de upload_file: a imagem subiu UMA vez."""
    def __init__(self, tag):
        self.tag = tag


class _Msg:
    def __init__(self, canal, i, texto, media=None, entities=None):
        self.canal, self.id, self.message, self.media = canal, i, texto, media
        self.entities, self.photo = entities, None


def _tag(file):
    try:
        return bytes(file.getvalue()[:24]).split(b"|", 1)[0].decode()
    except Exception:                                   # noqa: BLE001
        return "?"


def _como_midia(file, dest):
    if isinstance(file, _Handle):
        return _Midia(file.tag)
    if isinstance(file, _Midia):
        return file                                     # referência (cópia)
    return _Midia(_tag(file))


class Cliente:
    def __init__(self, latencia_cupons=0.0, falhas_cupons=(), latencia_principal=0.0,
                 principal_falha=False, falhas_principal=(), regra=None):
        self.msgs, self.ops, self._seq = {}, [], {}
        self.latencia_cupons, self.latencia_principal = latencia_cupons, latencia_principal
        self.falhas_cupons = list(falhas_cupons)    # exceções consumidas por op
        self.falhas_principal = list(falhas_principal)
        self.principal_falha = principal_falha
        self.regra = regra          # (dest, op, kw) -> (latência, exceção|None)
        self.kwargs = {GRUPO_DESTINO: [], CANAL: []}
        self.inicios = []                           # (t, canal, op) na ENTRADA de cada chamada
        self.uploads, self.upload_falha = 0, False

    def _id(self, canal):
        self._seq[canal] = self._seq.get(canal, 0 if canal == CANAL else 70000) + 1
        return self._seq[canal]

    async def _entrada(self, dest, op, kw):
        self.inicios.append((time.monotonic(), dest, op))
        self.kwargs[dest].append((op, kw))
        if self.regra is not None:
            latencia, falha = self.regra(dest, op, kw)
            await asyncio.sleep(latencia)
            if falha is not None:
                raise falha
            return
        if dest == CANAL:
            await asyncio.sleep(self.latencia_cupons)
            if self.falhas_cupons:
                falha = self.falhas_cupons.pop(0)
                if falha is not None:
                    raise falha
        else:
            await asyncio.sleep(self.latencia_principal)
            if self.principal_falha and op in ("send_message", "send_file"):
                raise RuntimeError("principal fora do ar")
            if self.falhas_principal:
                falha = self.falhas_principal.pop(0)
                if falha is not None:
                    raise falha

    def _registrar(self, canal, texto, media, entities=None):
        m = _Msg(canal, self._id(canal), texto, media, entities)
        self.msgs[(canal, m.id)] = m
        self.ops.append((time.monotonic(), canal, "novo", m.id))
        return m

    async def upload_file(self, file):
        self.uploads += 1
        if self.upload_falha:
            raise ConnectionError("upload caiu")
        return _Handle(_tag(file))

    async def send_message(self, dest, texto, parse_mode="md", link_preview=None,
                           formatting_entities=None):
        await self._entrada(dest, "send_message", dict(parse_mode=parse_mode))
        return self._registrar(dest, texto, None, formatting_entities)

    async def send_file(self, dest, img, caption=None, parse_mode="md",
                        force_document=False, formatting_entities=None):
        await self._entrada(dest, "send_file", dict(parse_mode=parse_mode,
                                                    legenda=caption is not None, arquivo=img))
        return self._registrar(dest, caption or "", _como_midia(img, dest), formatting_entities)

    async def edit_message(self, dest, msg_id, texto, parse_mode="md", file=None,
                           formatting_entities=None, link_preview=None):
        await self._entrada(dest, "edit_message", dict(parse_mode=parse_mode, file=file))
        m = self.msgs.get((dest, msg_id))
        if m is None:
            raise RuntimeError("MESSAGE_ID_INVALID")
        if file is not None and m.media is None:
            raise RuntimeError("MEDIA_PREV_INVALID")   # texto não ganha mídia
        m.message = texto
        if file is not None:
            m.media = _como_midia(file, dest)
        self.ops.append((time.monotonic(), dest, "edit", msg_id))
        return m

    async def delete_messages(self, dest, ids):
        await self._entrada(dest, "delete_messages", {})
        lista = list(ids) if isinstance(ids, (list, tuple)) else [ids]
        n = 0
        for i in lista:
            n += self.msgs.pop((dest, i), None) is not None
            self.ops.append((time.monotonic(), dest, "delete", i))
        return afetadas(lista, n)

    async def get_messages(self, dest, limit=None, ids=None):
        """Como o Telethon (get_messages(entity, limit=None, *, ids=None)): um
        id → a mensagem ou None; lista de ids → a lista, None no que não
        existe; sem ids → as `limit` mais novas."""
        await asyncio.sleep(0)
        if ids is None:
            ms = sorted((m for (d, _i), m in self.msgs.items() if d == dest), key=lambda m: -m.id)
            return ms if limit is None else ms[:limit]
        if isinstance(ids, (list, tuple)):
            return [self.msgs.get((dest, i)) for i in ids]
        return self.msgs.get((dest, ids))

    async def download_media(self, media, file=None):
        if file is not None:
            file.write((getattr(media, "tag", "?") + "|").encode().ljust(4096, b"x"))
        return "arquivo"

    # leitura
    def no_canal(self, canal):
        return {i: m for (c, i), m in self.msgs.items() if c == canal}

    def ops_em(self, canal):
        return [(op, i) for _t, c, op, i in self.ops if c == canal]

    def inicio(self, canal, op):
        return [t for t, c, o in self.inicios if c == canal and o == op]


def publicados(c):
    """[Canais] Os posts publicados, cada um pela CHAVE do sistema
    (pipeline.canais): os do principal pelo id, os do canal de cupons pelo
    -id. A família não depende do canal: quem conta posts conta aqui."""
    posts = dict(c.no_canal(GRUPO_DESTINO))
    posts.update({-i: m for i, m in c.no_canal(CANAL).items()})
    return posts


def cenario(corpo, cli=None, ligado=True):
    async def _run():
        _isolar_loop()
        # [Canais] cada cenário é um mundo novo — os ids do fake recomeçam em
        # 1: a anotação "o worker apagou" de outro cenário não vale aqui
        from pipeline import apagados_pelo_worker, canais, transferencia
        apagados_pelo_worker._ANOTADOS.clear()
        # e a memória da mudança de canal (pipeline.transferencia) também não
        transferencia._EM_CURSO.clear()
        transferencia._TRAVAS.clear()
        canais._DESVIO.clear()
        c = cli or Cliente()
        modulo_client.client = c
        antes = os.environ.get("CANAL_CUPONS")
        if ligado:
            os.environ["CANAL_CUPONS"] = CANAL
        else:
            os.environ.pop("CANAL_CUPONS", None)
        espelho_cupons.iniciar()
        try:
            await corpo(c)
            await drenar()
        finally:
            if antes is None:
                os.environ.pop("CANAL_CUPONS", None)
            else:
                os.environ["CANAL_CUPONS"] = antes
        return c
    _zerar_banco()
    return asyncio.run(_run())


async def drenar(limite=15.0):
    """Sem o espelho (16/12/2026) não há operação do canal de cupons em
    segundo plano: nada a esperar. Mantido para os cenários que o chamam —
    na regra dos canais ele já não esperava nada (o espelho só tinha tarefa
    para o post com cópia, que não nasce mais)."""
    return None


def foto(n):
    tag = f"m{n.msg_id}"
    return replace(n, tem_midia=True, media_obj=types.SimpleNamespace(tag=tag),
                   midia_key=f"k-{tag}")


async def pub(n, score=None, is_edit=False):
    enr = enriquecer_edicao(n) if is_edit else enriquecer(n)
    if score is not None:
        enr = replace(enr, score=score)
    await publicacao.enviar(await montar(n), n, enr=enr, is_edit=is_edit)
    return enr


def principal_de(c, n):
    from pipeline import origem
    return origem.consultar(n.chat, n.msg_id)


# ══════════════════════════════════════════════════════════════════
def test_01_classificacao(r):
    casos = [
        ("cupb_assinatura_17525", rodada(FADA, RICO_17525), True),
        ("cupb_geral_110370", rodada(PROMOTOM, SECO_110370), True),
        ("codigos_ml_110373", msg(PROMOTOM, ML_110373, cupons=["PROMOAQU", "PROMOML"],
                                  plat="mercadolivre"), True),
        ("lista_ml_118773", msg(SAMUEL, LISTA_118773, urls_longas=[LISTA_URL],
                                cupons=["TEMPROMO"], plat="mercadolivre"), True),
        ("cupom_da_live_118656", msg(SAMUEL, CUPOM_LIVE_118656, urls_longas=[LIVE_URL]), True),
        ("produto_com_cupom", msg(FADA, PRODUTO_COM_CUPOM, urls_longas=[PRODUTO_URL],
                                  cupons=["FONE10"]), False),
        ("produto_da_live_aoc", msg(SAMUEL, AOC32, urls_longas=[PRODUTO_URL, LIVE_URL]), False),
        ("pagina_amazon_psp", msg(SAMUEL, PSP, urls_longas=[PSP_URL], plat="amazon"), False),
        ("campanha_figurinhas_17527", msg(FADA, FIGURINHAS_17527, urls_longas=[CAMPANHA_URL]), False),
        ("cashback_moedas", msg(FADA, CASHBACK), False),
    ]
    for rot, n, esperado in casos:
        ofertas = enriquecer(n).ofertas
        r.check(eh_identidade_cupom(ofertas) is esperado, f"01.{rot}", str(ofertas))
    r.check(eh_identidade_cupom([]) is False, "01.vazio_nao_e_cupom")
    r.check(eh_identidade_cupom(["shopee|cup|FONE10", "shopee|338371559.22593482107"]) is False
            and eh_identidade_cupom(["mercadolivre|dest|mercadolivre:lista:_Container_x"]) is False
            and eh_identidade_cupom(["shopee|cupb|geral", "shopee|url|" + LIVE_URL]) is True,
            "01.guarda_produto_destino_sem_codigo_e_live")


def test_03_produto_nao_vai_ao_canal_de_cupons(r):
    """[Canais] Produto (mesmo com o link da live) vive só no principal; a
    página Amazon PSP (campanha da loja, linha da Fada desde 29/11/2026)
    vive só no canal de cupons."""
    async def corpo(c):
        await pub(foto(msg(SAMUEL, AOC32, urls_longas=[PRODUTO_URL, LIVE_URL])), score=5)
    c = cenario(corpo)
    r.check(len(c.no_canal(GRUPO_DESTINO)) == 1 and not c.ops_em(CANAL),
            "03.produto_so_no_principal", str(c.ops_em(CANAL)))

    async def corpo_psp(c):
        await pub(msg(SAMUEL, PSP, urls_longas=[PSP_URL], plat="amazon"), score=5)
    c = cenario(corpo_psp)
    r.check(not c.no_canal(GRUPO_DESTINO) and len(c.no_canal(CANAL)) == 1,
            "03.campanha_psp_so_no_canal_de_cupons",
            f"{c.ops_em(GRUPO_DESTINO)} {c.ops_em(CANAL)}")


def test_04_desligado_e_inerte(r):
    """Sem CANAL_CUPONS: o canal de cupons está desligado e o post da linha
    da Fada vive no principal; nada toca o canal de cupons."""
    out = {}

    async def corpo(c):
        out["canal"] = espelho_cupons.canal()
        await pub(foto(rodada(FADA, RICO_17525)), score=10)
    c = cenario(corpo, ligado=False)
    r.check(out["canal"] is None, "04.desligado", str(out))
    r.check(len(c.no_canal(GRUPO_DESTINO)) == 1 and not c.ops_em(CANAL), "04.zero_operacao",
            str(c.ops_em(CANAL)))


def test_21_canal_igual_ao_principal_desliga(r):
    out = {}
    antes = os.environ.get("CANAL_CUPONS")
    try:
        for valor in (GRUPO_DESTINO, "@" + GRUPO_DESTINO.upper(), CANAL):
            os.environ["CANAL_CUPONS"] = valor
            espelho_cupons.iniciar()
            out[valor] = (espelho_cupons.canal(), canais.separados())
    finally:
        if antes is None:
            os.environ.pop("CANAL_CUPONS", None)
        else:
            os.environ["CANAL_CUPONS"] = antes
        espelho_cupons.iniciar()
    r.check(list(out.values()) == [(None, False), (None, False), (CANAL, True)],
            "21.so_liga_com_outro_canal", str(out))


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "ESPELHO DE CUPONS · canal de cupons"))
