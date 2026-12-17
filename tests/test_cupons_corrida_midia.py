"""
CORRIDA DE MÍDIA no post de cupom — contra o Telethon REAL 1.45.0.

NÃO usa o telethon falso do harness: o defeito está DENTRO da biblioteca
(espera automática de FloodWait e o adiamento de toda requisição do mesmo
tipo), então send_file, upload_file e TelegramClient._call aqui são os
verdadeiros. Só a REDE é falsa: um servidor que responde às requisições
MTProto com o comportamento medido em produção.

CASO REAL (logs da Railway + prévia pública dos dois canais, 02–23/10/2026):
  · 80 de 343 cupons com foto: um dos dois envios simultâneos (principal ou
    canal de cupons, mesmo arquivo enviado) saiu 10–11 s depois do outro —
    37 vezes o principal, 43 a cópia. 0 de 43 cupons só texto.
  · 19/10 03:00:03 e 23/10 03:00:03: um post de PRODUTO (sem cópia, outro
    arquivo) iniciado dentro da janela só saiu no segundo exato em que a
    cópia perdedora saiu (40395→03:00:14; 41835→03:00:13).
  · Nenhuma linha de log: o Telethon dorme sozinho em FloodWait <= 60 s
    (flood_sleep_threshold, nunca passado em client.py) e só registra em
    INFO no logger telethon.client.users, que não tem handler.

CASO REAL DA EDIÇÃO (depois do deploy da correção da publicação, 23/10/2026):
  · 14:46:14 e 15:00:19 UTC: cupom só texto (Promotom 111845 → 31194;
    111847 → 31196) e, segundos depois, a mesma oferta COM foto (Samuel
    122893; …) → [UPGRADE_MIDIA] TROCA/post_sem_midia. As duas edições
    (principal + canal de cupons) saíram juntas com o MESMO arquivo enviado
    e a linha nova mostrou: ⏳ [ESPERA_TELETHON] req=EditMessageRequest
    seg=10 — FLOOD_WAIT_10 do servidor, dormido pelo Telethon, que ainda
    adia toda EditMessage da conta até o prazo. 2 de 2 trocas de mídia.

MODELO DO SERVIDOR (o fato medido, nada além): dois pedidos de mídia
(messages.sendMedia ou messages.editMessage com mídia) com a MESMA mídia em
voo ao mesmo tempo → um deles recebe FLOOD_WAIT_10 (qual perde varia: os
dois lados aparecem em produção). Relógio virtual SÓ dentro de
telethon.client.users (time.time e asyncio.sleep), para os 10 s do
FloodWait custarem milissegundos sem tocar a lógica.

  01  biblioteca: FLOOD_WAIT_10 num SendMedia não vira exceção nem WARNING;
      o SendMedia seguinte, de OUTRO arquivo, fica adiado até o prazo
  13  medição: cada espera automática do Telethon vira UMA linha
      (⏳ [ESPERA_TELETHON] classe, segundos, antecipada, cid=- fora de
      edição medida) e nada mais muda — WARNING do Telethon sai igual pelo
      lastResort, INFO continua mudo
  20  CORRELAÇÃO: um FLOOD_WAIT_10 forçado na troca de mídia de um post e a
      edição de OUTRO post adiada pelo Telethon dentro do prazo → cada
      linha ⏳ diz o cid, o destino e a op de QUEM esperou, e os cids casam
      com as linhas ⏱ [EDICAO_MS]; nada de texto ou link

  [Limpeza, 16/12/2026] Saiu o espelho do canal de cupons: a corrida que
  este arquivo reproduzia — DOIS envios (ou duas edições) do MESMO post,
  principal e cópia, com a mesma mídia — não existe mais (cada post vive
  num canal só). Saíram os testes dela (02–12, 14–19, 21–23); ficam os que
  provam o comportamento do Telethon e a medição das esperas, que seguem
  valendo para qualquer envio.

    python tests/test_cupons_corrida_midia.py
"""
from __future__ import annotations

import asyncio
import io
import itertools
import logging
import os
import random
import sys
import time
import types as pytypes
from dataclasses import replace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aiohttp  # noqa: E402,F401  (o real: o harness só falsifica o que faltar)
import telethon  # noqa: E402
from telethon import TelegramClient, errors, functions  # noqa: E402
from telethon.sessions import StringSession  # noqa: E402
from telethon.tl import types  # noqa: E402
from telethon.tl.patched import Message as _MsgTL  # noqa: E402
import telethon.client.users as _tusers  # noqa: E402

assert hasattr(TelegramClient, "_dispatch_update"), "telethon FALSO — abortado"

from test_cupom_sem_codigo import (  # noqa: E402  (preparar() já rodou lá)
    PROMOTOM, SAMUEL, _isolar_loop, _zerar_banco, msg)
from _harness_e5 import rodar  # noqa: E402
import client as modulo_client  # noqa: E402
from config import GRUPO_DESTINO  # noqa: E402
from pipeline import convergencia, espelho_cupons, publicacao  # noqa: E402
from pipeline.enriquecimento import enriquecer  # noqa: E402
from pipeline.montagem import montar  # noqa: E402

convergencia._ESPERA_BASE_S = 0.0
CANAL = "FullPromotionCupons"
ID_PRINCIPAL, ID_CUPONS = 1700000001, 1700000002
FLOOD_S = 10
RAPIDO = FLOOD_S / 2          # "saiu logo": bem longe dos 10 s do FloodWait

# ── relógio virtual só dentro de telethon.client.users ─────────────────
_ESCALA = 0.1                  # 1 s virtual = 100 ms reais (folga para CI lento)
_T0_REAL = time.monotonic()
_BASE = 1_800_000_000.0


def agora() -> float:
    return _BASE + (time.monotonic() - _T0_REAL) / _ESCALA


async def vdormir(seg: float) -> None:
    await asyncio.sleep(max(0.0, seg) * _ESCALA)


class _TempoVirtual:
    def time(self):
        return agora()

    def __getattr__(self, nome):
        return getattr(time, nome)


class _AsyncioVirtual:
    async def sleep(self, seg, *a, **k):
        await vdormir(seg)

    def __getattr__(self, nome):
        return getattr(asyncio, nome)


_tusers.time = _TempoVirtual()
_tusers.asyncio = _AsyncioVirtual()


# ── imagem de verdade (o Telethon abre com o PIL antes do upload) ──────
def _jpeg(semente: int) -> bytes:
    from PIL import Image
    rng = random.Random(semente)
    img = Image.new("RGB", (48, 48))
    img.putdata([(rng.randrange(256), rng.randrange(256), rng.randrange(256))
                 for _ in range(48 * 48)])
    buf = io.BytesIO()
    img.save(buf, "JPEG", quality=90)
    return buf.getvalue()


# ══════════════════════════════════════════════════════════════════════
# Servidor falso (a rede); cliente = TelegramClient REAL
# ══════════════════════════════════════════════════════════════════════
class Servidor:
    """`send(request)` do MTProtoSender. Responde como o Telegram, com:
      · `perde`: quando dois pedidos de mídia (SendMedia ou EditMessage com
        mídia) da MESMA mídia ficam em voo juntos,
        quem recebe FLOOD_WAIT_10 — "segundo" (o que chegou depois) ou
        "primeiro" (o que já estava em voo);
      · `regra(req, destino)`: (latência, exceção|None) por requisição;
      · `portao` = (predicado(req, destino), asyncio.Event): a requisição
        que casa fica EM VOO até o evento abrir — ordem controlada pelo
        teste, sem depender de temporização.
    `edicoes_reg`: cada EditMessageRequest com início, fim, desfecho,
    mensagem e a foto que ela deixou. Como o Telegram: editar mensagem que
    não existe → MESSAGE_ID_INVALID; DeleteMessages → AffectedMessages com
    pts_count = quantas apagou DE FATO (0 se já não existia). Em
    `delete_sem_efeito` (canais), o delete responde normal com pts_count=0
    e NÃO apaga (a resposta que não prova nada). `deletes`: (canal, ids,
    pts_count) de cada resposta."""

    def __init__(self, perde="segundo", regra=None, lat=0.3):
        self.perde, self.regra, self.lat = perde, regra, lat
        self.portao = None
        self.edicoes_reg = []
        self.delete_sem_efeito = set()
        self.deletes = []
        self.reg = []                # (t, evento, classe, destino, chave)
        self.publicados = []         # dicts das mensagens criadas
        self.em_voo = []
        self.fotos = {}
        self._ids = {ID_PRINCIPAL: 50000, ID_CUPONS: 900}
        self._ids_foto = itertools.count(7_000_000)
        self.downloads = 0

    @staticmethod
    def destino(req):
        alvo = getattr(req, "peer", None) or getattr(req, "channel", None)
        cid = getattr(alvo, "channel_id", None)
        return {ID_PRINCIPAL: "principal", ID_CUPONS: "cupons"}.get(cid, "?")

    @staticmethod
    def chave(media):
        if isinstance(media, types.InputMediaUploadedPhoto):
            return ("arquivo", media.file.id)
        if isinstance(media, types.InputMediaPhoto):
            return ("foto", media.id.id)
        return None

    def send(self, request, ordered=False):
        if isinstance(request, list):                 # o Telethon manda lista em lote
            return [self.send(r) for r in request]
        fut = asyncio.get_running_loop().create_future()
        asyncio.get_running_loop().create_task(self._tratar(request, fut))
        return fut

    async def _tratar(self, req, fut):
        try:
            await self._tratar_ou_falhar(req, fut)
        except BaseException as e:                    # nunca deixa o cliente pendurado
            if not fut.done():
                fut.set_exception(RuntimeError(f"servidor falso: {type(e).__name__}: {e}"))
            if not isinstance(e, Exception):
                raise

    async def _tratar_ou_falhar(self, req, fut):
        nome, dest = type(req).__name__, self.destino(req)
        if isinstance(req, functions.upload.SaveFilePartRequest):
            await vdormir(0.05)
            self.reg.append((agora(), "fim", nome, "-", req.file_id))
            fut.set_result(True)
            return
        if not isinstance(req, (functions.messages.SendMediaRequest,
                                functions.messages.SendMessageRequest,
                                functions.messages.EditMessageRequest,
                                functions.channels.DeleteMessagesRequest,
                                functions.channels.GetMessagesRequest)):
            raise NotImplementedError(nome)
        chave = self.chave(getattr(req, "media", None))
        self.reg.append((agora(), "chega", nome, dest, chave))
        ed = None
        if isinstance(req, functions.messages.EditMessageRequest):
            ed = dict(dest=dest, id=req.id, chave=chave, t0=agora(), t1=None,
                      fim=None, foto=None)
            self.edicoes_reg.append(ed)
        lat, falha = (self.regra(req, dest) if self.regra else (None, None))
        lat = self.lat if lat is None else lat
        voo = {"req": req, "chave": chave, "perde": False}
        if isinstance(req, (functions.messages.SendMediaRequest,
                            functions.messages.EditMessageRequest)) and chave is not None:
            rival = next((v for v in self.em_voo if v["chave"] == chave), None)
            if rival is not None:
                if self.perde == "segundo":
                    voo["perde"] = True
                else:
                    rival["perde"] = True
        self.em_voo.append(voo)
        try:
            if self.portao is not None and self.portao[0](req, dest):
                await self.portao[1].wait()
            await vdormir(0.05 if voo["perde"] else lat)
            if voo["perde"]:
                self.reg.append((agora(), "flood", nome, dest, chave))
                if ed is not None:
                    ed.update(t1=agora(), fim="flood")
                fut.set_exception(errors.FloodWaitError(request=req, capture=FLOOD_S))
                return
            if falha is None and ed is not None and not any(
                    p["canal"] == dest and p["id"] == req.id and not p["apagada"]
                    for p in self.publicados):
                falha = errors.MessageIdInvalidError(request=req)
            if falha is not None:
                self.reg.append((agora(), "erro", nome, dest, chave))
                if ed is not None:
                    ed.update(t1=agora(), fim="erro")
                fut.set_exception(falha)
                return
            fut.set_result(self._responder(req, dest, chave))
            if ed is not None:
                p = next(p for p in self.publicados if p["canal"] == dest and p["id"] == req.id)
                ed.update(t1=agora(), fim="ok", foto=p["foto"])
        finally:
            self.em_voo.remove(voo)

    def _foto(self, chave, agora_dt):
        if chave is None:
            return None
        if chave[0] == "arquivo":
            foto = types.Photo(id=next(self._ids_foto), access_hash=11, file_reference=b"fr",
                               date=agora_dt, sizes=[types.PhotoSize("x", 48, 48, 999)], dc_id=1)
            self.fotos[foto.id] = foto
            return foto
        return self.fotos[chave[1]]

    def _tl(self, p):
        cid = ID_PRINCIPAL if p["canal"] == "principal" else ID_CUPONS
        foto = self.fotos.get(p["foto"]) if p["foto"] else None
        return _MsgTL(id=p["id"], peer_id=types.PeerChannel(cid), date=_dt(), message=p["texto"],
                      out=True, post=True, entities=p["entidades"] or None,
                      media=types.MessageMediaPhoto(photo=foto) if foto else None)

    def _responder(self, req, dest, chave):
        cid = ID_PRINCIPAL if dest == "principal" else ID_CUPONS
        agora_dt = _dt()
        self.reg.append((agora(), "fim", type(req).__name__, dest, chave))
        if isinstance(req, functions.channels.DeleteMessagesRequest):
            n = 0
            for p in self.publicados:
                if (p["canal"] == dest and p["id"] in req.id and not p["apagada"]
                        and dest not in self.delete_sem_efeito):
                    p["apagada"], n = True, n + 1
            self.deletes.append((dest, list(req.id), n))
            return types.messages.AffectedMessages(pts=1, pts_count=n)
        if isinstance(req, functions.channels.GetMessagesRequest):
            ids = [getattr(i, "id", i) for i in req.id]
            msgs = [self._tl(p) for p in self.publicados
                    if p["canal"] == dest and p["id"] in ids and not p["apagada"]]
            return types.messages.ChannelMessages(pts=1, count=len(msgs), messages=msgs,
                                                  topics=[], chats=[_canal(cid)], users=[])
        if isinstance(req, functions.messages.EditMessageRequest):
            p = next(p for p in self.publicados
                     if p["canal"] == dest and p["id"] == req.id and not p["apagada"])
            if req.message is not None:
                p["texto"], p["entidades"] = req.message, list(req.entities or [])
            if req.media is not None:
                p["foto"] = self._foto(chave, agora_dt).id
            p["edicoes"] += 1
            return types.Updates(
                updates=[types.UpdateEditChannelMessage(message=self._tl(p), pts=1, pts_count=1)],
                users=[], chats=[_canal(cid)], date=agora_dt, seq=0)
        self._ids[cid] += 1
        mid = self._ids[cid]
        foto = self._foto(chave, agora_dt) if isinstance(
            req, functions.messages.SendMediaRequest) else None
        p = dict(t=agora(), canal=dest, id=mid, texto=req.message,
                 entidades=list(req.entities or []), foto=foto.id if foto else None,
                 por_referencia=bool(chave and chave[0] == "foto"), apagada=False, edicoes=0)
        self.publicados.append(p)
        if isinstance(req, functions.messages.SendMessageRequest):
            return types.UpdateShortSentMessage(id=mid, pts=mid, pts_count=1, date=agora_dt,
                                                out=True, entities=req.entities)
        return types.Updates(
            updates=[types.UpdateMessageID(id=mid, random_id=req.random_id),
                     types.UpdateNewChannelMessage(message=self._tl(p), pts=mid, pts_count=1)],
            users=[], chats=[_canal(cid)], date=agora_dt, seq=0)

    # leitura
    def em(self, canal):
        """Mensagens VIVAS no canal, na ordem de criação."""
        return [p for p in self.publicados if p["canal"] == canal and not p["apagada"]]

    def tentativas(self, canal):
        return [(e, c) for _t, e, c, d, _k in self.reg if d == canal]

    def eventos(self, evento, canal=None, classe="SendMediaRequest"):
        return [t for t, e, c, d, _k in self.reg
                if e == evento and c == classe and (canal is None or d == canal)]


def _dt():
    import datetime as _d
    return _d.datetime.fromtimestamp(agora(), _d.timezone.utc)


def _canal(cid):
    nome = GRUPO_DESTINO if cid == ID_PRINCIPAL else CANAL
    return types.Channel(id=cid, title=nome, photo=types.ChatPhotoEmpty(), date=None,
                         broadcast=True, access_hash=cid * 3, username=nome)


def cliente(servidor) -> TelegramClient:
    c = TelegramClient(StringSession(), 1, "0" * 32)
    c._sender = servidor
    for cid in (ID_PRINCIPAL, ID_CUPONS):
        c.session.process_entities(types.contacts.ResolvedPeer(
            peer=types.PeerChannel(cid), chats=[_canal(cid)], users=[]))

    async def baixar(media, file=None, **_k):        # a ORIGEM; fora do que se testa
        servidor.downloads += 1
        file.write(_jpeg(getattr(media, "semente", 1)))
        return file
    c.download_media = baixar
    return c


def cenario(corpo, servidor):
    async def _run():
        _isolar_loop()
        c = cliente(servidor)
        modulo_client.client = c
        antes = os.environ.get("CANAL_CUPONS")
        os.environ["CANAL_CUPONS"] = CANAL
        espelho_cupons.iniciar()
        try:
            return await asyncio.wait_for(corpo(c, servidor), 120)
        finally:
            if antes is None:
                os.environ.pop("CANAL_CUPONS", None)
            else:
                os.environ["CANAL_CUPONS"] = antes
    _zerar_banco()
    return asyncio.run(_run())


# ── corpus (URLs longas sintéticas) ───────────────────────────────────
PRODUTO = "🔥 Fone de Ouvido Bluetooth Polyvox com Cancelamento\n\n💵 R$ 89\n"
PRODUTO_URL = "https://shopee.com.br/product/338371559/22593482107"


def foto(n, semente=None):
    return replace(n, tem_midia=True,
                   media_obj=pytypes.SimpleNamespace(semente=semente or n.msg_id),
                   midia_key=f"k-{n.msg_id}")


async def pub(n, score=10):
    enr = replace(enriquecer(n), score=score)
    await publicacao.enviar(await montar(n), n, enr=enr, is_edit=False)




# ══════════════════════════════════════════════════════════════════════
def test_01_biblioteca_dorme_em_silencio_e_adia_o_tipo(r):
    """O comportamento do Telethon que explica o silêncio e o produto preso.
    Sem código do FOGUETÃO: só a biblioteca contra o servidor."""
    srv = Servidor(perde="segundo", lat=0.3)
    avisos = []

    class _Pega(logging.Handler):
        def emit(self, rec):
            avisos.append((rec.levelno, rec.getMessage()))

    pega = _Pega()
    lg = logging.getLogger("telethon.client.users")
    lg.addHandler(pega)
    nivel_antes = lg.level
    lg.setLevel(logging.DEBUG)

    async def corpo(c, s):
        r.check(c.flood_sleep_threshold == 60, "01.flood_sleep_threshold_padrao_60",
                str(c.flood_sleep_threshold))
        h = await c.upload_file(_bytesio(_jpeg(1)))
        t0 = agora()
        a = asyncio.ensure_future(c.send_file(GRUPO_DESTINO, h, caption="a"))
        await vdormir(0.01)
        b = asyncio.ensure_future(c.send_file(CANAL, h, caption="b"))
        await vdormir(1.0)
        t_terc = agora()
        terc = asyncio.ensure_future(c.send_file(GRUPO_DESTINO, _bytesio(_jpeg(2)), caption="c"))
        await asyncio.gather(a, b, terc)
        fins = {p["texto"]: p["t"] - t0 for p in s.publicados}
        return fins, t_terc - t0
    try:
        fins, t_terc = cenario(corpo, srv)
    finally:
        lg.removeHandler(pega)
        lg.setLevel(nivel_antes)
    r.check(fins["a"] < RAPIDO, "01.primeiro_sai_logo", str(fins))
    r.check(FLOOD_S <= fins["b"] < FLOOD_S + RAPIDO, "01.perdedor_sai_depois_do_floodwait",
            str(fins))
    r.check(fins["c"] >= FLOOD_S - 0.5, "01.outro_arquivo_adiado_ate_o_prazo",
            f"iniciado em {t_terc:.1f}s, saiu em {fins['c']:.1f}s")
    dormiu = [m for lv, m in avisos if "flood wait" in m]
    r.check(len(dormiu) == 2 and all(lv == logging.INFO for lv, m in avisos if "flood wait" in m)
            and any("early" in m for m in dormiu) and all("SendMediaRequest" in m for m in dormiu),
            "01.so_INFO_sem_excecao_e_adiamento_antecipado", str(avisos))


def _bytesio(b):
    f = io.BytesIO(b)
    f.name = "imagem.jpg"
    return f


class _Coleta(logging.Handler):
    def __init__(self, nome):
        super().__init__(logging.DEBUG)
        self.linhas, self.lg = [], logging.getLogger(nome)

    def emit(self, rec):
        self.linhas.append((rec.levelno, rec.getMessage()))

    def __enter__(self):
        self.lg.addHandler(self)
        return self

    def __exit__(self, *exc):
        self.lg.removeHandler(self)
        return False


def test_13_espera_do_telethon_ganha_uma_linha_e_nada_mais_muda(r):
    import espera_telethon
    lg = logging.getLogger("telethon.client.users")
    nivel_antes, ultimo_antes = lg.level, logging.lastResort
    saida_padrao = io.StringIO()
    logging.lastResort = logging.StreamHandler(saida_padrao)
    logging.lastResort.setLevel(logging.WARNING)
    srv = Servidor(perde="segundo")
    try:
        espera_telethon.instalar()
        espera_telethon.instalar()                         # idempotente
        r.check(lg.filters.count(espera_telethon._FILTRO) == 1, "13.um_filtro_so")

        async def corpo(c, s):
            h = await c.upload_file(_bytesio(_jpeg(3)))
            a = asyncio.ensure_future(c.send_file(GRUPO_DESTINO, h, caption="segredo-a"))
            await vdormir(0.01)
            b = asyncio.ensure_future(c.send_file(CANAL, h, caption="segredo-b"))
            await vdormir(1.0)
            terc = asyncio.ensure_future(c.send_file(GRUPO_DESTINO, _bytesio(_jpeg(4)),
                                                     caption="segredo-c"))
            await asyncio.gather(a, b, terc)
            lg.warning("aviso real do Telethon %s", "x")    # WARNING: caminho de sempre
        with _Coleta("SISTEMA") as sis:
            cenario(corpo, srv)
    finally:
        lg.removeFilter(espera_telethon._FILTRO)
        lg.setLevel(nivel_antes)
        logging.lastResort = ultimo_antes
    esperas = [m for _lv, m in sis.linhas if "[ESPERA_TELETHON]" in m]
    # Publicação não é edição medida: quem esperou fica cid=- (nunca um
    # destino inventado).
    nao = [m for m in esperas
           if m == "⏳ [ESPERA_TELETHON] req=SendMediaRequest seg=10 antecipada=nao cid=-"]
    sim = [m for m in esperas if m.startswith("⏳ [ESPERA_TELETHON] req=SendMediaRequest seg=")
           and m.endswith(" antecipada=sim cid=-")]
    r.check(len(esperas) == 2 and len(nao) == 1 and len(sim) == 1,
            "13.uma_linha_por_espera_perdedor_e_antecipada", str(esperas))
    r.check(all(lv == logging.WARNING for lv, m in sis.linhas if "[ESPERA_TELETHON]" in m),
            "13.nivel_warning")
    r.check(not any("segredo" in m for _lv, m in sis.linhas), "13.nada_de_texto")
    impresso = saida_padrao.getvalue()
    r.check(impresso.count("aviso real do Telethon x") == 1 and "flood wait" not in impresso,
            "13.lastresort_igual_WARNING_sai_INFO_nao", repr(impresso))


# ── edição com troca de mídia (UPGRADE_MIDIA TROCA/post_sem_midia) ─────
# ── ordem controlada, falhas e correlação ─────────────────────────────
async def _ate(cond, limite=30.0):
    fim = time.monotonic() + limite
    while not cond():
        assert time.monotonic() < fim, "a condição esperada não chegou"
        await asyncio.sleep(0.002)


def _edicoes_de(s, canal, mid=None):
    return [e for e in s.edicoes_reg if e["dest"] == canal and (mid is None or e["id"] == mid)]


def _linhas(sis, marca):
    return [m for _lv, m in sis.linhas if marca in m]


def _campo(linha, nome):
    return next((p.split("=", 1)[1] for p in linha.split() if p.startswith(nome + "=")), None)


_URL_B = "https://shopee.com.br/product/338371559/99999999999"


def _a_so_texto():
    return msg(PROMOTOM, PRODUTO + PRODUTO_URL, urls_longas=[PRODUTO_URL])


def _a_com_foto():
    return foto(msg(SAMUEL, PRODUTO + PRODUTO_URL, urls_longas=[PRODUTO_URL]))


def _b_seco():
    return msg(PROMOTOM, "🔥 Air Fryer Mondial 4L\n\n💵 R$ 299\n" + _URL_B, urls_longas=[_URL_B])


def _b_rico():
    return msg(SAMUEL, "🔥 Air Fryer Mondial 4L Family\n\n💵 R$ 279\n🎟 Cupom extra no app\n"
               + _URL_B, urls_longas=[_URL_B])


def test_20_correlacao_da_espera_com_a_operacao(r):
    import espera_telethon
    lg = logging.getLogger("telethon.client.users")
    nivel_antes = lg.level
    visto = []

    def regra(req, d):
        if (d == "principal" and isinstance(req, functions.messages.EditMessageRequest)
                and req.media is not None and not visto):
            visto.append(1)
            return None, errors.FloodWaitError(request=req, capture=FLOOD_S)
        return None, None
    srv = Servidor(regra=regra)

    async def corpo(c, s):
        await pub(_b_seco(), score=3)                             # B
        await pub(_a_so_texto(), score=9)                         # A (só texto)
        up = asyncio.ensure_future(pub(_a_com_foto(), score=9))   # A: troca → FLOOD_WAIT_10
        await _ate(lambda: any(e["fim"] == "erro" for e in _edicoes_de(s, "principal")))
        await vdormir(1.0)
        await pub(_b_rico(), score=10)                            # B: evolução, dentro do prazo
        await up
    try:
        espera_telethon.instalar()
        with _Coleta("SISTEMA") as sis:
            cenario(corpo, srv)
    finally:
        lg.removeFilter(espera_telethon._FILTRO)
        lg.setLevel(nivel_antes)
    esperas = _linhas(sis, "[ESPERA_TELETHON]")
    medidas = _linhas(sis, "[EDICAO_MS]")
    up_pr = [m for m in medidas if "destino=principal op=upgrade_midia" in m]
    ev_pr = [m for m in medidas if "destino=principal op=evolucao" in m]
    nao = [m for m in esperas if "antecipada=nao" in m]
    sim = [m for m in esperas if "antecipada=sim" in m]
    r.check(len(nao) == 1 and len(up_pr) == 1
            and nao[0].endswith(f"cid={_campo(up_pr[0], 'cid')} destino=principal op=upgrade_midia")
            and "req=EditMessageRequest seg=10" in nao[0],
            "20.quem_recebeu_o_floodwait_e_a_troca_de_A", f"{esperas} {up_pr}")
    r.check(sim and len(ev_pr) == 1 and all(
        _campo(m, "cid") == _campo(ev_pr[0], "cid") and _campo(m, "op") == "evolucao"
        and _campo(m, "destino") == "principal" for m in sim)
        and _campo(ev_pr[0], "cid") != _campo(up_pr[0], "cid"),
        "20.adiada_e_a_evolucao_de_B_com_o_cid_dela", f"{sim} {ev_pr}")
    r.check(not any(m.endswith("cid=-") for m in esperas), "20.nenhuma_espera_sem_dono", str(esperas))
    real_do_flood = FLOOD_S * _ESCALA * 1000
    r.check(up_pr and int(_campo(up_pr[0], "ms")) >= 0.8 * real_do_flood,
            "20.a_espera_aparece_no_ms_da_edicao", f"{up_pr} (FloodWait = {real_do_flood:.0f} ms reais)")
    r.check(not any(("Fone" in m or "Air" in m or "http" in m or "R$" in m)
                    for m in esperas + medidas), "20.nada_de_texto_link_ou_codigo",
            str(esperas + medidas))


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "Telethon REAL: espera automática e a medição dela ("
                              + telethon.__version__ + ")"))
