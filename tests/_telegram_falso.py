"""
O TELEGRAM FALSO na fronteira do MTProto — para o Telethon REAL 1.45.0.

O cliente é o de produção (client.ClienteFoguetao, um TelegramClient de
verdade); só o `_sender` (o MTProtoSender, que falaria com a rede) é trocado
por `Remetente`, que entrega cada requisição a `Servidor` e devolve o Future
que o Telethon aguarda. Todo o resto é o Telethon de verdade: send_file /
send_message montando a requisição, o laço de tentativas internas de
`_call` (erro 500, prazo, FloodWait até flood_sleep_threshold), o
mapeamento da resposta por updateMessageID (_get_response_message), o
download (GetFile) e o upload (SaveFilePart), a leitura do histórico
(iter_messages), os erros pelo mapeamento dele (rpc_message_to_error).

O SERVIDOR é um modelo do que o Telegram documenta para estes métodos:
  · messages.sendMessage / sendMedia: deduplicação pelo random_id
    (core.telegram.org/api/updates, "updateMessageID updates") — a mesma
    identidade de novo NÃO cria mensagem: DEVOLVE a mensagem da chamada
    anterior (duplicata="devolve", o padrão) ou, se a anterior ainda está em
    processamento, responde 500 RANDOM_ID_DUPLICATE (duplicata="em_voo":
    sempre; duplicata="em_voo:N": as N primeiras repetições, depois devolve —
    a chamada anterior terminou);
    a resposta é Updates com updateMessageID(id, random_id) +
    updateNewChannelMessage;
  · sendMedia com InputMediaPhoto: a foto existente (id, access_hash,
    file_reference) — a mensagem nova tem O MESMO Photo; referência vencida
    → 400 FILE_REFERENCE_EXPIRED; com InputMediaUploadedPhoto: as partes
    do upload viram um Photo novo;
  · legenda acima do limite → 400 MEDIA_CAPTION_TOO_LONG (em caracteres);
    texto acima de 4096 → 400 MESSAGE_TOO_LONG;
  · messages.getHistory: offset_date ("só mensagens antes da data") e
    add_offset (negativo: as mais novas que a âncora), em ordem decrescente.

O ROTEIRO de falhas é por nome da requisição, uma ação por transmissão
(cada `sender.send`, inclusive as que o Telethon repete por dentro):
  "ok"                       executa e responde
  ("erro", código, nome)     NÃO executa; responde o erro
  ("executa_e_erro", c, n)   EXECUTA e responde o erro (a mensagem entrou)
  "executa_e_cai"            EXECUTA e a conexão cai (ConnectionError)
  "cai_antes"                NÃO executa; a conexão cai
  "executa_sem_mapa"         EXECUTA e responde UpdatesTooLong (sem o
                             updateMessageID)
  ("rajada", n)              EXECUTA, responde, e o canal recebe n
                             mensagens de outro administrador logo depois

O RELÓGIO: as esperas do Telethon (`telethon.client.users`: asyncio.sleep e
time.time) e as do aplicador (pipeline.publicacao_aplicadores) passam por
`Relogio`, que não dorme: avança um deslocamento e anota quem esperou
quanto. A data das mensagens do servidor segue o mesmo relógio.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import io
import itertools
import time as _time_real
import types as _pytypes

from telethon.errors import rpc_message_to_error
from telethon.tl import functions, types

__all__ = ["Servidor", "Remetente", "Relogio", "jpeg"]

# Ids do canal e das fotos novas: nunca se repetem entre servidores (o banco
# da bancada é um só).
_IDS_MENSAGEM = itertools.count(70001)
_IDS_FOTO_NOVA = itertools.count(880001)


def jpeg(lado: int = 48) -> bytes:
    """Um JPEG de verdade (Pillow, se houver: o upload do Telethon o abre)."""
    try:
        from PIL import Image
        buf = io.BytesIO()
        Image.new("RGB", (lado, lado), (200, 30, 30)).save(buf, "JPEG")
        return buf.getvalue()
    except Exception:                                   # noqa: BLE001
        return b"\xff\xd8\xff" + b"x" * 4096


class Relogio:
    """Sem dormir: cada espera avança o relógio e fica anotada."""

    def __init__(self):
        self.desloc = 0.0
        self.esperas = []            # (quem, segundos)

    def agora(self) -> float:
        return _time_real.time() + self.desloc

    def data(self) -> dt.datetime:
        return dt.datetime.fromtimestamp(int(self.agora()), tz=dt.timezone.utc)

    def modulo_asyncio(self, quem: str):
        rel = self

        class _Asyncio:
            def __getattr__(self, nome):
                return getattr(asyncio, nome)

            async def sleep(self, segundos, *a, **k):
                rel.esperas.append((quem, segundos))
                rel.desloc += float(segundos or 0)
                await asyncio.sleep(0)

        return _Asyncio()

    def modulo_time(self):
        rel = self

        class _Time:
            def __getattr__(self, nome):
                return getattr(_time_real, nome)

            def time(self):
                return rel.agora()

        return _Time()

    def de(self, quem: str):
        return [s for q, s in self.esperas if q == quem]


class Servidor:
    def __init__(self, relogio: Relogio, *, canal_id=1777000001, access_hash=4242,
                 limite_legenda=1024, app_config=None, duplicata="devolve"):
        self.relogio = relogio
        self.duplicata = duplicata          # "devolve" (documentado), "em_voo" ou "em_voo:N"
        self._em_voo_resta = (int(duplicata.split(":", 1)[1]) if duplicata.startswith("em_voo:")
                              else None)
        self.canal = types.Channel(id=canal_id, title="destino", photo=types.ChatPhotoEmpty(),
                                   date=relogio.data(), access_hash=access_hash,
                                   broadcast=True, creator=True)
        self.peer = types.InputPeerChannel(canal_id, access_hash)
        self.limite_legenda = limite_legenda
        self.app_config = ({"caption_length_limit_default": 1024}
                           if app_config is None else app_config)
        self.mensagens = []                 # types.Message, na ordem de criação
        self.random_ids = {}                # random_id → id da mensagem
        self._ids = _IDS_MENSAGEM
        self._fotos_novas = _IDS_FOTO_NOVA
        self.pts = 1
        self.fotos = {}                     # id → [Photo, bytes, referência_valida]
        self.partes = {}                    # file_id → {parte: bytes}
        self.transmissoes = []              # (nome, random_id|None, requisição)
        self.roteiro = {}                   # nome → [ação, …]
        self.historico_falha = 0            # leituras do histórico que falham

    # ── o que o teste prepara ────────────────────────────────────
    def foto(self, ident: int, *, referencia_valida=True, dados=None, dc_id=2) -> types.Photo:
        dados = jpeg() if dados is None else dados
        foto = types.Photo(id=ident, access_hash=ident * 7 + 1,
                           file_reference=b"ref-" + str(ident).encode(),
                           date=self.relogio.data(),
                           sizes=[types.PhotoSize(type="y", w=48, h=48, size=len(dados))],
                           dc_id=dc_id)
        self.fotos[ident] = [foto, dados, referencia_valida]
        return foto

    def em(self, nome: str, *acoes):
        self.roteiro.setdefault(nome, []).extend(acoes)

    def publicar_alheia(self, texto: str, *, out=False, segundos_atras=0.0, com_foto=None,
                        media=None):
        """Uma mensagem que o canal já tem (de outro administrador, ou nossa).
        `media`: qualquer outra mídia (documento, vídeo) no lugar da foto."""
        data = dt.datetime.fromtimestamp(int(self.relogio.agora() - segundos_atras),
                                         tz=dt.timezone.utc)
        if com_foto is not None:
            media = types.MessageMediaPhoto(photo=self.fotos[com_foto][0])
        return self._criar(texto, media, out=out, data=data)

    # ── o que o teste lê ─────────────────────────────────────────
    def pedidos(self, nome: str):
        return [req for n, _r, req in self.transmissoes if n == nome]

    def identidades(self, *nomes):
        return [r for n, r, _q in self.transmissoes if n in nomes]

    def nossas(self):
        return [m for m in self.mensagens if m.out]

    # ── o Telegram ───────────────────────────────────────────────
    def _criar(self, texto, media, *, out=True, data=None, entidades=None):
        m = types.Message(id=next(self._ids), peer_id=types.PeerChannel(self.canal.id),
                          date=data or self.relogio.data(), message=texto, out=out,
                          media=media, entities=entidades, post=True)
        self.mensagens.append(m)
        self.pts += 1
        return m

    def _updates(self, m, random_id):
        return types.Updates(
            updates=[types.UpdateMessageID(id=m.id, random_id=random_id),
                     types.UpdateNewChannelMessage(message=m, pts=self.pts, pts_count=1)],
            users=[], chats=[self.canal], date=self.relogio.data(), seq=0)

    @staticmethod
    def _erro(codigo, nome, req):
        return rpc_message_to_error(types.RpcError(error_code=codigo, error_message=nome), req)

    def _executar(self, req):
        """Executa sendMessage/sendMedia. (mensagem, None) ou (None, erro)."""
        rid = req.random_id
        if rid in self.random_ids:
            em_voo = self.duplicata == "em_voo"
            if self._em_voo_resta:
                self._em_voo_resta -= 1
                em_voo = True
            if em_voo:
                return None, self._erro(500, "RANDOM_ID_DUPLICATE", req)
            anterior = next(m for m in self.mensagens if m.id == self.random_ids[rid])
            return anterior, None
        if isinstance(req, functions.messages.SendMessageRequest):
            if len(req.message) > 4096:
                return None, self._erro(400, "MESSAGE_TOO_LONG", req)
            media = None
        else:
            if len(req.message or "") > self.limite_legenda:
                return None, self._erro(400, "MEDIA_CAPTION_TOO_LONG", req)
            im = req.media
            if isinstance(im, types.InputMediaPhoto):
                reg = self.fotos.get(im.id.id)
                if (reg is None or reg[0].access_hash != im.id.access_hash
                        or reg[0].file_reference != im.id.file_reference):
                    return None, self._erro(400, "MEDIA_EMPTY", req)
                if not reg[2]:
                    return None, self._erro(400, "FILE_REFERENCE_EXPIRED", req)
                media = types.MessageMediaPhoto(photo=reg[0])
            elif isinstance(im, types.InputMediaUploadedPhoto):
                partes = self.partes.get(im.file.id, {})
                dados = b"".join(partes[i] for i in sorted(partes))
                if not dados:
                    return None, self._erro(400, "PHOTO_INVALID", req)
                nova = self.foto(next(self._fotos_novas), dados=dados)
                media = types.MessageMediaPhoto(photo=nova)
            else:
                return None, self._erro(400, "MEDIA_INVALID", req)
        m = self._criar(req.message, media, entidades=req.entities or None)
        self.random_ids[rid] = m.id
        return m, None

    def _historico(self, req):
        if self.historico_falha:
            self.historico_falha -= 1
            raise ConnectionError("leitura do histórico caiu")
        lista = sorted(self.mensagens, key=lambda m: m.id, reverse=True)
        ini = 0
        if req.offset_id:
            ini = next((i for i, m in enumerate(lista) if m.id < req.offset_id), len(lista))
        elif req.offset_date:
            ini = next((i for i, m in enumerate(lista) if m.date < req.offset_date), len(lista))
        ini = max(0, ini + req.add_offset)
        sel = lista[ini:ini + req.limit]
        return types.messages.ChannelMessages(pts=self.pts, count=len(lista), messages=sel,
                                              topics=[], chats=[self.canal], users=[])

    def responder(self, req, fut: asyncio.Future):
        nome = type(req).__name__
        envio = isinstance(req, (functions.messages.SendMessageRequest,
                                 functions.messages.SendMediaRequest))
        self.transmissoes.append((nome, req.random_id if envio else None, req))
        fila = self.roteiro.get(nome) or []
        acao = fila.pop(0) if (envio and fila) else "ok"
        if not envio:
            try:
                fut.set_result(self._outro(req))
            except Exception as e:                      # noqa: BLE001
                fut.set_exception(e)
            return
        if acao == "cai_antes":
            fut.set_exception(ConnectionError("a conexão caiu antes"))
            return
        if isinstance(acao, tuple) and acao[0] == "erro":
            fut.set_exception(self._erro(acao[1], acao[2], req))
            return
        if isinstance(acao, tuple) and acao[0] == "flood":
            fut.set_exception(self._erro(420, f"FLOOD_WAIT_{acao[1]}", req))
            return
        m, erro = self._executar(req)
        if erro is not None:
            fut.set_exception(erro)
            return
        if acao == "executa_e_cai":
            fut.set_exception(ConnectionError("a conexão caiu depois"))
        elif isinstance(acao, tuple) and acao[0] == "executa_e_erro":
            fut.set_exception(self._erro(acao[1], acao[2], req))
        elif acao == "executa_sem_mapa":
            fut.set_result(types.UpdatesTooLong())
        else:
            fut.set_result(self._updates(m, req.random_id))
            if isinstance(acao, tuple) and acao[0] == "rajada":
                for i in range(acao[1]):
                    self.publicar_alheia(f"outra oferta {i}", out=False)

    def _outro(self, req):
        if isinstance(req, functions.upload.SaveFilePartRequest):
            self.partes.setdefault(req.file_id, {})[req.file_part] = req.bytes
            return True
        if isinstance(req, functions.upload.GetFileRequest):
            dados = self.fotos[req.location.id][1]
            return types.upload.File(type=types.storage.FileJpeg(), mtime=0,
                                     bytes=dados[req.offset:req.offset + req.limit])
        if isinstance(req, functions.messages.GetHistoryRequest):
            return self._historico(req)
        if isinstance(req, functions.help.GetAppConfigRequest):
            return types.help.AppConfig(hash=1, config=types.JsonObject(value=[
                types.JsonObjectValue(key=k, value=types.JsonNumber(float(v)))
                for k, v in self.app_config.items()]))
        raise AssertionError(f"requisição sem modelo no Telegram falso: {type(req).__name__}")


class Remetente:
    """No lugar do MTProtoSender: `send` entrega ao servidor e devolve o
    Future (ou a lista deles) que o Telethon aguarda."""

    def __init__(self, servidor: Servidor):
        self.servidor = servidor

    def send(self, request, ordered=False):
        loop = asyncio.get_running_loop()
        if isinstance(request, list):
            futs = []
            for r in request:
                f = loop.create_future()
                self.servidor.responder(r, f)
                futs.append(f)
            return futs
        f = loop.create_future()
        self.servidor.responder(request, f)
        return f

    def is_connected(self):
        return True


def novo_cliente(servidor: Servidor):
    """O cliente de PRODUÇÃO (client.ClienteFoguetao) falando com o servidor
    falso; a sessão sabe o canal de destino."""
    from telethon.sessions import StringSession
    from client import ClienteFoguetao
    c = ClienteFoguetao(StringSession(), 1, "0" * 32)
    c._sender = Remetente(servidor)
    c.session.set_dc(2, "149.154.167.51", 443)
    c.session.process_entities(_pytypes.SimpleNamespace(chats=[servidor.canal], users=[]))
    return c
