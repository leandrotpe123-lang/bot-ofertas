"""
FOTO DIRETO DA FONTE + LIMITE DA CONTA COMUM na publicação nova — o caminho
do bot (montar → publicacao.enviar → saida → banco) com o Telethon FALSO da
bancada (17–22/12/2026). O protocolo com o Telethon REAL 1.45 (identidade
nas tentativas internas, updateMessageID, FloodWait, download e upload de
verdade) está em tests/test_envio_sem_duplicar.py.

O CASO REAL (produção, 17/12/2026 14:32 UTC): a oferta 59384 do Fumotom virou
o post 47442. O bot baixou a foto da fonte — ⏱ [MIDIA_MS] ms=749
bytes=29948 tipo=foto — e subiu os mesmos bytes de novo: ⏱ [ENVIO_MS]
op=publicar ms=399 midia=sim. Em 11/12–22/12/2026 (876 publicações com foto
pareadas ao download): download p50 134 ms / p95 743 / p99 1221; envio com
os bytes p50 465 ms × 160 ms sem foto (195 envios). A versão de 04/2026 (232
linhas) mandava `send_file(destino, event.message.photo, caption=...)`.

A REGRA DO DONO (conta COMUM, 21–22/12/2026):
  · o limite da legenda é o da conta comum, em CARACTERES do texto final,
    na ordem da documentação: caption_length_limit_default
    (help.getAppConfig) › o último valor guardado, se a consulta falhar ›
    1024. Nada de Premium nem de help.getConfig;
  · cabe → UMA mensagem: a foto direto da fonte com a legenda, sem baixar;
    recusada de verdade pelo Telegram, o plano B manda os bytes;
  · não cabe → SÓ o texto, sem baixar a imagem (nunca foto sem legenda +
    texto). 1500 caracteres saem só em texto;
  · texto acima do limite de mensagem: o Telegram recusa — não há divisão;
  · ZERO DUPLICADO: cada mensagem tem UMA identidade (random_id) em todas as
    transmissões (client.identidade_do_envio); o Telegram descarta a cópia.
    Trocar de requisição (plano B, só texto) só depois de recusa definitiva
    (400/403) sem transmissão incerta antes. Incerto → repete a MESMA
    identidade, até 5 vezes (o Telegram devolve a mensagem que já criou); o
    canal nunca é lido para adotar mensagem — sem a resposta da identidade,
    fica incerto;
  · midia=/midia_chat/prova pela mídia PUBLICADA.

O cliente falso imita o Telegram: registra a identidade de cada envio e,
na identidade repetida, devolve a mensagem que ela já criou (ou, em
processamento, RANDOM_ID_DUPLICATE) — nunca cria a cópia.

  01  REPRODUÇÃO: legenda curta → a foto da fonte direto, com a legenda; ZERO
      download; ⏱ [ENVIO_MS] foto=direta legenda_max=1024 transmissoes=1
  02  1024 caracteres → foto e legenda; 1025 → só texto (sem baixar): com o
      app config, sem a chave e com a consulta falha; acento e emoji contam 1
  03  1500 caracteres → SÓ texto, sem download; midia=nao, midia_chat "" e
      sem prova; foto=omitida_legenda
  04  só a chave de Premium no app config → ignorada; nunca get_me
  05  texto até 4096 caracteres → UMA mensagem, o envio de sempre
  06  texto acima de 4096 → não é dividido: o Telegram recusa, nada no canal
  07  o tamanho é o do texto FINAL, em caracteres
  08  FloodWait na foto → espera e publica UMA vez, a mesma identidade
  09  FloodWait no texto → UMA mensagem, a mesma identidade
  10  TIMEOUT DEPOIS de o Telegram aceitar a foto → a MESMA identidade de
      novo devolve a mensagem (documentado): sem procurar, sem plano B; post
      registrado com a foto
  11  queda ANTES de aceitar → a MESMA identidade de novo (a foto direta, não
      o plano B) — uma mensagem
  12  a mesma identidade devolve o post (o canal nunca é lido); com a
      anterior em processamento nas 5 tentativas: uma mensagem, nada
      registrado, aviso
  13  recusa efetiva da foto (400) → plano B: baixa uma vez, bytes + legenda,
      OUTRA identidade
  14  o Telegram recusa a LEGENDA (MEDIA_CAPTION_TOO_LONG) → só texto, sem
      plano B e sem download
  15  recusada e download falho → só texto (sem_imagem)
  16  bytes também recusados → só texto (recusada); nunca foto sem legenda
  17  mídia que não vai direto (protegida, pequena, documento, vazia,
      temporária): bytes quando cabe; texto longo → só texto, SEM baixar
  18  nova tentativa do plano B: a mesma identidade, sem baixar de novo nem
      voltar à referência
  19  recusa DEPOIS de uma transmissão incerta não troca de plano
  20  TROCA de imagem (Portão A) → continua baixando e editando com bytes
  21  edição que receba uma FotoDaFonte → vira os bytes do plano B
  22  SUBSTITUIÇÃO (troca) → o caminho de bytes de sempre, inalterado, sem
      identidade
  23  EXCEÇÃO CONHECIDA (inalterada, documentada): post que nasceu só texto
      recebe a foto depois pelo fluxo antigo de troca
  24  foto_referenciavel
  25  ESTRUTURA (nada de Premium nem get_me; Portões; caminhos; sem divisão)
  26  FotoDaFonte: sempre verdadeira, baixa uma vez, aceita foto None
  27  RENASCER (publicação nova) → foto direto
  28  nenhuma mensagem do canal é adotada sem a resposta da identidade: com
      iguais (foto, só texto, outra foto, documento, uma já registrada), a
      publicação incerta não adota nenhuma nem lê o canal
  29  sem o limite carregado, o padrão da documentação (1024)

Execução (standalone):  python3 tests/test_foto_direta.py
"""
import ast
import asyncio
import io
import itertools
import logging
import os
import re
import sys
import time
import types
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _telethon_fakes import afetadas                        # noqa: E402
from _harness_e5 import preparar, rodar, ler_fonte, Resultado  # noqa: E402

preparar()

import globals as g                                            # noqa: E402
import client as modulo_client                                 # noqa: E402
from telethon.errors import FloodWaitError, RPCError            # noqa: E402
from telethon.tl.types import MessageMediaDocument, MessageMediaPhoto  # noqa: E402
from database import _init_db                                   # noqa: E402
from database_posts import db_registrar_post, db_get_post        # noqa: E402
from pipeline import canais, exclusao, identidade, limites_telegram, origem, saida  # noqa: E402
from pipeline.foto_da_fonte import FotoDaFonte                  # noqa: E402
from pipeline.montagem import montar                            # noqa: E402
from pipeline.montagem_imagem import foto_referenciavel         # noqa: E402
from pipeline.publicacao import enviar                          # noqa: E402
from pipeline.enriquecimento import derivar                     # noqa: E402
from pipeline.normalizacao import MensagemNormalizada           # noqa: E402
from pipeline.score import V_CONTEUDO                           # noqa: E402
from pipeline.vida_oferta import VIDA_OFERTA_S                  # noqa: E402

identidade._CHAT_USERNAME.update({-1003: "fumotom", -1002: "fadapromos"})
FUMOTOM = "-1003"
FADA = "-1002"

_init_db()

# As esperas antes de repetir a identidade (2, 4, 8, 8 s em produção) não
# têm o que medir aqui: o cliente falso responde na hora.
import pipeline.publicacao_aplicadores as _aplicadores             # noqa: E402
_aplicadores._ESPERAS_INCERTO_S = (0.0, 0.0, 0.0, 0.0)


def U(t):
    return len(t.encode("utf-16-le")) // 2


# ─────────────────────────────────────────────────────────────────
# O parser de markdown do Telethon não existe no Telethon FALSO da bancada.
# Este reproduz o que o texto do bot usa — **negrito**, `código` e
# [texto](url) — com as entidades em UTF-16 e as pontas aparadas.
# ─────────────────────────────────────────────────────────────────
class EntNegrito:
    def __init__(self, offset, length):
        self.offset, self.length = offset, length


class EntCodigo(EntNegrito):
    pass


class EntLink(EntNegrito):
    def __init__(self, offset, length, url=""):
        super().__init__(offset, length)
        self.url = url


_MD = re.compile(r"\*\*(.+?)\*\*|`([^`]+)`|\[([^\]]+)\]\(([^)\s]+)\)", re.S)


def _md_parse(texto):
    plano, ents, pos, u = [], [], 0, 0
    for m in _MD.finditer(texto):
        antes = texto[pos:m.start()]
        plano.append(antes)
        u += U(antes)
        if m.group(1) is not None:
            dentro, ent = m.group(1), EntNegrito(u, U(m.group(1)))
        elif m.group(2) is not None:
            dentro, ent = m.group(2), EntCodigo(u, U(m.group(2)))
        else:
            dentro, ent = m.group(3), EntLink(u, U(m.group(3)), m.group(4))
        plano.append(dentro)
        ents.append(ent)
        u += U(dentro)
        pos = m.end()
    plano.append(texto[pos:])
    t = "".join(plano)
    lead = U(t[:len(t) - len(t.lstrip())])
    t2 = t.strip()
    out = []
    for e in ents:
        a, b = max(e.offset - lead, 0), min(e.offset + e.length - lead, U(t2))
        if b > a:
            e.offset, e.length = a, b - a
            out.append(e)
    return t2, out


_ext = types.ModuleType("telethon.extensions")
_md_mod = types.ModuleType("telethon.extensions.markdown")
_md_mod.parse = _md_parse
_ext.markdown = _md_mod
sys.modules["telethon.extensions"] = _ext
sys.modules["telethon.extensions.markdown"] = _md_mod


# help.getAppConfig / help.getConfig e o JSON do Telegram (pelo NOME do tipo)
class GetAppConfigRequest:
    def __init__(self, hash=0):
        self.hash = hash


class GetConfigRequest:
    pass


class JsonNumber:
    def __init__(self, value):
        self.value = value


class JsonObjectValue:
    def __init__(self, key, value):
        self.key, self.value = key, value


class JsonObject:
    def __init__(self, value):
        self.value = value


_fn = types.ModuleType("telethon.tl.functions")
_fn.help = types.SimpleNamespace(GetAppConfigRequest=GetAppConfigRequest,
                                 GetConfigRequest=GetConfigRequest)
sys.modules["telethon.tl"].functions = _fn
sys.modules["telethon.tl.functions"] = _fn


# ─────────────────────────────────────────────────────────────────
# A mídia do Telegram como o Telethon entrega (o NOME do tipo é o que a
# montagem reconhece, como no Telethon: Photo, PhotoSize…)
# ─────────────────────────────────────────────────────────────────
class Photo:
    def __init__(self, ident=9001, sizes="padrao"):
        self.id = ident
        self.sizes = [PhotoSize(29948)] if sizes == "padrao" else sizes


class PhotoSize:
    def __init__(self, size):
        self.size = size


class PhotoSizeProgressive:
    def __init__(self, sizes):
        self.sizes = sizes


class PhotoStrippedSize:
    def __init__(self):
        self.bytes = b"x" * 30


class PhotoEmpty:
    def __init__(self, ident=0):
        self.id = ident


class MensagemFonte:
    """A mensagem de origem (event.message): mídia e o selo de protegida."""
    def __init__(self, media, noforwards=False):
        self.media = media
        self.noforwards = noforwards


def foto_da_mensagem(ident=9001, sizes="padrao", noforwards=False, ttl=None):
    media = MessageMediaPhoto(photo=Photo(ident, sizes))
    if ttl:
        media.ttl_seconds = ttl
    return MensagemFonte(media, noforwards=noforwards)


# ─────────────────────────────────────────────────────────────────
# Cliente Telegram fakeado
# ─────────────────────────────────────────────────────────────────
# O `code` é o do Telethon real (BadRequestError = 400; ServerError = 500):
# é por ele que pipeline.saida separa a recusa definitiva do incerto.
class ChatForwardsRestrictedError(RPCError):
    """O Telegram recusa reaproveitar a mídia (ex.: conteúdo protegido)."""
    code = 400


class MediaCaptionTooLongError(RPCError):
    """O Telegram diz que a legenda passa do limite."""
    code = 400


class PhotoInvalidError(RPCError):
    """O Telegram recusa a foto (bytes)."""
    code = 400


class MessageTooLongError(RPCError):
    """O Telegram recusa o texto."""
    code = 400


class MediaNewInvalidError(RPCError):
    """O Telegram não deixa pôr mídia numa mensagem que nasceu só texto."""
    code = 400


class RandomIdDuplicateError(RPCError):
    """A mesma identidade de novo: o Telegram não cria a cópia."""
    code = 500


class MsgFake:
    def __init__(self, ident, com_midia, message="", foto_id=777):
        self.id = ident
        self.message = message
        self.media = (MessageMediaPhoto(photo=types.SimpleNamespace(id=foto_id))
                      if com_midia else None)
        self.date = datetime.now(timezone.utc)
        self.out = True


_IDS = itertools.count(5001)     # ids do canal: nunca se repetem entre cenários
_PADRAO_APP = {"caption_length_limit_default": 1024}


class ClienteFake:
    def __init__(self, app=_PADRAO_APP, config_max=None, bytes_midia=4096, falha_download=False,
                 recusar_referencia=0, legenda_longa=0, recusar_bytes=0, flood_referencia=0,
                 incerto_file_apos=0, incerto_file_antes=0, flood_texto_em=(),
                 recusar_texto_em=(), incerto_texto_apos_em=(), falha_leitura=False,
                 recusar_midia_em_texto=False, em_voo=False):
        self.app, self.config_max = app, config_max
        self.downloads = 0
        self.tentativas_file = []    # (o que levou, legenda) de cada send_file tentado
        self.tentativas_texto = []   # (texto, parse_mode, link_preview, entidades)
        self.msgs = []               # o que o canal mostra (MsgFake)
        self.edits = []
        self.deletes = []
        self.chamadas = []           # RPCs (config) e get_me
        self.leituras = 0
        self.bytes_midia = bytes_midia
        self.falha_download = falha_download
        self.recusar_referencia = recusar_referencia
        self.legenda_longa = legenda_longa
        self.recusar_bytes = recusar_bytes
        self.flood_referencia = flood_referencia
        self.incerto_file_apos = incerto_file_apos      # publica e levanta TimeoutError
        self.incerto_file_antes = incerto_file_antes    # levanta ConnectionError sem publicar
        self.flood_texto_em = set(flood_texto_em)       # nº (1, 2, …) do send_message
        self.recusar_texto_em = set(recusar_texto_em)
        self.incerto_texto_apos_em = set(incerto_texto_apos_em)
        self.falha_leitura = falha_leitura
        self.recusar_midia_em_texto = recusar_midia_em_texto
        self.identidades = []        # (file|texto, random_id) de cada envio tentado
        self.por_identidade = {}     # random_id → a mensagem que ela criou
        self.em_voo = em_voo         # a identidade repetida: erro (em processamento)

    @property
    def no_ar(self):
        return [(m.id, "foto" if m.media else "texto", m.message) for m in self.msgs]

    async def get_me(self):
        self.chamadas.append("get_me")
        return None

    async def __call__(self, req):
        nome = type(req).__name__
        self.chamadas.append(nome)
        if nome == "GetAppConfigRequest":
            if self.app is None:
                raise ConnectionError("sem app config")
            return types.SimpleNamespace(config=JsonObject(
                [JsonObjectValue(k, JsonNumber(float(v))) for k, v in self.app.items()]))
        if nome == "GetConfigRequest":
            if self.config_max is None:
                raise ConnectionError("sem config")
            return types.SimpleNamespace(caption_length_max=self.config_max)
        raise AssertionError(nome)

    async def get_messages(self, dest, limit=None, ids=None, offset_date=None, reverse=False):
        self.leituras += 1
        if self.falha_leitura:
            raise ConnectionError("sem leitura")
        if offset_date is not None and reverse:
            return [m for m in self.msgs if m.date >= offset_date][:limit]
        return list(reversed(self.msgs))[:limit]

    def _identidade(self, tipo):
        ident = modulo_client._IDENTIDADE.get()
        rid = ident.random_id if ident is not None else None
        self.identidades.append((tipo, rid))
        return rid

    def _anterior(self, rid):
        """A identidade que já criou mensagem: o Telegram DEVOLVE a mensagem
        (documentado em core.telegram.org/api/updates) — ou, com a anterior
        ainda em processamento, RANDOM_ID_DUPLICATE. Nunca cria a cópia."""
        if rid is not None and rid in self.por_identidade:
            if self.em_voo:
                raise RandomIdDuplicateError("RANDOM_ID_DUPLICATE")
            return self.por_identidade[rid]
        return None

    async def download_media(self, media, file=None):
        self.downloads += 1
        if self.falha_download:
            return None
        if file is not None:
            file.write(b"x" * self.bytes_midia)
        return "arquivo"

    @staticmethod
    def _o_que(img):
        if type(img).__name__ == "Photo":
            return "ref"
        return img.getbuffer().nbytes if hasattr(img, "getbuffer") else repr(img)

    def _publicar(self, com_midia, texto, rid=None, foto_id=777):
        m = MsgFake(next(_IDS), com_midia, texto, foto_id=foto_id)
        self.msgs.append(m)
        if rid is not None:
            self.por_identidade[rid] = m
        return m

    async def send_file(self, dest, img, caption=None, parse_mode=None, force_document=False):
        o_que = self._o_que(img)
        self.tentativas_file.append((o_que, caption))
        rid = self._identidade("file")
        plano = _md_parse(caption)[0] if caption else ""
        if o_que == "ref" and self.flood_referencia:
            self.flood_referencia -= 1
            raise FloodWaitError(0)
        if self.legenda_longa:
            self.legenda_longa -= 1
            raise MediaCaptionTooLongError("MEDIA_CAPTION_TOO_LONG")
        if o_que == "ref" and self.recusar_referencia:
            self.recusar_referencia -= 1
            raise ChatForwardsRestrictedError("CHAT_FORWARDS_RESTRICTED")
        if o_que != "ref" and self.recusar_bytes:
            self.recusar_bytes -= 1
            raise PhotoInvalidError("PHOTO_INVALID")
        if self.incerto_file_antes:
            self.incerto_file_antes -= 1
            raise ConnectionError("caiu antes")
        m = self._anterior(rid) or self._publicar(True, plano, rid,
                                                  foto_id=img.id if o_que == "ref" else 777)
        if self.incerto_file_apos:
            self.incerto_file_apos -= 1
            raise asyncio.TimeoutError()
        return m

    async def send_message(self, dest, texto, parse_mode=None, link_preview=None,
                           formatting_entities=None):
        self.tentativas_texto.append((texto, parse_mode, link_preview, formatting_entities))
        n = len(self.tentativas_texto)
        rid = self._identidade("texto")
        if n in self.flood_texto_em:
            raise FloodWaitError(0)
        if n in self.recusar_texto_em:
            raise MessageTooLongError("MESSAGE_TOO_LONG")
        plano = _md_parse(texto)[0] if parse_mode == "md" else texto
        if len(plano) > 4096:
            raise MessageTooLongError("MESSAGE_TOO_LONG")
        m = self._anterior(rid) or self._publicar(False, plano, rid)
        if n in self.incerto_texto_apos_em:
            raise asyncio.TimeoutError()
        return m

    async def edit_message(self, dest, msg_id, texto, parse_mode=None, file=None):
        self.edits.append((msg_id, None if file is None else self._o_que(file)))
        alvo = next((m for m in self.msgs if m.id == msg_id), None)
        if file is not None and self.recusar_midia_em_texto and alvo is not None and alvo.media is None:
            raise MediaNewInvalidError("MEDIA_NEW_INVALID")
        return MsgFake(msg_id, com_midia=file is not None)

    async def delete_messages(self, dest, msg_id):
        self.deletes.append(msg_id)
        self.msgs = [m for m in self.msgs if m.id != msg_id]
        return afetadas(msg_id)


def instalar(c):
    modulo_client.client = c
    limites_telegram._resetar_para_teste()
    return c


class Captura(logging.Handler):
    def __init__(self, *nomes):
        super().__init__(logging.DEBUG)
        self.linhas = []
        self.lgs = [logging.getLogger(n) for n in nomes]

    def emit(self, record):
        self.linhas.append(record.getMessage())

    def __enter__(self):
        for lg in self.lgs:
            lg.addHandler(self)
        return self

    def __exit__(self, *exc):
        for lg in self.lgs:
            lg.removeHandler(self)
        return False

    def com(self, marca):
        return [lin for lin in self.linhas if marca in lin]


def campo(linha, nome):
    m = re.search(rf"\b{nome}=(\S+)", linha)
    return m.group(1) if m else None


# ─────────────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────────────
_SEQ = {"n": 90000}


def novo_id():
    _SEQ["n"] += 1
    return _SEQ["n"]


def norm(fonte, chat=FUMOTOM, texto="Air Fryer Mondial 4L R$ 199,90",
         oferta=None, midia_key=None):
    oferta = oferta or f"amazon|B0FOTO{novo_id()}"
    tem = fonte is not None
    if midia_key is None and tem:
        foto = getattr(getattr(fonte, "media", None), "photo", None)
        midia_key = f"photo:{getattr(foto, 'id', 0)}" if foto is not None else "doc:1"
    return MensagemNormalizada(
        msg_id=novo_id(), chat=chat, texto_limpo=texto, texto_analise=texto,
        mapa={"http://o": "http://a"}, preservar=[], plat="amazon",
        sku=oferta.split("|")[1], ids_globais=[oferta.split("|")[1]],
        idents=[("amazon", oferta.split("|")[1], "produto")],
        tem_midia=tem, media_obj=fonte, midia_key=midia_key or "")


def preparar_loop():
    g._init_globals()
    for pool in (exclusao._IDENTITY_LOCKS, exclusao._IDENTITY_LOCKS_TS,
                 exclusao._POST_LOCKS, exclusao._POST_LOCKS_TS,
                 origem._LOCKS, origem._LOCKS_TS):
        pool.clear()
    origem._LOCKS_LCK = asyncio.Lock()


def cenario(corpo):
    async def _run():
        preparar_loop()
        return await corpo()
    return asyncio.run(_run())


def publicar(n, is_edit=False):
    """O caminho REAL: montar + publicacao.enviar."""
    out = {}

    async def corpo():
        montada = await montar(n)
        out["texto"] = montada.texto
        return await enviar(montada, n, enr=derivar(n), is_edit=is_edit)
    with Captura("SISTEMA", "ENVIO") as cap:
        ok = cenario(corpo)
    return ok, cap, out.get("texto")


def envio_ms(cap):
    linhas = cap.com("[ENVIO_MS]")
    return linhas[-1] if len(linhas) == 1 else f"<{len(linhas)} linhas ENVIO_MS>"


def longo(n_chars, base="Oferta boa com frete gratis "):
    s = (base * (n_chars // len(base) + 1))[:n_chars]
    return s.rstrip() + "!"


async def _baixar_fake(c):
    c.downloads += 1
    return io.BytesIO(b"x" * 4096)


def publicar_direto(c, texto, img_fn):
    """saida._enviar_msg (a pública da publicação nova) com texto já pronto,
    com as novas tentativas como _aplicar_novo_envio faz (sem a espera)."""
    async def corpo():
        img = img_fn() if callable(img_fn) else img_fn
        envio = saida.EnvioNovo()
        for _ in range(3):
            try:
                return await saida._enviar_msg(texto, img, canal=canais.PRINCIPAL,
                                               envio=envio), envio
            except (saida.EnvioIncerto, FloodWaitError):
                continue
        return None, envio
    with Captura("SISTEMA", "ENVIO") as cap:
        msg, envio = cenario(corpo)
    return msg, envio, cap


def foto_nova(c, ident=1):
    return lambda: FotoDaFonte(Photo(ident), lambda: _baixar_fake(c))


# ══════════════════════════════════════════════════════════════════
# 01–07 — o limite da conta comum e o texto
# ══════════════════════════════════════════════════════════════════
def test_01_reproducao_legenda_curta_vai_direto(r: Resultado):
    c = instalar(ClienteFake())
    n = norm(foto_da_mensagem(ident=59384))
    ok, cap, _ = publicar(n)
    r.check(ok is True, "01.publicou")
    r.check(c.downloads == 0, "01.zero_download", f"downloads={c.downloads}")
    r.check([o for o, _ in c.tentativas_file] == ["ref"], "01.send_file_com_a_referencia",
            str(c.tentativas_file))
    r.check(c.tentativas_file[0][1] and "Air Fryer" in c.tentativas_file[0][1], "01.com_a_legenda")
    r.check(c.tentativas_texto == [] and len(c.msgs) == 1, "01.uma_mensagem")
    r.check(c.identidades[0][1] is not None, "01.com_identidade", str(c.identidades))
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, "01.midia_chat")
    r.check(g.midia_aceita_get(dest) == "photo:59384", "01.prova_de_midia")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "sim" and campo(env, "foto") == "direta"
            and campo(env, "legenda_max") == "1024" and campo(env, "transmissoes") == "1",
            "01.medicao", env)
    r.check(cap.com("🧾 [LIMITE_LEGENDA]") == ["🧾 [LIMITE_LEGENDA] limite=1024 unidade=caracteres "
                                               "fonte=app_config"], "01.limite", str(cap.com("🧾")))
    r.check("get_me" not in c.chamadas and c.chamadas == ["GetAppConfigRequest"],
            "01.so_o_app_config", str(c.chamadas))


def test_02_1024_vai_com_foto_1025_so_texto(r: Resultado):
    for nome, app, cfg in (("app_config", _PADRAO_APP, None), ("sem_a_chave", {"outra": 1}, 2048),
                           ("falha", None, 2048)):
        for letra in ("a", "ç", "😀"):
            c = instalar(ClienteFake(app=app, config_max=cfg))
            _, envio, _ = publicar_direto(c, letra * 1024, foto_nova(c))
            r.check(envio.foto == "direta" and len(c.msgs) == 1 and c.msgs[0].media,
                    f"02.{nome}.{letra}.1024_foto_e_legenda", f"{envio.foto} {c.no_ar[:1]}")
            c = instalar(ClienteFake(app=app, config_max=cfg))
            _, envio, _ = publicar_direto(c, letra * 1025, foto_nova(c))
            r.check(envio.foto == "omitida_legenda" and c.tentativas_file == []
                    and [k for _, k, _ in c.no_ar] == ["texto"] and c.downloads == 0,
                    f"02.{nome}.{letra}.1025_so_texto_sem_baixar",
                    f"{envio.foto} {c.tentativas_file} {c.downloads}")


def test_03_1500_caracteres_so_texto(r: Resultado):
    c = instalar(ClienteFake())
    n = norm(foto_da_mensagem(ident=61003), texto=longo(1500))
    ok, cap, texto = publicar(n)
    r.check(ok is True, "03.publicou")
    r.check(len(_md_parse(texto)[0]) > 1024, "03.texto_final_passa_de_1024")
    r.check(c.tentativas_file == [] and c.downloads == 0, "03.sem_foto_e_sem_download",
            f"{c.tentativas_file} downloads={c.downloads}")
    r.check([k for _, k, _ in c.no_ar] == ["texto"], "03.uma_mensagem_de_texto", str(c.no_ar)[:120])
    r.check(c.tentativas_texto[0][1] == "md" and c.tentativas_texto[0][2] is True
            and c.tentativas_texto[0][3] is None, "03.envio_de_sempre")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "",
            "03.sem_midia_no_estado")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "nao" and campo(env, "foto") == "omitida_legenda"
            and campo(env, "legenda_max") == "1024" and int(campo(env, "legenda")) > 1024,
            "03.medicao", env)
    r.check(len(cap.com("[FOTO_OMITIDA_LEGENDA]")) == 1, "03.aviso")


def test_04_nada_de_premium(r: Resultado):
    c = instalar(ClienteFake(app={"caption_length_limit_premium": 4096}, config_max=2048))
    _, envio, cap = publicar_direto(c, "a" * 1500, foto_nova(c))
    r.check(envio.limite == (1024, "padrao") and envio.foto == "omitida_legenda",
            "04.chave_premium_ignorada", f"{envio.limite} {envio.foto}")
    r.check("get_me" not in c.chamadas and c.chamadas == ["GetAppConfigRequest"],
            "04.nunca_get_me_nem_get_config", str(c.chamadas))


def test_05_texto_ate_4096_caracteres_uma_mensagem(r: Resultado):
    for nome, texto in (("ascii", "x" * 4096), ("emojis", "😀" * 4096), ("cedilhas", "ç" * 4096)):
        c = instalar(ClienteFake())
        msg, envio, _ = publicar_direto(c, texto, None)
        r.check(c.tentativas_texto == [(texto, "md", True, None)] and msg is not None
                and len(c.msgs) == 1, f"05.{nome}.uma_mensagem",
                str([(len(t), p) for t, p, *_ in c.tentativas_texto]))
    r.check(c.chamadas == [], "05.sem_consulta_sem_imagem")


def test_06_texto_acima_de_4096_nao_e_dividido(r: Resultado):
    """Nos 13.280 posts do canal (02/11–17/12/2026) o maior texto teve 1.999
    caracteres; um post em partes teria a mensagem do post diferente do texto
    registrado. O Telegram recusa (MESSAGE_TOO_LONG): nada sai, nada fica
    pela metade."""
    c = instalar(ClienteFake())
    ok, cap, final = publicar(norm(None, texto=longo(4300)))
    r.check(len(_md_parse(final)[0]) > 4096, "06.passa_de_4096")
    r.check(ok is False and c.msgs == [], "06.nada_no_canal", str(c.no_ar)[:120])
    r.check(c.tentativas_texto and all(len(t) > 4096 and e is None for t, _, _, e in c.tentativas_texto),
            "06.sempre_o_texto_inteiro", str([len(t) for t, *_ in c.tentativas_texto]))
    r.check(not any("TEXTO_PARTES" in lin or "TEXTO_DIVIDIDO" in lin for lin in cap.linhas),
            "06.sem_partes")


def test_07_tamanho_do_texto_final_em_caracteres(r: Resultado):
    # 700 letras + 100 emojis = 800 caracteres (1100 bytes, 900 UTF-16): cabe
    texto = "a" * 700 + "😀" * 100
    for nome, app, cfg in (("app_config", _PADRAO_APP, None), ("sem_a_chave", {"outra": 1}, None),
                           ("falha", None, None)):
        c = instalar(ClienteFake(app=app, config_max=cfg))
        _, envio, _ = publicar_direto(c, texto, foto_nova(c))
        r.check(envio.legenda_tam == 800 and envio.foto == "direta", f"07.{nome}.caracteres",
                f"{envio.legenda_tam} {envio.foto}")
    # o MARKDOWN cru passa de 1024, o texto FINAL não: vai com foto
    final = ("Título ção 😀 " * 75).strip()
    cru = "[" + final + "](https://exemplo.com/" + "a" * 60 + ")"
    r.check(len(final) <= 1024 < len(cru), "07.cenario", f"{len(final)} {len(cru)}")
    c = instalar(ClienteFake())
    _, envio, _ = publicar_direto(c, cru, foto_nova(c, 9))
    r.check(envio.legenda_tam == len(final) and envio.foto == "direta",
            "07.mede_o_texto_final", f"{envio.legenda_tam} {envio.foto}")


# ══════════════════════════════════════════════════════════════════
# 08–12 — FloodWait, novas tentativas e o resultado INCERTO
# ══════════════════════════════════════════════════════════════════
def _uma_identidade(c, tipo="file"):
    ids = [rid for t, rid in c.identidades if t == tipo]
    return bool(ids) and None not in ids and len(set(ids)) == 1


def test_08_floodwait_na_foto_publica_uma_vez(r: Resultado):
    c = instalar(ClienteFake(flood_referencia=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61009)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", "ref"], "08.foto_direta_2x",
            str(c.tentativas_file))
    r.check(_uma_identidade(c), "08.a_mesma_identidade", str(c.identidades))
    r.check(len(c.msgs) == 1 and c.downloads == 0, "08.uma_no_canal_sem_download")
    r.check(campo(envio_ms(cap), "tentativas") == "2" and len(cap.com("[ENVIO_FLOOD]")) == 1,
            "08.medicao", envio_ms(cap))


def test_09_floodwait_no_texto_unico(r: Resultado):
    c = instalar(ClienteFake(flood_texto_em={1}))
    ok, _, _ = publicar(norm(None, texto="Cupom de 10% na loja toda"))
    r.check(ok is True and len(c.msgs) == 1 and len(c.tentativas_texto) == 2, "09.uma_mensagem")
    r.check(_uma_identidade(c, "texto"), "09.a_mesma_identidade", str(c.identidades))


def test_10_timeout_depois_de_aceitar_a_foto_nao_duplica(r: Resultado):
    """A mesma identidade de novo DEVOLVE a mensagem que já entrou
    (documentado): sem procurar no canal, sem plano B, uma mensagem."""
    c = instalar(ClienteFake(incerto_file_apos=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61013)))
    r.check(ok is True and len(c.msgs) == 1, "10.uma_no_canal", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref", "ref"] and _uma_identidade(c)
            and c.downloads == 0, "10.a_mesma_identidade_sem_plano_b",
            f"{c.tentativas_file} downloads={c.downloads}")
    r.check(c.leituras == 0, "10.sem_procurar_no_canal")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == FUMOTOM and g.midia_aceita_get(dest) == "photo:61013",
            "10.registrado_com_a_foto")
    r.check(len(cap.com("[ENVIO_INCERTO]")) == 1, "10.logs")
    r.check(campo(envio_ms(cap), "foto") == "direta" and campo(envio_ms(cap), "midia") == "sim",
            "10.medicao", envio_ms(cap))


def test_11_queda_antes_de_aceitar_a_mesma_identidade_de_novo(r: Resultado):
    c = instalar(ClienteFake(incerto_file_antes=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61014)))
    r.check(ok is True and len(c.msgs) == 1 and c.msgs[0].media, "11.uma_com_foto", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref", "ref"] and c.downloads == 0,
            "11.de_novo_a_direta_nao_o_plano_b", str(c.tentativas_file))
    r.check(_uma_identidade(c), "11.a_mesma_identidade", str(c.identidades))
    r.check(c.leituras == 0, "11.sem_procurar_no_canal")


def test_12_sem_conseguir_ler_o_canal_a_mesma_identidade(r: Resultado):
    # o canal nunca é lido (aqui, nem poderia): a mesma identidade devolve o post
    c = instalar(ClienteFake(incerto_file_apos=1, falha_leitura=True))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61016)))
    r.check(ok is True and len(c.msgs) == 1 and _uma_identidade(c)
            and db_get_post(c.msgs[0].id) is not None, "12.a_mesma_identidade_devolve_o_post",
            f"{c.no_ar} {c.identidades}")
    # e com a anterior em processamento (RANDOM_ID_DUPLICATE) nas 5 tentativas
    c = instalar(ClienteFake(incerto_file_apos=1, falha_leitura=True, em_voo=True))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61031)))
    r.check(len(c.msgs) == 1 and c.tentativas_texto == [] and c.downloads == 0,
            "12.nada_duplicado", f"{c.no_ar} {c.tentativas_file}")
    r.check(len(c.tentativas_file) == 5 and _uma_identidade(c), "12.as_cinco_com_a_mesma_identidade",
            str(c.identidades))
    r.check(c.leituras == 0, "12.sem_ler_o_canal")
    r.check(ok is False and db_get_post(c.msgs[0].id) is None, "12.nao_registra_o_que_nao_achou")
    r.check(any("sem confirmação" in lin for lin in cap.com("[ENVIO_INCERTO]")),
            "12.aviso_final", str(cap.com("[ENVIO_INCERTO]")))
    r.check(campo(envio_ms(cap), "resultado") == "incerto", "12.medicao", envio_ms(cap))


# ══════════════════════════════════════════════════════════════════
# 13–19 — recusas, plano B e o caminho de sempre
# ══════════════════════════════════════════════════════════════════
def test_13_recusa_efetiva_plano_b(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61017)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", 4096], "13.ref_depois_bytes",
            str(c.tentativas_file))
    r.check(c.tentativas_file[1][1] and "Air Fryer" in c.tentativas_file[1][1], "13.bytes_com_legenda")
    r.check(c.downloads == 1 and len(c.msgs) == 1 and c.leituras == 0, "13.sem_procurar_recusa_e_certa")
    ids = [rid for _, rid in c.identidades]
    r.check(len(ids) == 2 and ids[0] != ids[1], "13.plano_b_outra_identidade", str(ids))
    dest = c.msgs[0].id
    r.check(g.midia_aceita_get(dest) == "photo:61017" and db_get_post(dest)["midia_chat"] == FUMOTOM,
            "13.prova_e_midia_chat")
    r.check(campo(envio_ms(cap), "foto") == "baixada", "13.medicao")


def test_14_legenda_recusada_pelo_telegram_so_texto(r: Resultado):
    c = instalar(ClienteFake(legenda_longa=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61018)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "14.so_texto", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0, "14.sem_plano_b")
    r.check(campo(envio_ms(cap), "foto") == "omitida_legenda", "14.medicao")


def test_15_recusada_e_download_falho_so_texto(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1, falha_download=True))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61019)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "15.so_texto")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "", "15.estado")
    r.check(campo(envio_ms(cap), "foto") == "sem_imagem" and campo(envio_ms(cap), "midia") == "nao",
            "15.medicao")


def test_16_bytes_recusados_so_texto_nunca_foto_sem_legenda(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1, recusar_bytes=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61020)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "16.so_texto", str(c.no_ar))
    r.check(all(leg for _, leg in c.tentativas_file), "16.nunca_foto_sem_legenda")
    r.check(len({rid for _, rid in c.identidades}) == 3, "16.tres_passos_tres_identidades")
    r.check(campo(envio_ms(cap), "foto") == "recusada", "16.medicao")


def test_17_midia_que_nao_vai_direto(r: Resultado):
    casos = [
        ("protegida", foto_da_mensagem(ident=61021, noforwards=True)),
        ("pequena", foto_da_mensagem(ident=61022, sizes=[PhotoSize(120), PhotoSize(300)])),
        ("documento", MensagemFonte(MessageMediaDocument(document=types.SimpleNamespace(id=5)))),
        ("vazia", MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty(3)))),
        ("temporaria", foto_da_mensagem(ident=61023, ttl=10)),
    ]
    for nome, fonte in casos:
        c = instalar(ClienteFake())
        ok, _, _ = publicar(norm(fonte, midia_key="doc:5" if nome == "documento" else None))
        r.check(ok is True and "ref" not in [o for o, _ in c.tentativas_file] and c.downloads == 1,
                f"17.{nome}.bytes_quando_cabe", f"{c.tentativas_file} downloads={c.downloads}")
        c = instalar(ClienteFake())
        ok, _, _ = publicar(norm(fonte, texto=longo(1500),
                                 midia_key="doc:5" if nome == "documento" else None))
        r.check(ok is True and c.downloads == 0 and c.tentativas_file == []
                and [k for _, k, _ in c.no_ar] == ["texto"], f"17.{nome}.longo_sem_baixar",
                f"downloads={c.downloads} {c.tentativas_file}")

def test_18_nova_tentativa_do_plano_b_mesma_identidade(r: Resultado):
    # referência recusada; bytes: FloodWait na 1ª → a nova tentativa repete os
    # MESMOS bytes, com a MESMA identidade, sem nova referência nem download
    c = instalar(ClienteFake(recusar_referencia=1))
    estado = {"n": 0}
    orig = c.send_file

    async def send_file(dest, img, **kw):
        if c._o_que(img) != "ref":
            estado["n"] += 1
            if estado["n"] == 1:
                c.tentativas_file.append((c._o_que(img), kw.get("caption")))
                c._identidade("file")
                raise FloodWaitError(0)
        return await orig(dest, img, **kw)
    c.send_file = send_file
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61024)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", 4096, 4096],
            "18.sem_insistir_na_referencia", str(c.tentativas_file))
    ids = [rid for _, rid in c.identidades]
    r.check(len(ids) == 3 and ids[0] != ids[1] and ids[1] == ids[2], "18.bytes_mesma_identidade",
            str(ids))
    r.check(c.downloads == 1 and len(c.msgs) == 1, "18.um_download_uma_mensagem")


def test_19_recusa_depois_de_incerto_nao_troca_de_plano(r: Resultado):
    """A 1ª transmissão ficou INCERTA (a conexão caiu); a 2ª, com a mesma
    identidade, recebe uma recusa (400). A recusa não prova que a 1ª não
    entrou: nada de plano B, nem de texto, com outra identidade."""
    c = instalar(ClienteFake())
    orig = c.send_file

    async def send_file(dest, img, **kw):
        if len(c.tentativas_file) == 0:
            c.incerto_file_antes = 1                 # a 1ª: a conexão cai
        else:
            c.recusar_referencia = 1                 # as seguintes: 400
        return await orig(dest, img, **kw)
    c.send_file = send_file
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61029)))
    r.check(c.downloads == 0 and c.tentativas_texto == []
            and all(o == "ref" for o, _ in c.tentativas_file), "19.sem_plano_b_nem_texto",
            f"{c.tentativas_file} downloads={c.downloads}")
    r.check(_uma_identidade(c), "19.a_mesma_identidade", str(c.identidades))
    r.check(ok is False and c.msgs == [], "19.nada_publicado_nada_duplicado")
    r.check(campo(envio_ms(cap), "resultado") == "incerto", "19.medicao", envio_ms(cap))

# ══════════════════════════════════════════════════════════════════
# 20–23 — edição, troca e substituição inalteradas (e a exceção conhecida)
# ══════════════════════════════════════════════════════════════════
def _post_vivo(dest, ofertas, score, texto, lider, midia_chat):
    db_registrar_post(dest, ofertas, score, texto, "amazon", lider,
                      time.time() + VIDA_OFERTA_S, 0, midia_chat=midia_chat,
                      score_versao=V_CONTEUDO)

def test_20_troca_de_imagem_continua_com_os_bytes(r: Resultado):
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0TROCA1"
    _post_vivo(dest, [oferta], 99, "texto antigo", FADA, "")
    ok, _, _ = publicar(norm(foto_da_mensagem(ident=61025), chat=FADA, oferta=oferta))
    r.check(ok is True and c.downloads == 1, "20.baixou")
    r.check([f for _, f in c.edits if f is not None] == [4096], "20.editou_com_bytes", str(c.edits))
    r.check(c.tentativas_file == [], "20.sem_publicacao_nova")

def test_21_edicao_com_foto_da_fonte_vira_bytes(r: Resultado):
    async def corpo(c):
        dest = novo_id()
        _post_vivo(dest, [f"amazon|B0ED{dest}"], 5, "t", FADA, FADA)
        foto = FotoDaFonte(Photo(70002), lambda: _baixar_fake(c))
        return await saida._editar_inner_no_sem(dest, "texto novo", foto, trocar_midia=True)
    c = instalar(ClienteFake())
    res = cenario(lambda: corpo(c))
    r.check(res.ok and res.midia_aplicada and [f for _, f in c.edits] == [4096], "21.com_bytes",
            str(c.edits))

def test_22_substituicao_segue_o_caminho_de_bytes_de_sempre(r: Resultado):
    async def corpo(c, texto):
        return await saida._enviar_msg_no_sem(texto, io.BytesIO(b"y" * 2048), destino="x")
    c = instalar(ClienteFake())
    cenario(lambda: corpo(c, "curto"))
    r.check(c.tentativas_file == [(2048, "curto")], "22.curto_com_legenda", str(c.tentativas_file))
    c = instalar(ClienteFake())
    t = "y" * 1500
    cenario(lambda: corpo(c, t))
    r.check(c.tentativas_file == [(2048, None)] and [x[0] for x in c.tentativas_texto] == [t],
            "22.longo_como_sempre", f"{c.tentativas_file} {len(c.tentativas_texto)}")
    r.check(c.chamadas == [], "22.nao_consulta_limite")
    r.check(c.identidades and all(rid is None for _, rid in c.identidades), "22.sem_identidade",
            str(c.identidades))

def test_23_excecao_conhecida_post_so_texto_recebe_foto_pela_troca_antiga(r: Resultado):
    """DOCUMENTA a regra de troca, INALTERADA nesta frente. O post que nasceu
    SÓ TEXTO (legenda longa demais) fica com midia_chat "" e vira candidato a
    TROCA/post_sem_midia quando outra fonte traz a mesma oferta com foto. O
    Telegram não põe mídia numa mensagem que nasceu texto, então:

      (a) pontuação que não evolui → UPGRADE_MIDIA: a edição com a foto é
          recusada e cai para a edição só do texto; o post segue SEM foto, e a
          origem da mídia NÃO é gravada (midia_chat segue "", o mapa de mídia
          aceita segue vazio). Até o caso 47696 (23/12/2026) a troca gravava
          midia_chat com a fonte nova — o ok veio da edição de texto —, a
          inconsistência que este teste registrava; agora só com prova;
      (b) pontuação que evolui → EVOLUÇÃO com substituição: apaga e reenvia
          pelo caminho de bytes de sempre — com texto longo, foto SEM legenda
          + texto.
    Se esta regra mudar, este teste avisa."""
    texto = longo(1500)
    # (a) — nasce pela publicação nova, só texto
    c = instalar(ClienteFake(recusar_midia_em_texto=True))
    oferta = "amazon|B0EXCECAO"
    ok, _, _ = publicar(norm(foto_da_mensagem(ident=61026), chat=FADA, oferta=oferta, texto=texto))
    primeiro = c.msgs[0].id
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"]
            and db_get_post(primeiro)["midia_chat"] == "", "23.nasceu_so_texto")
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61027), chat=FUMOTOM, oferta=oferta, texto=texto))
    r.check(any("UPGRADE_MIDIA" in lin for lin in cap.linhas), "23a.upgrade_de_midia")
    r.check([f for _, f in c.edits] == [4096, None] and c.deletes == []
            and [k for _, k, _ in c.no_ar] == ["texto"], "23a.foto_recusada_post_segue_texto",
            f"edits={c.edits} deletes={c.deletes}")
    r.check(db_get_post(primeiro)["midia_chat"] == "" and g.midia_aceita_get(primeiro) == "",
            "23a.origem_da_midia_so_com_prova",
            f"midia_chat={db_get_post(primeiro)['midia_chat']!r} "
            f"aceita={g.midia_aceita_get(primeiro)!r}")
    # (b) — pontuação que evolui: a substituição de sempre
    c = instalar(ClienteFake(recusar_midia_em_texto=True))
    oferta = "amazon|B0EXCECAOB"
    post = c._publicar(False, "texto antigo")
    _post_vivo(post.id, [oferta], 0, "texto antigo", FADA, "")
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61028), chat=FUMOTOM, oferta=oferta, texto=texto))
    r.check(any("SUBSTITU" in lin or "REENVIO_OK" in lin for lin in cap.linhas), "23b.substituiu",
            "\n".join(lin for lin in cap.linhas if "TL" in lin or "SUBST" in lin)[:300])
    r.check(c.deletes == [post.id] and c.tentativas_file == [(4096, None)]
            and len(c.tentativas_texto) == 1, "23b.foto_sem_legenda_mais_texto",
            f"deletes={c.deletes} file={c.tentativas_file} texto={len(c.tentativas_texto)}")

# ══════════════════════════════════════════════════════════════════
# 24–28
# ══════════════════════════════════════════════════════════════════

def test_24_foto_referenciavel(r: Resultado):
    comum = foto_da_mensagem(ident=1)
    r.check(foto_referenciavel(comum) is comum.media.photo, "24.comum")
    prog = foto_da_mensagem(sizes=[PhotoStrippedSize(), PhotoSize(320),
                                   PhotoSizeProgressive([3000, 12000, 29948])])
    r.check(foto_referenciavel(prog) is prog.media.photo, "24.progressiva")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSizeProgressive([100, 499])])) is None,
            "24.progressiva_pequena")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(500)])) is not None, "24.500_passa")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(499)])) is None, "24.499_nao")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[])) is not None, "24.sem_tamanho_vai")
    r.check(foto_referenciavel(foto_da_mensagem(noforwards=True)) is None, "24.protegida")
    r.check(foto_referenciavel(foto_da_mensagem(ttl=5)) is None, "24.temporaria")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty()))) is None, "24.vazia")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaDocument(
        document=types.SimpleNamespace(id=1)))) is None, "24.documento")
    r.check(foto_referenciavel(object()) is None and foto_referenciavel(None) is None, "24.qualquer")

def _chamadas_materializar(arv):
    pais = {}
    for no in ast.walk(arv):
        for filho in ast.iter_child_nodes(no):
            pais[filho] = no
    out = []
    for no in ast.walk(arv):
        if isinstance(no, ast.Call) and getattr(no.func, "id", "") == "materializar_imagem":
            ref = any(k.arg == "referencia" and isinstance(k.value, ast.Constant)
                      and k.value.value is True for k in no.keywords)
            p, troca = pais.get(no), False
            while p is not None:
                if isinstance(p, ast.If) and "trocar_midia" in ast.unparse(p.test):
                    troca = True
                p = pais.get(p)
            out.append((no.lineno, ref, troca))
    return out


def _chama(rel, nome, funcao=None):
    arv = ast.parse(ler_fonte(rel))
    if funcao:
        arv = next(n for n in ast.walk(arv)
                   if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == funcao)
    return [n.lineno for n in ast.walk(arv) if isinstance(n, ast.Call)
            and (getattr(n.func, "attr", None) == nome or getattr(n.func, "id", None) == nome)]

def test_25_estrutura(r: Resultado):
    sitios = _chamadas_materializar(ast.parse(ler_fonte("pipeline/publicacao.py")))
    troca = [s for s in sitios if s[2]]
    novos = [s for s in sitios if not s[2]]
    r.check(len(sitios) == 3 and len(troca) == 1 and troca[0][1] is False, "25.portao_A_bytes")
    r.check(len(novos) == 2 and all(s[1] for s in novos), "25.portao_B_direto")
    for rel in ("pipeline/limites_telegram.py", "pipeline/saida.py", "pipeline/publicacao_aplicadores.py",
                "client.py"):
        arv = ast.parse(ler_fonte(rel))
        textos = [n.value for n in ast.walk(arv) if isinstance(n, ast.Constant)
                  and isinstance(n.value, str) and "\n" not in n.value]     # sem docstrings
        atributos = [n.attr for n in ast.walk(arv) if isinstance(n, ast.Attribute)]
        r.check(_chama(rel, "get_me") == [] and "premium" not in atributos
                and not any("premium" in t.lower() for t in textos),
                f"25.{rel}.sem_premium_nem_get_me", str([t for t in textos if "premium" in t.lower()]))
    r.check(_chama("pipeline/saida.py", "download_media") == []
            and _chama("pipeline/saida.py", "preparar_imagem_tg") == [], "25.saida_nao_baixa")
    r.check(_chama("pipeline/saida.py", "_publicar_no_sem", "_enviar_msg") != []
            and _chama("pipeline/saida.py", "_enviar_msg_no_sem", "_enviar_msg") == [],
            "25.publicacao_nova_pela_regra_nova")
    r.check(_chama("pipeline/saida.py", "_enviar_msg_no_sem", "_substituir_inner_no_sem") != [],
            "25.substituicao_pelo_caminho_de_sempre")
    # a publicação nova não lê o canal nem consulta o banco para escolher
    # a mensagem: só a resposta da identidade prova
    for funcao in ("_publicar_no_sem", "_executar_no_sem", "_transmitir_no_sem"):
        r.check(_chama("pipeline/saida.py", "get_messages", funcao) == []
                and _chama("pipeline/saida.py", "iter_messages", funcao) == [],
                f"25.{funcao}_nao_le_o_canal")
    r.check(_chama("pipeline/publicacao_aplicadores.py", "get_messages", "_aplicar_novo_envio") == []
            and _chama("pipeline/publicacao_aplicadores.py", "db_get_post", "_aplicar_novo_envio") == [],
            "25.aplicador_nao_le_canal_nem_banco_para_escolher")
    # a identidade do envio: só na transmissão do passo, nunca no caminho de bytes
    usos = _chama("pipeline/saida.py", "identidade_do_envio")
    r.check(len(usos) == 1 and _chama("pipeline/saida.py", "identidade_do_envio",
                                      "_transmitir_no_sem") == usos, "25.identidade_so_na_transmissao")
    r.check(_chama("pipeline/saida.py", "identidade_do_envio", "_enviar_msg_no_sem") == [],
            "25.bytes_da_troca_sem_identidade")
    # a divisão de texto saiu
    for nome in ("dividir", "cabe_numa_mensagem", "TEXTO_PARTES", "TEXTO_INCOMPLETO"):
        r.check(nome not in ler_fonte("pipeline/saida.py") and nome not in ler_fonte(
            "pipeline/limites_telegram.py").split('"""', 2)[-1], f"25.sem_{nome}")
    imps = set()
    for no in ast.walk(ast.parse(ler_fonte("pipeline/foto_da_fonte.py"))):
        if isinstance(no, ast.Import):
            imps |= {a.name.split(".")[0] for a in no.names}
        elif isinstance(no, ast.ImportFrom):
            imps.add((no.module or "").split(".")[0])
    r.check(imps <= {"__future__", "typing"}, "25.foto_da_fonte_folha", str(imps))


def test_26_foto_da_fonte(r: Resultado):
    chamadas = {"n": 0}

    async def baixar():
        chamadas["n"] += 1
        return None
    f = FotoDaFonte(None, baixar)
    r.check(bool(f) is True and f.foto is None, "26.foto_none_e_verdadeira")
    asyncio.run(f.baixar())
    asyncio.run(f.baixar())
    r.check(chamadas["n"] == 1, "26.baixa_uma_vez")


def test_27_renascer_vai_direto(r: Resultado):
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0RENASCE"
    _post_vivo(dest, [oferta], 10, "texto antigo", FADA, FADA)
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61030), chat=FADA, oferta=oferta,
                               texto="a oferta voltou ao estoque R$ 50"))
    r.check(ok is True and any("RENASCIMENTO" in lin for lin in cap.linhas), "27.foi_renascer")
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0, "27.direto")


def test_28_nenhuma_mensagem_do_canal_e_adotada_sem_a_identidade(r: Resultado):
    """A única prova de que uma mensagem é desta publicação é a resposta do
    Telegram à identidade dela. O canal tem, nossas e de agora, mensagens
    com o MESMO texto: com a foto, só texto, com outra foto e um documento —
    uma delas já registrada como outro post. A publicação incerta (a
    anterior em processamento até o fim) não adota NENHUMA, nem lê o canal;
    a que se confirma é registrada pela mensagem da própria identidade."""
    texto = "Fritadeira Mondial 4L R$ 199,90 oferta relâmpago"

    def canal_com_iguais(c, foto_id):
        iguais = [c._publicar(True, texto, foto_id=foto_id), c._publicar(False, texto),
                  c._publicar(True, texto, foto_id=999)]
        doc = c._publicar(False, texto)
        doc.media = MessageMediaDocument(document=types.SimpleNamespace(id=5))
        iguais.append(doc)
        _post_vivo(iguais[0].id, [f"amazon|B0IGUAL{iguais[0].id}"], 5, "outro post", FADA, FADA)
        return iguais

    async def leitura_proibida(*a, **k):
        raise AssertionError("a publicação leu o canal")
    for img, foto_id in ((lambda c: foto_nova(c, 31)(), 31), (lambda c: None, None)):
        tipo = "foto" if foto_id else "texto"
        c = instalar(ClienteFake(incerto_file_apos=1, em_voo=True))
        c.get_messages = leitura_proibida
        iguais = canal_com_iguais(c, foto_id or 32)
        if foto_id is None:
            c.incerto_texto_apos_em = {1}
        msg, envio, cap = publicar_direto(c, texto, img(c))
        r.check(msg is None and envio.mensagem is None and envio.pendente(),
                f"28.{tipo}.incerta_nada_adotado", f"msg={getattr(msg, 'id', None)}")
        r.check(db_get_post(iguais[0].id)["texto"] == "outro post"
                and all(db_get_post(m.id) is None for m in iguais[1:]), f"28.{tipo}.iguais_intocadas")
    # a que se confirma: o post é a mensagem da identidade, nunca uma das iguais
    c = instalar(ClienteFake(incerto_file_apos=1))
    c.get_messages = leitura_proibida
    iguais = canal_com_iguais(c, 33)
    msg, envio, _ = publicar_direto(c, texto, foto_nova(c, 33))
    r.check(msg is not None and msg.id not in [m.id for m in iguais]
            and c.por_identidade.get(c.identidades[0][1]) is msg, "28.confirmada_pela_identidade")


def test_29_limite_sem_consulta_usa_o_padrao(r: Resultado):
    """_publicar_no_sem sem o limite carregado (EnvioNovo.limite None) usa o
    padrão da documentação — limites_telegram.limite_da_conta(None)."""
    def publica(texto, ident):
        c = instalar(ClienteFake())

        async def corpo():
            envio = saida.EnvioNovo()
            try:
                msg = await saida._publicar_no_sem(texto, foto_nova(c, ident)(), destino="x", envio=envio)
            except Exception as e:                          # noqa: BLE001
                return None, envio, c, f"{type(e).__name__}: {e}"
            return msg, envio, c, ""
        return cenario(corpo)
    msg, envio, c, erro = publica("a" * 1024, 41)
    r.check(msg is not None and envio.foto == "direta" and envio.limite is None, "29.1024_com_foto", erro)
    msg, envio, c, erro = publica("a" * 1025, 42)
    r.check(msg is not None and envio.foto == "omitida_legenda" and c.downloads == 0, "29.1025_so_texto",
            erro)

if __name__ == "__main__":
    sys.exit(rodar(globals(), "FOTO DIRETO + LIMITE DA CONTA COMUM · árvore real"))
