"""
FOTO DIRETO DA FONTE + LIMITES DO TELEGRAM na publicação nova, para a CONTA
COMUM de produção (17–21/12/2026).

O CASO REAL (produção, 17/12/2026 14:32 UTC): a oferta 59384 do Fumotom virou
o post 47442. O bot baixou a foto da fonte — ⏱ [MIDIA_MS] ms=749
bytes=29948 tipo=foto — e subiu os mesmos bytes de novo: ⏱ [ENVIO_MS]
op=publicar ms=399 midia=sim. Em 7 dias: download mediana 125 ms (p99
2,5 s); envio com foto 478 ms × 163 ms sem foto. A versão de 04/2026 (232
linhas) mandava `send_file(destino, event.message.photo, caption=...)`.

A REGRA DO DONO (conta COMUM, 21/12/2026):
  · o limite da legenda é o da conta comum, na unidade de cada fonte:
    caption_length_limit_default (help.getAppConfig, bytes) › caption_length_max
    (help.getConfig, code points) › 1024 (bytes). Nada de Premium;
  · cabe → UMA mensagem: a foto direto da fonte com a legenda, sem baixar;
    recusada de verdade pelo Telegram, o plano B manda os bytes;
  · não cabe → SÓ o texto, sem baixar a imagem (nunca foto sem legenda +
    texto). 1500 caracteres saem só em texto;
  · texto > 4096 caracteres (code points) ou 35.000 bytes → partes, sem
    perder conteúdo nem formatação, e parte aceita nunca sai de novo;
  · RECUSA × INCERTO: só o erro que o Telegram respondeu (RPCError) prova que
    nada saiu; queda/prazo = incerto → confere no canal antes de reenviar;
  · midia=/midia_chat/prova pela mídia PUBLICADA.

A fronteira fakeada é o Telethon: o cliente (config, envio, leitura do
canal, download) e o parser de markdown (o real é exercitado em
tests/test_limites_telegram.py).

  01  REPRODUÇÃO: legenda curta → a foto da fonte direto, com a legenda; ZERO
      download; ⏱ [ENVIO_MS] foto=direta legenda_max=1024 bytes
  02  1024 caracteres → foto e legenda; 1025 → só texto (sem baixar); a
      unidade é a da fonte (app config: bytes; config: code points; 1024)
  03  1500 caracteres → SÓ texto, sem download; midia=nao, midia_chat "" e
      sem prova; foto=omitida_legenda
  04  só a chave de Premium no app config → ignorada; nunca get_me
  05  texto até 4096 caracteres (inclusive 4096 emojis) → UMA mensagem
  06  texto acima de 4096 → partes com a formatação, nada some, nada
      duplica; o post é a 1ª parte; prévia só na 1ª
  07  bandeiras, keycaps e emojis compostos nos pontos de corte
  08  acentos/emojis: o tamanho é o do texto FINAL na unidade da fonte
  09  FloodWait na foto → espera e publica UMA vez, sem baixar
  10  FloodWait no texto único → UMA mensagem
  11  FloodWait no meio das partes → a parte aceita não sai de novo
  12  parte recusada nas 3 tentativas → TEXTO_INCOMPLETO, post pela 1ª
  13  TIMEOUT DEPOIS de o Telegram aceitar a foto → confere, acha, NÃO
      reenvia, sem plano B; post registrado com a foto
  14  queda ANTES de aceitar a foto → confere, não acha, manda de novo a foto
      direto (não o plano B) — uma mensagem
  15  timeout depois de aceitar a 2ª parte do texto → confere, segue da 3ª
  16  sem conseguir conferir → NÃO reenvia (nada duplicado) e avisa
  17  recusa efetiva da foto (RPC) → plano B: baixa uma vez, bytes + legenda
  18  o Telegram recusa a LEGENDA (MEDIA_CAPTION_TOO_LONG) → só texto, sem
      plano B e sem download
  19  recusada e download falho → só texto (sem_imagem)
  20  bytes também recusados → só texto (recusada); nunca foto sem legenda
  21  mídia que não vai direto (protegida, pequena, documento, vazia,
      temporária): bytes quando cabe; texto longo → só texto, SEM baixar
  22  nova tentativa: não baixa de novo nem insiste na referência recusada
  23  TROCA de imagem (Portão A) → continua baixando e editando com bytes
  24  edição que receba uma FotoDaFonte → vira os bytes do plano B
  25  SUBSTITUIÇÃO (troca) → o caminho de bytes de sempre, inalterado
  26  EXCEÇÃO CONHECIDA (inalterada, documentada): post que nasceu só texto
      recebe a foto depois pelo fluxo antigo de troca — com texto longo, a
      substituição de sempre sai foto sem legenda + texto
  27  foto_referenciavel
  28  ESTRUTURA (nada de Premium nem get_me; Portões; caminhos)
  29  FotoDaFonte: sempre verdadeira, baixa uma vez, aceita foto None
  30  RENASCER (publicação nova) → foto direto
  31  a conferência não confunde mensagem antiga, só texto ou de outro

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
class ChatForwardsRestrictedError(RPCError):
    """O Telegram recusa reaproveitar a mídia (ex.: conteúdo protegido)."""


class MediaCaptionTooLongError(RPCError):
    """O Telegram diz que a legenda passa do limite."""


class PhotoInvalidError(RPCError):
    """O Telegram recusa a foto (bytes)."""


class MessageTooLongError(RPCError):
    """O Telegram recusa o texto."""


class MediaNewInvalidError(RPCError):
    """O Telegram não deixa pôr mídia numa mensagem que nasceu só texto."""


class MsgFake:
    def __init__(self, ident, com_midia, message=""):
        self.id = ident
        self.message = message
        self.media = (MessageMediaPhoto(photo=types.SimpleNamespace(id=777))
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
                 recusar_midia_em_texto=False):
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

    async def get_messages(self, dest, limit=None, ids=None):
        self.leituras += 1
        if self.falha_leitura:
            raise ConnectionError("sem leitura")
        return list(reversed(self.msgs))[:limit]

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

    def _publicar(self, com_midia, texto):
        m = MsgFake(next(_IDS), com_midia, texto)
        self.msgs.append(m)
        return m

    async def send_file(self, dest, img, caption=None, parse_mode=None, force_document=False):
        o_que = self._o_que(img)
        self.tentativas_file.append((o_que, caption))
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
        m = self._publicar(True, plano)
        if self.incerto_file_apos:
            self.incerto_file_apos -= 1
            raise asyncio.TimeoutError()
        return m

    async def send_message(self, dest, texto, parse_mode=None, link_preview=None,
                           formatting_entities=None):
        self.tentativas_texto.append((texto, parse_mode, link_preview, formatting_entities))
        n = len(self.tentativas_texto)
        if n in self.flood_texto_em:
            raise FloodWaitError(0)
        if n in self.recusar_texto_em:
            raise MessageTooLongError("MESSAGE_TOO_LONG")
        plano = _md_parse(texto)[0] if parse_mode == "md" else texto
        m = self._publicar(False, plano)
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
# 01–08 — o limite da conta comum e o texto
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
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, "01.midia_chat")
    r.check(g.midia_aceita_get(dest) == "photo:59384", "01.prova_de_midia")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "sim" and campo(env, "foto") == "direta"
            and campo(env, "legenda_max") == "1024" and campo(env, "legenda_unidade") == "bytes_utf8"
            and campo(env, "partes") == "0", "01.medicao", env)
    r.check(cap.com("🧾 [LIMITE_LEGENDA]") == ["🧾 [LIMITE_LEGENDA] limite=1024 unidade=bytes_utf8 "
                                               "fonte=app_config"], "01.limite", str(cap.com("🧾")))
    r.check("get_me" not in c.chamadas and c.chamadas == ["GetAppConfigRequest"],
            "01.so_o_app_config", str(c.chamadas))


def test_02_1024_vai_com_foto_1025_so_texto(r: Resultado):
    for nome, app, cfg in (("app_config", _PADRAO_APP, None), ("config", None, 1024),
                           ("padrao", None, None)):
        c = instalar(ClienteFake(app=app, config_max=cfg))
        _, envio, _ = publicar_direto(c, "a" * 1024, foto_nova(c))
        r.check(envio.foto == "direta" and len(c.msgs) == 1 and c.msgs[0].media,
                f"02.{nome}.1024_foto_e_legenda", f"{envio.foto} {c.no_ar[:1]}")
        c = instalar(ClienteFake(app=app, config_max=cfg))
        _, envio, _ = publicar_direto(c, "a" * 1025, foto_nova(c))
        r.check(envio.foto == "omitida_legenda" and c.tentativas_file == []
                and [k for _, k, _ in c.no_ar] == ["texto"] and c.downloads == 0,
                f"02.{nome}.1025_so_texto_sem_baixar", f"{envio.foto} {c.tentativas_file} {c.downloads}")
    # a unidade é a da FONTE: app config em bytes (512 "ç" = 1024 bytes cabe;
    # 513 não); config em code points (1024 "ç" cabe; 1025 não); 1024 em bytes
    casos = [("app_config", _PADRAO_APP, None, 512, True), ("app_config", _PADRAO_APP, None, 513, False),
             ("config", None, 1024, 1024, True), ("config", None, 1024, 1025, False),
             ("padrao", None, None, 512, True), ("padrao", None, None, 513, False)]
    for nome, app, cfg, k, vai in casos:
        c = instalar(ClienteFake(app=app, config_max=cfg))
        _, envio, _ = publicar_direto(c, "ç" * k, foto_nova(c))
        r.check((envio.foto == "direta") is vai, f"02.{nome}.{k}_cedilhas",
                f"{envio.foto} limite={envio.limite}")


def test_03_1500_caracteres_so_texto(r: Resultado):
    c = instalar(ClienteFake())
    n = norm(foto_da_mensagem(ident=61003), texto=longo(1500))
    ok, cap, texto = publicar(n)
    r.check(ok is True, "03.publicou")
    r.check(len(_md_parse(texto)[0]) > 1024, "03.texto_final_passa_de_1024")
    r.check(c.tentativas_file == [] and c.downloads == 0, "03.sem_foto_e_sem_download",
            f"{c.tentativas_file} downloads={c.downloads}")
    r.check([k for _, k, _ in c.no_ar] == ["texto"], "03.uma_mensagem_de_texto", str(c.no_ar)[:120])
    r.check(c.tentativas_texto[0][1] == "md" and c.tentativas_texto[0][3] is None,
            "03.envio_de_sempre")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "",
            "03.sem_midia_no_estado")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "nao" and campo(env, "foto") == "omitida_legenda"
            and campo(env, "legenda_max") == "1024" and int(campo(env, "legenda")) > 1024
            and campo(env, "partes") == "1", "03.medicao", env)
    r.check(len(cap.com("[FOTO_OMITIDA_LEGENDA]")) == 1, "03.aviso")


def test_04_nada_de_premium(r: Resultado):
    c = instalar(ClienteFake(app={"caption_length_limit_premium": 4096}, config_max=1024))
    _, envio, cap = publicar_direto(c, "a" * 1500, foto_nova(c))
    r.check(envio.limite == (1024, "codepoints", "config") and envio.foto == "omitida_legenda",
            "04.chave_premium_ignorada", f"{envio.limite} {envio.foto}")
    r.check("get_me" not in c.chamadas, "04.nunca_get_me", str(c.chamadas))


def test_05_texto_ate_4096_caracteres_uma_mensagem(r: Resultado):
    for nome, texto in (("ascii", "x" * 4096), ("emojis", "😀" * 4096), ("cedilhas", "ç" * 4096)):
        c = instalar(ClienteFake())
        msg, envio, _ = publicar_direto(c, texto, None)
        r.check(c.tentativas_texto == [(texto, "md", True, None)] and envio.aceitas == 1,
                f"05.{nome}.uma_mensagem", str([(len(t), p) for t, p, *_ in c.tentativas_texto]))
    r.check(c.chamadas == [], "05.sem_consulta_sem_imagem")


def test_06_texto_acima_de_4096_dividido_sem_perda_nem_duplicata(r: Resultado):
    linhas = [f"**Oferta {i} ção** preço R$ {i},90 cupom `CUPOM{i}` 😀 https://leoind.com.br/c{i}"
              for i in range(90)]
    texto = "\n".join(linhas)
    c = instalar(ClienteFake())
    with Captura("SISTEMA", "ENVIO") as cap:
        n = norm(None, texto=texto)
        out = {}

        async def corpo():
            montada = await montar(n)
            out["texto"] = montada.texto
            return await enviar(montada, n, enr=derivar(n), is_edit=False)
        ok = cenario(corpo)
    plano_post, ents_post = _md_parse(out["texto"])
    r.check(len(plano_post) > 4096, "06.passa_de_4096", str(len(plano_post)))
    partes = c.tentativas_texto
    r.check(ok is True and len(partes) >= 2, "06.dividiu", str(len(partes)))
    r.check(all(len(t) <= 4096 and len(t.encode()) <= 35000 for t, *_ in partes),
            "06.cada_parte_no_limite", str([len(t) for t, *_ in partes]))
    r.check(all(p is None and e is not None for _, p, _, e in partes), "06.formatacao_por_entidades")
    r.check([lp for _, _, lp, _ in partes] == [True] + [False] * (len(partes) - 1), "06.previa_so_na_1a")
    r.check(len({t for t, *_ in partes}) == len(partes) == len(c.msgs), "06.nada_duplicado")
    r.check("".join("".join(t.split()) for t, *_ in partes) == "".join(plano_post.split()),
            "06.nada_some")

    def marcados(pares):
        out = []
        for t, ents_ in pares:
            b = t.encode("utf-16-le")
            for e in ents_:
                out.append((type(e).__name__,
                            b[e.offset * 2:(e.offset + e.length) * 2].decode("utf-16-le")))
        return out
    r.check(marcados([(t, e) for t, _, _, e in partes]) == marcados([(plano_post, ents_post)]),
            "06.formatacao_preservada")
    r.check(all(0 <= e.offset and e.offset + e.length <= U(t) for t, _, _, es in partes for e in es),
            "06.entidades_em_utf16_dentro_da_parte")
    dest = c.msgs[0].id
    r.check(db_get_post(dest) is not None, "06.post_e_a_1a_parte")
    env = envio_ms(cap)
    r.check(campo(env, "partes") == str(len(partes)) and campo(env, "midia") == "nao", "06.medicao", env)
    r.check(cap.com("[TEXTO_PARTES]") == [f"✂️ [TEXTO_PARTES] dest={dest} partes={[m.id for m in c.msgs]}"],
            "06.partes_rastreaveis", str(cap.com("[TEXTO_PARTES]")))


def test_07_bandeiras_e_emojis_compostos_no_corte(r: Resultado):
    casos = [("bandeiras", "🇧🇷", 2500), ("keycaps", "1\ufe0f\u20e3", 1500),
             ("familia", "👨\u200d👩\u200d👧", 900), ("tom_de_pele", "👍🏽", 2100)]
    for nome, seq, k in casos:
        texto = "x" + seq * k                 # sem espaço: o corte é entre caracteres
        c = instalar(ClienteFake())
        _, envio, _ = publicar_direto(c, texto, None)
        partes = [t for t, *_ in c.tentativas_texto]
        corpo = [p[1:] if i == 0 else p for i, p in enumerate(partes)]
        r.check(len(partes) >= 2 and "".join(partes) == texto, f"07.{nome}.nada_some",
                str([len(p) for p in partes]))
        r.check(all(cp == seq * (len(cp) // len(seq)) for cp in corpo), f"07.{nome}.inteiros",
                str([(repr(cp[:3]), repr(cp[-3:])) for cp in corpo])[:160])


def test_08_tamanho_do_texto_final_na_unidade_da_fonte(r: Resultado):
    # 700 letras + 100 emojis = 800 caracteres e 1100 bytes: app config
    # (bytes) → só texto; config (code points) → foto e legenda
    texto = "a" * 700 + "😀" * 100
    c = instalar(ClienteFake())
    _, envio, _ = publicar_direto(c, texto, foto_nova(c))
    r.check(envio.legenda_tam == 1100 and envio.foto == "omitida_legenda", "08.bytes",
            f"{envio.legenda_tam} {envio.foto}")
    c = instalar(ClienteFake(app=None, config_max=1024))
    _, envio, _ = publicar_direto(c, texto, foto_nova(c))
    r.check(envio.legenda_tam == 800 and envio.foto == "direta", "08.codepoints",
            f"{envio.legenda_tam} {envio.foto}")
    # o MARKDOWN cru passa de 1024, o texto FINAL não: vai com foto
    final = ("Título ção 😀 " * 52).strip()
    cru = "[" + final + "](https://exemplo.com/" + "a" * 60 + ")"
    r.check(len(final.encode()) <= 1024 < len(cru.encode()), "08.cenario")
    c = instalar(ClienteFake())
    _, envio, _ = publicar_direto(c, cru, foto_nova(c, 9))
    r.check(envio.legenda_tam == len(final.encode()) and envio.foto == "direta",
            "08.mede_o_texto_final", f"{envio.legenda_tam} {envio.foto}")


# ══════════════════════════════════════════════════════════════════
# 09–16 — FloodWait, novas tentativas e o resultado INCERTO
# ══════════════════════════════════════════════════════════════════
def test_09_floodwait_na_foto_publica_uma_vez(r: Resultado):
    c = instalar(ClienteFake(flood_referencia=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61009)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", "ref"], "09.foto_direta_2x",
            str(c.tentativas_file))
    r.check(len(c.msgs) == 1 and c.downloads == 0, "09.uma_no_canal_sem_download")
    r.check(campo(envio_ms(cap), "tentativas") == "2", "09.medicao")


def test_10_floodwait_no_texto_unico(r: Resultado):
    c = instalar(ClienteFake(flood_texto_em={1}))
    ok, _, _ = publicar(norm(None, texto="Cupom de 10% na loja toda"))
    r.check(ok is True and len(c.msgs) == 1 and len(c.tentativas_texto) == 2, "10.uma_mensagem")


def test_11_floodwait_no_meio_das_partes_nao_reenvia(r: Resultado):
    texto = "\n".join(f"Linha {i} " + "z" * 80 for i in range(120))   # ~10.900 caracteres
    c = instalar(ClienteFake(flood_texto_em={2}))
    ok, _, final = publicar(norm(None, texto=texto))
    no_ar = [t for _, _, t in c.no_ar]
    r.check(ok is True and len(no_ar) >= 3 and len(set(no_ar)) == len(no_ar), "11.sem_duplicata")
    r.check(len(c.tentativas_texto) == len(no_ar) + 1, "11.so_a_do_flood_repetiu")
    r.check("".join("".join(t.split()) for t in no_ar) == "".join(_md_parse(final)[0].split()),
            "11.tudo_na_ordem")


def test_12_parte_recusada_registra_pela_1a(r: Resultado):
    texto = "\n".join(f"Item {i} " + "w" * 80 for i in range(120))
    c = instalar(ClienteFake(recusar_texto_em={2, 3, 4}))
    ok, cap, _ = publicar(norm(None, texto=texto))
    r.check(len(c.msgs) == 1 and ok is True and db_get_post(c.msgs[0].id) is not None,
            "12.post_pela_1a")
    inc = cap.com("[TEXTO_INCOMPLETO]")
    r.check(len(inc) == 1 and "partes=1/" in inc[0], "12.aviso", str(inc))


def test_13_timeout_depois_de_aceitar_a_foto_nao_duplica(r: Resultado):
    c = instalar(ClienteFake(incerto_file_apos=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61013)))
    r.check(ok is True and len(c.msgs) == 1, "13.uma_no_canal", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0,
            "13.nem_reenvio_nem_plano_b", f"{c.tentativas_file} downloads={c.downloads}")
    r.check(c.leituras == 1, "13.conferiu_no_canal")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == FUMOTOM and g.midia_aceita_get(dest) == "photo:61013",
            "13.registrado_com_a_foto")
    r.check(len(cap.com("[ENVIO_INCERTO]")) == 1 and len(cap.com("[ENVIO_CONFERIDO]")) == 1
            and "saiu" in cap.com("[ENVIO_CONFERIDO]")[0], "13.logs")
    r.check(campo(envio_ms(cap), "foto") == "direta" and campo(envio_ms(cap), "midia") == "sim",
            "13.medicao", envio_ms(cap))


def test_14_queda_antes_de_aceitar_manda_a_foto_direta_de_novo(r: Resultado):
    c = instalar(ClienteFake(incerto_file_antes=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61014)))
    r.check(ok is True and len(c.msgs) == 1 and c.msgs[0].media, "14.uma_com_foto", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref", "ref"] and c.downloads == 0,
            "14.de_novo_a_direta_nao_o_plano_b", str(c.tentativas_file))
    r.check("não saiu" in " ".join(cap.com("[ENVIO_CONFERIDO]")), "14.conferiu_nao_saiu")


def test_15_timeout_depois_de_aceitar_a_2a_parte(r: Resultado):
    texto = "\n".join(f"Parte {i} " + "q" * 80 for i in range(120))
    c = instalar(ClienteFake(incerto_texto_apos_em={2}))
    ok, _, final = publicar(norm(None, texto=texto))
    no_ar = [t for _, _, t in c.no_ar]
    r.check(ok is True and len(set(no_ar)) == len(no_ar) == len(c.tentativas_texto),
            "15.nenhuma_parte_repetida", f"{len(no_ar)} no ar, {len(c.tentativas_texto)} envios")
    r.check("".join("".join(t.split()) for t in no_ar) == "".join(_md_parse(final)[0].split()),
            "15.tudo_na_ordem")


def test_16_sem_conferir_nao_reenvia(r: Resultado):
    c = instalar(ClienteFake(incerto_file_apos=1, falha_leitura=True))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61016)))
    r.check(len(c.msgs) == 1 and [o for o, _ in c.tentativas_file] == ["ref"]
            and c.tentativas_texto == [] and c.downloads == 0, "16.nada_duplicado",
            f"{c.no_ar} {c.tentativas_file}")
    r.check(ok is False and db_get_post(c.msgs[0].id) is None, "16.nao_registra_o_que_nao_conferiu")
    r.check(any("não deu para conferir em" in lin for lin in cap.com("[ENVIO_INCERTO]")),
            "16.aviso_final", str(cap.com("[ENVIO_INCERTO]")))


# ══════════════════════════════════════════════════════════════════
# 17–22 — recusas, plano B e o caminho de sempre
# ══════════════════════════════════════════════════════════════════
def test_17_recusa_efetiva_plano_b(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61017)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", 4096], "17.ref_depois_bytes",
            str(c.tentativas_file))
    r.check(c.tentativas_file[1][1] and "Air Fryer" in c.tentativas_file[1][1], "17.bytes_com_legenda")
    r.check(c.downloads == 1 and len(c.msgs) == 1 and c.leituras == 0, "17.sem_conferir_recusa_e_certa")
    dest = c.msgs[0].id
    r.check(g.midia_aceita_get(dest) == "photo:61017" and db_get_post(dest)["midia_chat"] == FUMOTOM,
            "17.prova_e_midia_chat")
    r.check(campo(envio_ms(cap), "foto") == "baixada", "17.medicao")


def test_18_legenda_recusada_pelo_telegram_so_texto(r: Resultado):
    c = instalar(ClienteFake(legenda_longa=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61018)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "18.so_texto", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0, "18.sem_plano_b")
    r.check(campo(envio_ms(cap), "foto") == "omitida_legenda", "18.medicao")


def test_19_recusada_e_download_falho_so_texto(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1, falha_download=True))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61019)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "19.so_texto")
    dest = c.msgs[0].id
    r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "", "19.estado")
    r.check(campo(envio_ms(cap), "foto") == "sem_imagem" and campo(envio_ms(cap), "midia") == "nao",
            "19.medicao")


def test_20_bytes_recusados_so_texto_nunca_foto_sem_legenda(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1, recusar_bytes=1))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61020)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "20.so_texto", str(c.no_ar))
    r.check(all(leg for _, leg in c.tentativas_file), "20.nunca_foto_sem_legenda")
    r.check(campo(envio_ms(cap), "foto") == "recusada", "20.medicao")


def test_21_midia_que_nao_vai_direto(r: Resultado):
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
                f"21.{nome}.bytes_quando_cabe", f"{c.tentativas_file} downloads={c.downloads}")
        c = instalar(ClienteFake())
        ok, _, _ = publicar(norm(fonte, texto=longo(1500),
                                 midia_key="doc:5" if nome == "documento" else None))
        r.check(ok is True and c.downloads == 0 and c.tentativas_file == []
                and [k for _, k, _ in c.no_ar] == ["texto"], f"21.{nome}.longo_sem_baixar",
                f"downloads={c.downloads} {c.tentativas_file}")


def test_22_nova_tentativa_nao_insiste_nem_rebaixa(r: Resultado):
    # referência recusada; bytes: FloodWait na 1ª → a nova tentativa vai aos
    # bytes já baixados, sem nova referência
    c = instalar(ClienteFake(recusar_referencia=1))
    estado = {"n": 0}
    orig = c.send_file

    async def send_file(dest, img, **kw):
        if c._o_que(img) != "ref":
            estado["n"] += 1
            if estado["n"] == 1:
                c.tentativas_file.append((c._o_que(img), kw.get("caption")))
                raise FloodWaitError(0)
        return await orig(dest, img, **kw)
    c.send_file = send_file
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61024)))
    r.check(ok is True and [o for o, _ in c.tentativas_file] == ["ref", 4096, 4096],
            "22.sem_insistir_na_referencia", str(c.tentativas_file))
    r.check(c.downloads == 1 and len(c.msgs) == 1, "22.um_download_uma_mensagem")


# ══════════════════════════════════════════════════════════════════
# 23–26 — edição, troca e substituição inalteradas (e a exceção conhecida)
# ══════════════════════════════════════════════════════════════════
def _post_vivo(dest, ofertas, score, texto, lider, midia_chat):
    db_registrar_post(dest, ofertas, score, texto, "amazon", lider,
                      time.time() + VIDA_OFERTA_S, 0, midia_chat=midia_chat,
                      score_versao=V_CONTEUDO)


def test_23_troca_de_imagem_continua_com_os_bytes(r: Resultado):
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0TROCA1"
    _post_vivo(dest, [oferta], 99, "texto antigo", FADA, "")
    ok, _, _ = publicar(norm(foto_da_mensagem(ident=61025), chat=FADA, oferta=oferta))
    r.check(ok is True and c.downloads == 1, "23.baixou")
    r.check([f for _, f in c.edits if f is not None] == [4096], "23.editou_com_bytes", str(c.edits))
    r.check(c.tentativas_file == [], "23.sem_publicacao_nova")


def test_24_edicao_com_foto_da_fonte_vira_bytes(r: Resultado):
    async def corpo(c):
        dest = novo_id()
        _post_vivo(dest, [f"amazon|B0ED{dest}"], 5, "t", FADA, FADA)
        foto = FotoDaFonte(Photo(70002), lambda: _baixar_fake(c))
        return await saida._editar_inner_no_sem(dest, "texto novo", foto, trocar_midia=True)
    c = instalar(ClienteFake())
    res = cenario(lambda: corpo(c))
    r.check(res.ok and res.midia_aplicada and [f for _, f in c.edits] == [4096], "24.com_bytes",
            str(c.edits))


def test_25_substituicao_segue_o_caminho_de_bytes_de_sempre(r: Resultado):
    async def corpo(c, texto):
        return await saida._enviar_msg_no_sem(texto, io.BytesIO(b"y" * 2048), destino="x")
    c = instalar(ClienteFake())
    cenario(lambda: corpo(c, "curto"))
    r.check(c.tentativas_file == [(2048, "curto")], "25.curto_com_legenda", str(c.tentativas_file))
    c = instalar(ClienteFake())
    t = "y" * 1500
    cenario(lambda: corpo(c, t))
    r.check(c.tentativas_file == [(2048, None)] and [x[0] for x in c.tentativas_texto] == [t],
            "25.longo_como_sempre", f"{c.tentativas_file} {len(c.tentativas_texto)}")
    r.check(c.chamadas == [], "25.nao_consulta_limite")


def test_26_excecao_conhecida_post_so_texto_recebe_foto_pela_troca_antiga(r: Resultado):
    """DOCUMENTA a regra de troca, INALTERADA nesta frente. O post que nasceu
    SÓ TEXTO (legenda longa demais) fica com midia_chat "" e vira candidato a
    TROCA/post_sem_midia quando outra fonte traz a mesma oferta com foto. O
    Telegram não põe mídia numa mensagem que nasceu texto, então:

      (a) pontuação que não evolui → UPGRADE_MIDIA: a edição com a foto é
          recusada e cai para a edição só do texto; o post segue SEM foto, mas
          a troca grava midia_chat com a fonte nova (o ok veio da edição de
          texto) — inconsistência JÁ EXISTENTE na troca, registrada aqui;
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
            and db_get_post(primeiro)["midia_chat"] == "", "26.nasceu_so_texto")
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61027), chat=FUMOTOM, oferta=oferta, texto=texto))
    r.check(any("UPGRADE_MIDIA" in lin for lin in cap.linhas), "26a.upgrade_de_midia")
    r.check([f for _, f in c.edits] == [4096, None] and c.deletes == []
            and [k for _, k, _ in c.no_ar] == ["texto"], "26a.foto_recusada_post_segue_texto",
            f"edits={c.edits} deletes={c.deletes}")
    r.check(db_get_post(primeiro)["midia_chat"] == FUMOTOM and g.midia_aceita_get(primeiro) == "",
            "26a.midia_chat_gravado_sem_a_midia_ja_existente")
    # (b) — pontuação que evolui: a substituição de sempre
    c = instalar(ClienteFake(recusar_midia_em_texto=True))
    oferta = "amazon|B0EXCECAOB"
    post = c._publicar(False, "texto antigo")
    _post_vivo(post.id, [oferta], 0, "texto antigo", FADA, "")
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61028), chat=FUMOTOM, oferta=oferta, texto=texto))
    r.check(any("SUBSTITU" in lin or "REENVIO_OK" in lin for lin in cap.linhas), "26b.substituiu",
            "\n".join(lin for lin in cap.linhas if "TL" in lin or "SUBST" in lin)[:300])
    r.check(c.deletes == [post.id] and c.tentativas_file == [(4096, None)]
            and len(c.tentativas_texto) == 1, "26b.foto_sem_legenda_mais_texto",
            f"deletes={c.deletes} file={c.tentativas_file} texto={len(c.tentativas_texto)}")


# ══════════════════════════════════════════════════════════════════
# 27–30
# ══════════════════════════════════════════════════════════════════
def test_27_foto_referenciavel(r: Resultado):
    comum = foto_da_mensagem(ident=1)
    r.check(foto_referenciavel(comum) is comum.media.photo, "27.comum")
    prog = foto_da_mensagem(sizes=[PhotoStrippedSize(), PhotoSize(320),
                                   PhotoSizeProgressive([3000, 12000, 29948])])
    r.check(foto_referenciavel(prog) is prog.media.photo, "27.progressiva")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSizeProgressive([100, 499])])) is None,
            "27.progressiva_pequena")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(500)])) is not None, "27.500_passa")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(499)])) is None, "27.499_nao")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[])) is not None, "27.sem_tamanho_vai")
    r.check(foto_referenciavel(foto_da_mensagem(noforwards=True)) is None, "27.protegida")
    r.check(foto_referenciavel(foto_da_mensagem(ttl=5)) is None, "27.temporaria")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty()))) is None, "27.vazia")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaDocument(
        document=types.SimpleNamespace(id=1)))) is None, "27.documento")
    r.check(foto_referenciavel(object()) is None and foto_referenciavel(None) is None, "27.qualquer")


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


def test_28_estrutura(r: Resultado):
    sitios = _chamadas_materializar(ast.parse(ler_fonte("pipeline/publicacao.py")))
    troca = [s for s in sitios if s[2]]
    novos = [s for s in sitios if not s[2]]
    r.check(len(sitios) == 3 and len(troca) == 1 and troca[0][1] is False, "28.portao_A_bytes")
    r.check(len(novos) == 2 and all(s[1] for s in novos), "28.portao_B_direto")
    for rel in ("pipeline/limites_telegram.py", "pipeline/saida.py", "pipeline/publicacao_aplicadores.py"):
        arv = ast.parse(ler_fonte(rel))
        textos = [n.value for n in ast.walk(arv) if isinstance(n, ast.Constant)
                  and isinstance(n.value, str) and "\n" not in n.value]     # sem docstrings
        atributos = [n.attr for n in ast.walk(arv) if isinstance(n, ast.Attribute)]
        r.check(_chama(rel, "get_me") == [] and "premium" not in atributos
                and not any("premium" in t.lower() for t in textos),
                f"28.{rel}.sem_premium_nem_get_me", str([t for t in textos if "premium" in t.lower()]))
    r.check(_chama("pipeline/saida.py", "download_media") == []
            and _chama("pipeline/saida.py", "preparar_imagem_tg") == [], "28.saida_nao_baixa")
    r.check(_chama("pipeline/saida.py", "_publicar_no_sem", "_enviar_msg") != []
            and _chama("pipeline/saida.py", "_enviar_msg_no_sem", "_enviar_msg") == [],
            "28.publicacao_nova_pela_regra_nova")
    r.check(_chama("pipeline/saida.py", "_enviar_msg_no_sem", "_substituir_inner_no_sem") != [],
            "28.substituicao_pelo_caminho_de_sempre")
    imps = set()
    for no in ast.walk(ast.parse(ler_fonte("pipeline/foto_da_fonte.py"))):
        if isinstance(no, ast.Import):
            imps |= {a.name.split(".")[0] for a in no.names}
        elif isinstance(no, ast.ImportFrom):
            imps.add((no.module or "").split(".")[0])
    r.check(imps <= {"__future__", "typing"}, "28.foto_da_fonte_folha", str(imps))


def test_29_foto_da_fonte(r: Resultado):
    chamadas = {"n": 0}

    async def baixar():
        chamadas["n"] += 1
        return None
    f = FotoDaFonte(None, baixar)
    r.check(bool(f) is True and f.foto is None, "29.foto_none_e_verdadeira")
    asyncio.run(f.baixar())
    asyncio.run(f.baixar())
    r.check(chamadas["n"] == 1, "29.baixa_uma_vez")


def test_30_renascer_vai_direto(r: Resultado):
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0RENASCE"
    _post_vivo(dest, [oferta], 10, "texto antigo", FADA, FADA)
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61030), chat=FADA, oferta=oferta,
                               texto="a oferta voltou ao estoque R$ 50"))
    r.check(ok is True and any("RENASCIMENTO" in lin for lin in cap.linhas), "30.foi_renascer")
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0, "30.direto")


def test_31_conferencia_nao_confunde_mensagem_antiga_nem_so_texto(r: Resultado):
    """A conferência só aceita a mensagem DESTA tentativa: o mesmo texto
    final, COM foto quando o envio era de foto, e desta janela de tempo."""
    from datetime import timedelta
    texto = "Fritadeira Mondial 4L R$ 199,90 oferta relâmpago"
    # (a) a MESMA legenda, com foto, de 10 minutos atrás
    c = instalar(ClienteFake(incerto_file_antes=1))
    velha = c._publicar(True, texto)
    velha.date = datetime.now(timezone.utc) - timedelta(minutes=10)
    msg, envio, _ = publicar_direto(c, texto, foto_nova(c, 31))
    r.check(msg is not None and msg.id != velha.id and len(c.msgs) == 2 and envio.foto == "direta",
            "31a.antiga_nao_e_a_nossa", f"msg={getattr(msg, 'id', None)} velha={velha.id} {c.no_ar}")
    # (b) o MESMO texto, agora, mas SEM foto: não é a foto que mandamos
    c = instalar(ClienteFake(incerto_file_antes=1))
    so_texto = c._publicar(False, texto)
    msg, envio, _ = publicar_direto(c, texto, foto_nova(c, 32))
    r.check(msg is not None and msg.id != so_texto.id and msg.media is not None
            and envio.foto == "direta", "31b.so_texto_nao_e_a_foto",
            f"msg={getattr(msg, 'id', None)} so_texto={so_texto.id}")
    # (c) a mensagem de outro remetente (out=False) com o mesmo texto e foto
    c = instalar(ClienteFake(incerto_file_antes=1))
    alheia = c._publicar(True, texto)
    alheia.out = False
    msg, envio, _ = publicar_direto(c, texto, foto_nova(c, 33))
    r.check(msg is not None and msg.id != alheia.id, "31c.de_outro_nao_e_a_nossa")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FOTO DIRETO + LIMITES DA CONTA COMUM · árvore real"))
