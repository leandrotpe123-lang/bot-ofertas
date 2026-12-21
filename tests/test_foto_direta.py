"""
FOTO DIRETO DA FONTE + LIMITES REAIS DO TELEGRAM na publicação nova
(17–21/12/2026).

O CASO REAL (produção, 17/12/2026 14:32 UTC): a oferta 59384 do Fumotom virou
o post 47442. O bot baixou a foto da fonte — ⏱ [MIDIA_MS] ms=749
bytes=29948 tipo=foto — e subiu os mesmos bytes de novo: ⏱ [ENVIO_MS]
op=publicar ms=399 midia=sim. Em 7 dias: download mediana 125 ms (p99
2,5 s); envio com foto 478 ms × 163 ms sem foto. A versão de 04/2026 (232
linhas) mandava `send_file(destino, event.message.photo, caption=...)`.

A REGRA DO DONO (18/12/2026):
  · o texto FINAL cabe na legenda DA CONTA (comum 1024, Premium 4096, ou os
    valores do Telegram; bot/indefinida: 1024) → UMA mensagem: a foto direto
    da fonte e a legenda, sem baixar; recusada, o plano B manda os bytes;
  · não cabe → SÓ o texto (nada de foto, nem foto sem legenda + texto);
  · texto que não cabe numa mensagem (4096 UTF-16 / 35.000 bytes) → partes,
    sem perder conteúdo nem formatação, e parte aceita nunca sai de novo;
  · FloodWait: espera e tenta de novo, sem duplicar;
  · midia=/banco pela mídia PUBLICADA; foto omitida aparece no ENVIO_MS.

Exercita o trecho REAL (montar + publicacao.enviar e a saída). A fronteira
fakeada é o Telethon: o cliente (conta, envio, download) e o parser de
markdown (o real é exercitado em tests/test_limites_telegram.py).

  01  REPRODUÇÃO: conta comum, legenda curta → a foto da fonte direto, com a
      legenda; ZERO download; estado, prova e ⏱ [ENVIO_MS] foto=direta
  02  conta comum: legenda de exatos 1024 bytes → foto; 1025 → só texto
  03  conta comum, texto de 1500 caracteres → SÓ texto, sem foto, sem
      download; midia=nao foto=omitida_legenda; midia_chat "" e sem prova
  04  Premium, 1500 caracteres → foto direto com a legenda (limite 4096)
  05  Premium, texto acima do limite da legenda → só texto
  06  texto até 4096 → UMA mensagem, a chamada de sempre
  07  texto acima de 4096 → partes com a formatação (entidades), nada some;
      o post é a 1ª parte; ⏱ [ENVIO_MS] partes=n
  08  emojis e acentos: a medida é em bytes UTF-8 do texto FINAL (o
      markdown interpretado), não do markdown cru
  09  FloodWait na foto + legenda → espera e publica UMA vez, sem baixar
  10  FloodWait no texto único → UMA mensagem
  11  FloodWait no meio das partes → a parte aceita não sai de novo
  12  erro nas partes seguintes nas 3 tentativas → TEXTO_INCOMPLETO, o post
      é registrado pela 1ª parte, nada duplicado
  13  plano B (curto): recusada → baixa uma vez e manda os bytes + legenda
  14  recusada e download falho → só texto (sem_imagem), sem prova
  15  bytes também recusados → só texto (recusada); nunca foto sem legenda
  16  conta bot / get_me falho / Premium não confirmado → 1024; o log do
      limite não traz id, telefone nem @
  17  protegida, pequena, documento, vazia, temporária → os bytes de sempre
      (e o texto que não cabe sai só texto também com bytes)
  18  nova tentativa: não baixa de novo nem insiste na referência recusada
  19  TROCA de imagem (Portão A) → continua baixando e editando com bytes
  20  edição que receba uma FotoDaFonte → vira os bytes do plano B
  21  SUBSTITUIÇÃO (troca) → o caminho de bytes de sempre, inalterado
  22  foto_referenciavel
  23  ESTRUTURA
  24  FotoDaFonte: sempre verdadeira e baixa uma vez só
  25  RENASCER (publicação nova) → foto direto

Execução (standalone):  python3 tests/test_foto_direta.py
"""
import ast
import asyncio
import itertools
import logging
import os
import re
import sys
import time
import types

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
# O parser de markdown do Telethon (telethon.extensions.markdown) não existe
# no Telethon FALSO da bancada. Este reproduz o que o texto do bot usa —
# **negrito**, `código` e [texto](url) — com as entidades em UTF-16 e as
# pontas aparadas, como o real.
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


class MsgFake:
    def __init__(self, ident, com_midia):
        self.id = ident
        self.media = (MessageMediaPhoto(photo=types.SimpleNamespace(id=777))
                      if com_midia else None)


_IDS = itertools.count(5001)     # ids do canal: nunca se repetem entre cenários

_CONTAS = {
    "comum": types.SimpleNamespace(id=11, bot=False, premium=False,
                                   phone="5511999990000", username="conta_secreta"),
    "premium": types.SimpleNamespace(id=12, bot=False, premium=True,
                                     phone="5511999990001", username="conta_premium"),
    "bot": types.SimpleNamespace(id=13, bot=True, premium=False),
    "indefinida": types.SimpleNamespace(id=14, bot=False, premium=None),
}


class ClienteFake:
    def __init__(self, conta="comum", bytes_midia=4096, falha_download=False,
                 recusar_referencia=0, falhas_bytes=0, flood_referencia=0,
                 flood_texto_em=(), erro_texto_em=()):
        self.conta = conta
        self.downloads = 0
        self.tentativas_file = []    # (o que levou, legenda) de cada send_file tentado
        self.tentativas_texto = []   # (texto, parse_mode, link_preview, entidades)
        self.no_ar = []              # (id, "foto"|"texto", texto/legenda) — o que o canal mostra
        self.edits = []
        self.deletes = []
        self.bytes_midia = bytes_midia
        self.falha_download = falha_download
        self.recusar_referencia = recusar_referencia
        self.falhas_bytes = falhas_bytes
        self.flood_referencia = flood_referencia
        self.flood_texto_em = set(flood_texto_em)   # nº (1, 2, …) do send_message que leva FloodWait
        self.erro_texto_em = set(erro_texto_em)     # nº do send_message que falha (não FloodWait)
        self.get_me_chamado = 0

    async def get_me(self):
        self.get_me_chamado += 1
        if self.conta == "erro":
            raise ConnectionError("sem rede")
        return _CONTAS.get(self.conta)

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

    async def send_file(self, dest, img, caption=None, parse_mode=None,
                        force_document=False):
        o_que = self._o_que(img)
        self.tentativas_file.append((o_que, caption))
        if o_que == "ref" and self.flood_referencia:
            self.flood_referencia -= 1
            raise FloodWaitError(0)
        if o_que == "ref" and self.recusar_referencia:
            self.recusar_referencia -= 1
            raise ChatForwardsRestrictedError("CHAT_FORWARDS_RESTRICTED")
        if o_que != "ref" and self.falhas_bytes:
            self.falhas_bytes -= 1
            raise RuntimeError("upload falhou")
        ident = next(_IDS)
        self.no_ar.append((ident, "foto", caption))
        return MsgFake(ident, com_midia=True)

    async def send_message(self, dest, texto, parse_mode=None, link_preview=None,
                           formatting_entities=None):
        self.tentativas_texto.append((texto, parse_mode, link_preview, formatting_entities))
        n = len(self.tentativas_texto)
        if n in self.flood_texto_em:
            raise FloodWaitError(0)
        if n in self.erro_texto_em:
            raise ConnectionError("caiu")
        ident = next(_IDS)
        self.no_ar.append((ident, "texto", texto))
        return MsgFake(ident, com_midia=False)

    async def edit_message(self, dest, msg_id, texto, parse_mode=None, file=None):
        self.edits.append((msg_id, None if file is None else self._o_que(file)))
        return MsgFake(msg_id, com_midia=file is not None)

    async def delete_messages(self, dest, msg_id):
        self.deletes.append(msg_id)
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
    import io
    c.downloads += 1
    return io.BytesIO(b"x" * 4096)


def publicar_direto(c, texto, img_fn):
    """saida._enviar_msg (a pública da publicação nova) com texto já pronto."""
    async def corpo():
        img = img_fn() if callable(img_fn) else img_fn
        envio = saida.EnvioNovo()
        msg = await saida._enviar_msg(texto, img, canal=canais.PRINCIPAL, envio=envio)
        return msg, envio
    with Captura("SISTEMA", "ENVIO") as cap:
        msg, envio = cenario(corpo)
    return msg, envio, cap


# ══════════════════════════════════════════════════════════════════
# 01 — REPRODUÇÃO
# ══════════════════════════════════════════════════════════════════
def test_01_reproducao_conta_comum_legenda_curta_vai_direto(r: Resultado):
    c = instalar(ClienteFake("comum"))
    n = norm(foto_da_mensagem(ident=59384))
    ok, cap, _ = publicar(n)
    r.check(ok is True, "01.publicou")
    r.check(c.downloads == 0, "01.zero_download", f"downloads={c.downloads}")
    r.check([o for o, _ in c.tentativas_file] == ["ref"], "01.send_file_com_a_referencia",
            str(c.tentativas_file))
    r.check(c.tentativas_file[0][1] and "Air Fryer" in c.tentativas_file[0][1], "01.com_a_legenda")
    r.check(c.tentativas_texto == [], "01.sem_texto_separado", str(c.tentativas_texto))
    dest = c.no_ar[-1][0]
    est = db_get_post(dest)
    r.check(est is not None and est["midia_chat"] == FUMOTOM, "01.midia_chat")
    r.check(g.midia_aceita_get(dest) == "photo:59384", "01.prova_de_midia")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "sim" and campo(env, "foto") == "direta"
            and campo(env, "legenda_max") == "1024" and campo(env, "partes") == "0",
            "01.medicao", env)
    r.check(cap.com("[MIDIA_MS]") == [], "01.sem_download_medido")
    lim = cap.com("🧾 [LIMITE_LEGENDA]")
    r.check(len(lim) == 1 and "conta=comum limite=1024" in lim[0], "01.limite_da_conta", str(lim))


# ══════════════════════════════════════════════════════════════════
# 02–08 — o limite da legenda e o texto
# ══════════════════════════════════════════════════════════════════
def test_02_conta_comum_limite_exato_de_1024_bytes(r: Resultado):
    t1024 = "a" * 1024
    c = instalar(ClienteFake("comum"))
    msg, envio, _ = publicar_direto(c, t1024, lambda: FotoDaFonte(Photo(1), lambda: _baixar_fake(c)))
    r.check(envio.foto == "direta" and c.no_ar and c.no_ar[0][1] == "foto",
            "02.1024_vai_com_foto", f"{envio.foto} {c.no_ar[:1]}")
    c = instalar(ClienteFake("comum"))
    msg, envio, _ = publicar_direto(c, t1024 + "b", lambda: FotoDaFonte(Photo(2), lambda: _baixar_fake(c)))
    r.check(envio.foto == "omitida_legenda" and c.tentativas_file == [], "02.1025_so_texto",
            f"{envio.foto} {c.tentativas_file}")
    r.check([k for _, k, _ in c.no_ar] == ["texto"] and c.downloads == 0, "02.uma_mensagem_sem_download")
    # 1024 bytes com acento: 512 "ç" (2 bytes cada) cabe; 513 não
    c = instalar(ClienteFake("comum"))
    _, envio, _ = publicar_direto(c, "ç" * 512, lambda: FotoDaFonte(Photo(3), lambda: _baixar_fake(c)))
    r.check(envio.foto == "direta", "02.512_cedilhas_1024_bytes_cabem", str(envio.foto))
    c = instalar(ClienteFake("comum"))
    _, envio, _ = publicar_direto(c, "ç" * 513, lambda: FotoDaFonte(Photo(4), lambda: _baixar_fake(c)))
    r.check(envio.foto == "omitida_legenda", "02.513_cedilhas_nao", str(envio.foto))


def test_03_conta_comum_texto_de_1500_so_texto(r: Resultado):
    c = instalar(ClienteFake("comum"))
    n = norm(foto_da_mensagem(ident=61003), texto=longo(1500))
    ok, cap, texto = publicar(n)
    r.check(ok is True, "03.publicou")
    r.check(len(texto.encode()) > 1024, "03.texto_final_passa_de_1024", str(len(texto.encode())))
    r.check(c.tentativas_file == [], "03.nenhum_send_file", str(c.tentativas_file))
    r.check(c.downloads == 0, "03.sem_download", f"downloads={c.downloads}")
    r.check([k for _, k, _ in c.no_ar] == ["texto"], "03.so_uma_mensagem_de_texto", str(c.no_ar))
    r.check(c.tentativas_texto[0][1] == "md" and c.tentativas_texto[0][3] is None,
            "03.envio_de_sempre", str(c.tentativas_texto[0][1:]))
    dest = c.no_ar[-1][0]
    r.check(db_get_post(dest)["midia_chat"] == "", "03.midia_chat_vazio")
    r.check(g.midia_aceita_get(dest) == "", "03.sem_prova_de_midia")
    env = envio_ms(cap)
    r.check(campo(env, "midia") == "nao" and campo(env, "foto") == "omitida_legenda"
            and campo(env, "legenda_max") == "1024" and int(campo(env, "texto_bytes")) > 1024
            and campo(env, "partes") == "1", "03.medicao_omitida", env)
    av = cap.com("[FOTO_OMITIDA_LEGENDA]")
    r.check(len(av) == 1 and "legenda_max=1024B" in av[0], "03.aviso", str(av))


def test_04_premium_texto_de_1500_foto_com_legenda(r: Resultado):
    c = instalar(ClienteFake("premium"))
    n = norm(foto_da_mensagem(ident=61004), texto=longo(1500))
    ok, cap, texto = publicar(n)
    r.check(ok is True, "04.publicou")
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.tentativas_file[0][1] == texto,
            "04.foto_direta_com_toda_a_legenda", str([o for o, _ in c.tentativas_file]))
    r.check(c.tentativas_texto == [] and c.downloads == 0, "04.sem_texto_e_sem_download")
    env = envio_ms(cap)
    r.check(campo(env, "foto") == "direta" and campo(env, "midia") == "sim"
            and campo(env, "legenda_max") == "4096", "04.medicao", env)
    lim = cap.com("🧾 [LIMITE_LEGENDA]")
    r.check(len(lim) == 1 and "conta=premium limite=4096" in lim[0], "04.limite_premium", str(lim))


def test_05_premium_acima_do_limite_so_texto(r: Resultado):
    # 2100 "ção " (4 chars, 6 bytes): 8400 unidades? Não: 2100*4=8400 > 4096.
    # Para caber numa mensagem e não na legenda: 1000 × "ção " = 4000
    # unidades UTF-16 e 6000 bytes UTF-8 (> 4096).
    texto = ("ção " * 1000).strip()
    c = instalar(ClienteFake("premium"))
    msg, envio, cap = publicar_direto(c, texto, lambda: FotoDaFonte(Photo(5), lambda: _baixar_fake(c)))
    r.check(envio.limite == 4096 and envio.foto == "omitida_legenda", "05.omitida",
            f"{envio.limite} {envio.foto}")
    r.check(c.tentativas_file == [] and [k for _, k, _ in c.no_ar] == ["texto"],
            "05.uma_mensagem_de_texto", str(c.no_ar)[:120])


def test_06_texto_ate_4096_uma_mensagem(r: Resultado):
    texto = "x" * 4096
    c = instalar(ClienteFake("comum"))
    msg, envio, _ = publicar_direto(c, texto, None)
    r.check(c.tentativas_texto == [(texto, "md", True, None)], "06.chamada_de_sempre",
            str([(len(t), p, lp, e) for t, p, lp, e in c.tentativas_texto]))
    r.check(envio.aceitas == 1 and msg is not None, "06.uma")
    r.check(c.get_me_chamado == 0, "06.sem_consulta_de_conta_sem_imagem")


def test_07_texto_acima_de_4096_dividido_com_formatacao(r: Resultado):
    linhas = [f"**Oferta {i} ção** preço R$ {i},90 cupom `CUPOM{i}` 😀 https://leoind.com.br/c{i}"
              for i in range(90)]
    texto = "\n".join(linhas)
    plano, ents = _md_parse(texto)
    r.check(U(plano) > 4096, "07.passa_de_4096", str(U(plano)))
    c = instalar(ClienteFake("comum"))
    with Captura("SISTEMA", "ENVIO") as cap:
        n = norm(None, texto=texto)
        # montar não mexe em **, ` nem link cru: o texto do post é o que testamos
        out = {}

        async def corpo():
            montada = await montar(n)
            out["texto"] = montada.texto
            return await enviar(montada, n, enr=derivar(n), is_edit=False)
        ok = cenario(corpo)
    plano_post, ents_post = _md_parse(out["texto"])
    partes = c.tentativas_texto
    r.check(ok is True and len(partes) >= 2, "07.dividiu", str(len(partes)))
    r.check(all(U(t) <= 4096 and len(t.encode()) <= 35000 for t, *_ in partes),
            "07.cada_parte_no_limite", str([U(t) for t, *_ in partes]))
    r.check(all(p == (None) for _, p, _, _ in partes) and all(e is not None for *_, e in partes),
            "07.formatacao_por_entidades", str([(p, e is not None) for _, p, _, e in partes]))
    r.check([lp for _, _, lp, _ in partes] == [True] + [False] * (len(partes) - 1),
            "07.previa_so_na_1a")
    junto = "".join("".join(t.split()) for t, *_ in partes)
    r.check(junto == "".join(plano_post.split()), "07.nada_some")
    # a formatação: o texto de cada entidade, somado pelas partes, é o mesmo
    def marcados(pares):
        out = []
        for t, ents_ in pares:
            b = t.encode("utf-16-le")
            for e in ents_:
                out.append((type(e).__name__,
                            b[e.offset * 2:(e.offset + e.length) * 2].decode("utf-16-le")))
        return out
    r.check(marcados([(t, e) for t, _, _, e in partes]) == marcados([(plano_post, ents_post)]),
            "07.formatacao_preservada")
    r.check(all(0 <= e.offset and e.offset + e.length <= U(t) for t, _, _, es in partes for e in es),
            "07.entidades_dentro_da_parte")
    dest = c.no_ar[0][0]
    r.check(db_get_post(dest) is not None, "07.post_e_a_1a_parte", str(dest))
    env = envio_ms(cap)
    r.check(campo(env, "partes") == str(len(partes)) and campo(env, "midia") == "nao",
            "07.medicao", env)
    r.check(len(cap.com("[TEXTO_DIVIDIDO]")) == 1, "07.aviso_dividido")
    ids = [i for i, _, _ in c.no_ar]
    r.check(cap.com("[TEXTO_PARTES]") == [f"✂️ [TEXTO_PARTES] dest={dest} partes={ids}"],
            "07.partes_rastreaveis", str(cap.com("[TEXTO_PARTES]")))


def test_08_utf8_do_texto_final_com_emojis_e_acentos(r: Resultado):
    # 700 letras + 100 emojis = 800 caracteres, mas 1100 bytes UTF-8 → só texto
    texto = "a" * 700 + "😀" * 100
    c = instalar(ClienteFake("comum"))
    _, envio, _ = publicar_direto(c, texto, lambda: FotoDaFonte(Photo(8), lambda: _baixar_fake(c)))
    r.check(envio.texto_bytes == 1100 and envio.foto == "omitida_legenda", "08.emoji_conta_4_bytes",
            f"{envio.texto_bytes} {envio.foto}")
    # o MARKDOWN cru passa de 1024, o texto FINAL (sem a marcação do link)
    # não: vai com foto — a medida é do que o Telegram recebe
    final = ("Título ção 😀 " * 52).strip()
    cru = "[" + final + "](https://exemplo.com/" + "a" * 60 + ")"
    r.check(len(final.encode()) <= 1024 < len(cru.encode()), "08.cenario",
            f"final={len(final.encode())} cru={len(cru.encode())}")
    c = instalar(ClienteFake("comum"))
    _, envio, _ = publicar_direto(c, cru, lambda: FotoDaFonte(Photo(9), lambda: _baixar_fake(c)))
    r.check(envio.texto_bytes == len(final.encode()) and envio.foto == "direta",
            "08.mede_o_texto_final", f"{envio.texto_bytes} {envio.foto}")
    r.check(c.tentativas_file and c.tentativas_file[0][1] == cru, "08.legenda_com_a_marcacao")


# ══════════════════════════════════════════════════════════════════
# 09–12 — FloodWait e novas tentativas, sem duplicar
# ══════════════════════════════════════════════════════════════════
def test_09_floodwait_na_foto_publica_uma_vez(r: Resultado):
    c = instalar(ClienteFake("comum", flood_referencia=1))
    n = norm(foto_da_mensagem(ident=61009))
    ok, cap, _ = publicar(n)
    r.check(ok is True, "09.publicou")
    r.check([o for o, _ in c.tentativas_file] == ["ref", "ref"], "09.so_a_foto_direta",
            str(c.tentativas_file))
    r.check(len(c.no_ar) == 1 and c.no_ar[0][1] == "foto", "09.uma_no_canal", str(c.no_ar))
    r.check(c.downloads == 0 and cap.com("FOTO_DIRETA_RECUSADA") == [], "09.nao_e_recusa")
    env = envio_ms(cap)
    r.check(campo(env, "tentativas") == "2" and campo(env, "foto") == "direta", "09.medicao", env)


def test_10_floodwait_no_texto_unico(r: Resultado):
    c = instalar(ClienteFake("comum", flood_texto_em={1}))
    n = norm(None, texto="Cupom de 10% na loja toda")
    ok, cap, _ = publicar(n)
    r.check(ok is True and len(c.no_ar) == 1, "10.uma_mensagem", str(c.no_ar))
    r.check(len(c.tentativas_texto) == 2, "10.duas_tentativas")


def test_11_floodwait_no_meio_das_partes_nao_reenvia(r: Resultado):
    texto = "\n".join(f"Linha {i} " + "z" * 80 for i in range(120))   # ~10.900 unidades
    c = instalar(ClienteFake("comum", flood_texto_em={2}))
    n = norm(None, texto=texto)
    ok, cap, final = publicar(n)
    partes_no_ar = [t for _, k, t in c.no_ar]
    r.check(ok is True and len(partes_no_ar) >= 3, "11.publicou_em_partes", str(len(partes_no_ar)))
    r.check(len(set(partes_no_ar)) == len(partes_no_ar), "11.nenhuma_parte_duplicada")
    r.check(len(c.tentativas_texto) == len(partes_no_ar) + 1, "11.so_a_parte_do_flood_repetiu",
            f"{len(c.tentativas_texto)} tentativas × {len(partes_no_ar)} partes")
    r.check(c.tentativas_texto[1][0] == c.tentativas_texto[2][0], "11.repetiu_a_2a")
    r.check("".join("".join(t.split()) for t in partes_no_ar)
            == "".join(_md_parse(final)[0].split()), "11.tudo_no_ar_na_ordem")


def test_12_partes_incompletas_registram_pela_1a(r: Resultado):
    texto = "\n".join(f"Item {i} " + "w" * 80 for i in range(120))
    c = instalar(ClienteFake("comum", erro_texto_em={2, 3, 4}))
    n = norm(None, texto=texto)
    ok, cap, _ = publicar(n)
    r.check(len(c.no_ar) == 1, "12.so_a_1a_no_ar", str(len(c.no_ar)))
    dest = c.no_ar[0][0]
    r.check(ok is True and db_get_post(dest) is not None, "12.post_registrado_pela_1a")
    inc = cap.com("[TEXTO_INCOMPLETO]")
    r.check(len(inc) == 1 and "partes=1/" in inc[0], "12.aviso_incompleto", str(inc))
    r.check([t for t, *_ in c.tentativas_texto].count(c.tentativas_texto[0][0]) == 1,
            "12.a_1a_nunca_repetiu")


# ══════════════════════════════════════════════════════════════════
# 13–18 — plano B, recusas, contas e o caminho de sempre
# ══════════════════════════════════════════════════════════════════
def test_13_plano_b_publicacao_curta(r: Resultado):
    c = instalar(ClienteFake("comum", recusar_referencia=1))
    n = norm(foto_da_mensagem(ident=61013))
    ok, cap, _ = publicar(n)
    r.check(ok is True, "13.publicou")
    r.check([o for o, _ in c.tentativas_file] == ["ref", 4096], "13.ref_depois_bytes",
            str(c.tentativas_file))
    r.check(c.tentativas_file[1][1] and "Air Fryer" in c.tentativas_file[1][1], "13.bytes_com_legenda")
    r.check(c.downloads == 1 and len(c.no_ar) == 1, "13.um_download_uma_mensagem")
    dest = c.no_ar[0][0]
    r.check(g.midia_aceita_get(dest) == "photo:61013" and db_get_post(dest)["midia_chat"] == FUMOTOM,
            "13.prova_e_midia_chat")
    av = cap.com("FOTO_DIRETA_RECUSADA")
    r.check(len(av) == 1 and "ChatForwardsRestrictedError" in av[0], "13.aviso", str(av))
    env = envio_ms(cap)
    r.check(campo(env, "foto") == "baixada" and campo(env, "midia") == "sim", "13.medicao", env)


def test_14_recusada_e_download_falho_so_texto(r: Resultado):
    c = instalar(ClienteFake("comum", recusar_referencia=1, falha_download=True))
    n = norm(foto_da_mensagem(ident=61014))
    ok, cap, _ = publicar(n)
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "14.so_texto", str(c.no_ar))
    dest = c.no_ar[0][0]
    r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "",
            "14.sem_midia_no_estado")
    env = envio_ms(cap)
    r.check(campo(env, "foto") == "sem_imagem" and campo(env, "midia") == "nao", "14.medicao", env)


def test_15_bytes_recusados_so_texto_nunca_foto_sem_legenda(r: Resultado):
    c = instalar(ClienteFake("comum", recusar_referencia=1, falhas_bytes=1))
    n = norm(foto_da_mensagem(ident=61015))
    ok, cap, _ = publicar(n)
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "15.so_texto", str(c.no_ar))
    r.check(all(leg for _, leg in c.tentativas_file), "15.nunca_foto_sem_legenda",
            str(c.tentativas_file))
    env = envio_ms(cap)
    r.check(campo(env, "foto") == "recusada" and campo(env, "midia") == "nao", "15.medicao", env)


def test_16_conta_bot_erro_ou_indefinida_usa_1024(r: Resultado):
    for conta in ("bot", "erro", "indefinida"):
        instalar(ClienteFake(conta))
        n = norm(foto_da_mensagem(ident=61016), texto=longo(1500))
        ok, cap, _ = publicar(n)
        env = envio_ms(cap)
        r.check(ok is True and campo(env, "legenda_max") == "1024"
                and campo(env, "foto") == "omitida_legenda", f"16.{conta}.conservador", env)
        log = " ".join(cap.com("LIMITE_LEGENDA"))
        r.check(all(s not in log for s in ("5511", "conta_secreta", "conta_premium", "id=1")),
                f"16.{conta}.log_sem_dado_da_conta", log)
    # Premium: o log também não traz nada da conta
    instalar(ClienteFake("premium"))
    _, cap, _ = publicar(norm(foto_da_mensagem(ident=61017)))
    log = " ".join(cap.com("LIMITE_LEGENDA"))
    r.check("conta=premium" in log and "5511" not in log and "conta_premium" not in log,
            "16.premium.log_limpo", log)


def test_17_caminho_de_sempre_para_o_que_nao_vai_direto(r: Resultado):
    casos = [
        ("protegida", foto_da_mensagem(ident=61018, noforwards=True), None),
        ("pequena", foto_da_mensagem(ident=61019, sizes=[PhotoSize(120), PhotoSize(300)]), 300),
        ("documento", MensagemFonte(MessageMediaDocument(document=types.SimpleNamespace(id=5))), None),
        ("vazia", MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty(3))), None),
        ("temporaria", foto_da_mensagem(ident=61020, ttl=10), None),
    ]
    for nome, fonte, bm in casos:
        c = instalar(ClienteFake("comum", bytes_midia=bm or 4096))
        ok, _, _ = publicar(norm(fonte, midia_key="doc:5" if nome == "documento" else None))
        r.check(ok is True, f"17.{nome}.publicou")
        r.check("ref" not in [o for o, _ in c.tentativas_file], f"17.{nome}.sem_referencia",
                str(c.tentativas_file))
        r.check(c.downloads == 1, f"17.{nome}.baixou")
    # bytes + texto que não cabe na legenda: só texto, sem foto sem legenda
    c = instalar(ClienteFake("comum"))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61021, noforwards=True), texto=longo(1500)))
    r.check(c.tentativas_file == [] and [k for _, k, _ in c.no_ar] == ["texto"],
            "17.bytes_longo_so_texto", str(c.no_ar)[:100])
    r.check(campo(envio_ms(cap), "foto") == "omitida_legenda", "17.bytes_longo_medicao")


def test_18_nova_tentativa_nao_baixa_de_novo_nem_insiste(r: Resultado):
    # recusa a referência, os bytes levam FloodWait? Não: bytes falham 1x e
    # o texto leva FloodWait → o laço tenta de novo; a 2ª vai só texto (a
    # decisão "recusada" fica) — sem nova referência e sem novo download.
    c = instalar(ClienteFake("comum", recusar_referencia=1, falhas_bytes=1, flood_texto_em={1}))
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61022)))
    r.check(ok is True and [k for _, k, _ in c.no_ar] == ["texto"], "18.so_texto", str(c.no_ar))
    r.check([o for o, _ in c.tentativas_file] == ["ref", 4096], "18.sem_insistir",
            str(c.tentativas_file))
    r.check(c.downloads == 1, "18.um_download")
    # bytes levam FloodWait → nova tentativa vai direto aos bytes já baixados
    c = instalar(ClienteFake("comum", recusar_referencia=1))
    async def corpo():
        foto = FotoDaFonte(Photo(70), lambda: _baixar_fake(c))
        envio = saida.EnvioNovo()
        envio.limite = 1024
        c.falhas_bytes = 0
        orig = c.send_file
        estado = {"n": 0}

        async def send_file(dest, img, **kw):
            if c._o_que(img) != "ref":
                estado["n"] += 1
                if estado["n"] == 1:
                    c.tentativas_file.append((c._o_que(img), kw.get("caption")))
                    raise FloodWaitError(0)
            return await orig(dest, img, **kw)
        c.send_file = send_file
        try:
            await saida._enviar_msg("curto", foto, envio=envio)
        except FloodWaitError:
            pass
        return await saida._enviar_msg("curto", foto, envio=envio), envio
    msg, envio = cenario(corpo)
    r.check([o for o, _ in c.tentativas_file] == ["ref", 4096, 4096], "18.flood_nos_bytes",
            str(c.tentativas_file))
    r.check(envio.foto == "baixada" and c.downloads == 1, "18.bytes_reaproveitados")


# ══════════════════════════════════════════════════════════════════
# 19–21 — edição, troca e substituição inalteradas
# ══════════════════════════════════════════════════════════════════
def _post_vivo(dest, ofertas, score, texto, lider, midia_chat):
    db_registrar_post(dest, ofertas, score, texto, "amazon", lider,
                      time.time() + VIDA_OFERTA_S, 0, midia_chat=midia_chat,
                      score_versao=V_CONTEUDO)


def test_19_troca_de_imagem_continua_com_os_bytes(r: Resultado):
    """Post publicado SEM imagem; chega a mesma oferta com foto de outra
    fonte → TROCA (Portão A): baixa e edita com os BYTES, como hoje."""
    c = instalar(ClienteFake("comum"))
    dest = novo_id()
    oferta = "amazon|B0TROCA1"
    _post_vivo(dest, [oferta], 99, "texto antigo", FADA, "")
    ok, _, _ = publicar(norm(foto_da_mensagem(ident=61023), chat=FADA, oferta=oferta))
    r.check(ok is True and c.downloads == 1, "19.baixou", f"downloads={c.downloads}")
    r.check([f for _, f in c.edits if f is not None] == [4096], "19.editou_com_bytes", str(c.edits))
    r.check(c.tentativas_file == [], "19.sem_publicacao_nova")


def test_20_edicao_com_foto_da_fonte_vira_bytes(r: Resultado):
    async def corpo(c):
        dest = novo_id()
        _post_vivo(dest, [f"amazon|B0ED{dest}"], 5, "t", FADA, FADA)
        foto = FotoDaFonte(Photo(70002), lambda: _baixar_fake(c))
        return await saida._editar_inner_no_sem(dest, "texto novo", foto, trocar_midia=True)
    c = instalar(ClienteFake("comum"))
    res = cenario(lambda: corpo(c))
    r.check(res.ok and res.midia_aplicada, "20.editou", str(res))
    r.check([f for _, f in c.edits] == [4096], "20.com_bytes", str(c.edits))


def test_21_substituicao_segue_o_caminho_de_bytes_de_sempre(r: Resultado):
    """A substituição (troca) usa _enviar_msg_no_sem, INALTERADO: legenda que
    cabe em 1024 vai junto; maior, foto sem legenda + texto (o de sempre)."""
    import io

    async def corpo(c, texto):
        return await saida._enviar_msg_no_sem(texto, io.BytesIO(b"y" * 2048), destino="x")
    c = instalar(ClienteFake("premium"))
    cenario(lambda: corpo(c, "curto"))
    r.check(c.tentativas_file == [(2048, "curto")], "21.curto_com_legenda", str(c.tentativas_file))
    c = instalar(ClienteFake("premium"))
    t = "y" * 1500
    cenario(lambda: corpo(c, t))
    r.check(c.tentativas_file == [(2048, None)] and [x[0] for x in c.tentativas_texto] == [t],
            "21.longo_como_sempre", f"{c.tentativas_file} {len(c.tentativas_texto)}")
    r.check(c.get_me_chamado == 0, "21.nao_consulta_a_conta")


# ══════════════════════════════════════════════════════════════════
# 22–24 — foto_referenciavel, estrutura, FotoDaFonte
# ══════════════════════════════════════════════════════════════════
def test_22_foto_referenciavel(r: Resultado):
    comum = foto_da_mensagem(ident=1)
    r.check(foto_referenciavel(comum) is comum.media.photo, "22.comum")
    prog = foto_da_mensagem(sizes=[PhotoStrippedSize(), PhotoSize(320),
                                   PhotoSizeProgressive([3000, 12000, 29948])])
    r.check(foto_referenciavel(prog) is prog.media.photo, "22.progressiva")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSizeProgressive([100, 499])])) is None,
            "22.progressiva_pequena")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(500)])) is not None, "22.500_passa")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(499)])) is None, "22.499_nao")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[])) is not None, "22.sem_tamanho_vai")
    r.check(foto_referenciavel(foto_da_mensagem(noforwards=True)) is None, "22.protegida")
    r.check(foto_referenciavel(foto_da_mensagem(ttl=5)) is None, "22.temporaria")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty()))) is None, "22.vazia")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=None))) is None, "22.sem_photo")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaDocument(
        document=types.SimpleNamespace(id=1)))) is None, "22.documento")
    r.check(foto_referenciavel(MensagemFonte(None)) is None, "22.sem_midia")
    r.check(foto_referenciavel(object()) is None and foto_referenciavel(None) is None, "22.qualquer")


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


def test_23_estrutura(r: Resultado):
    sitios = _chamadas_materializar(ast.parse(ler_fonte("pipeline/publicacao.py")))
    troca = [s for s in sitios if s[2]]
    novos = [s for s in sitios if not s[2]]
    r.check(len(sitios) == 3 and len(troca) == 1 and troca[0][1] is False,
            "23.portao_A_com_bytes", str(sitios))
    r.check(len(novos) == 2 and all(s[1] for s in novos), "23.portao_B_direto", str(sitios))
    for rel in ("pipeline/foto_da_fonte.py",):
        imps = set()
        for no in ast.walk(ast.parse(ler_fonte(rel))):
            if isinstance(no, ast.Import):
                imps |= {a.name.split(".")[0] for a in no.names}
            elif isinstance(no, ast.ImportFrom):
                imps.add((no.module or "").split(".")[0])
        r.check(imps <= {"__future__", "typing"}, "23.foto_da_fonte_folha", str(imps))
    r.check(_chama("pipeline/saida.py", "download_media") == []
            and _chama("pipeline/saida.py", "preparar_imagem_tg") == [], "23.saida_nao_baixa")
    r.check(_chama("pipeline/saida.py", "_publicar_no_sem", "_enviar_msg") != []
            and _chama("pipeline/saida.py", "_enviar_msg_no_sem", "_enviar_msg") == [],
            "23.publicacao_nova_pela_regra_nova")
    r.check(_chama("pipeline/saida.py", "_enviar_msg_no_sem", "_substituir_inner_no_sem") != [],
            "23.substituicao_pelo_caminho_de_sempre")
    r.check(_chama("pipeline/saida.py", "_enviar_msg_no_sem", "_publicar_no_sem") == []
            and _chama("pipeline/saida.py", "_enviar_msg_no_sem", "_texto_no_sem") == [],
            "23.nova_nunca_cai_no_caminho_antigo")


def test_24_foto_da_fonte_baixa_uma_vez(r: Resultado):
    chamadas = {"n": 0}

    async def baixar():
        chamadas["n"] += 1
        return None
    f = FotoDaFonte(Photo(1), baixar)
    r.check(bool(f) is True, "24.sempre_verdadeira")
    asyncio.run(f.baixar())
    asyncio.run(f.baixar())
    r.check(chamadas["n"] == 1, "24.baixa_uma_vez", str(chamadas))


def test_25_renascer_e_publicacao_nova_vai_direto(r: Resultado):
    """RENASCER (reativação no ciclo vivo) publica um post NOVO: foto direto."""
    c = instalar(ClienteFake("comum"))
    dest = novo_id()
    oferta = "amazon|B0RENASCE"
    _post_vivo(dest, [oferta], 10, "texto antigo", FADA, FADA)
    ok, cap, _ = publicar(norm(foto_da_mensagem(ident=61025), chat=FADA, oferta=oferta,
                               texto="a oferta voltou ao estoque R$ 50"))
    r.check(ok is True and any("RENASCIMENTO" in lin for lin in cap.linhas), "25.foi_renascer")
    r.check([o for o, _ in c.tentativas_file] == ["ref"] and c.downloads == 0, "25.direto",
            f"{c.tentativas_file} downloads={c.downloads}")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FOTO DIRETO + LIMITES DO TELEGRAM · árvore real"))
