"""
FOTO DIRETO DA FONTE — a publicação nova manda a foto da mensagem de origem
por referência, sem baixar e sem reenviar os bytes (17/12/2026).

O CASO REAL (produção, 17/12/2026 14:32 UTC): a oferta 59384 do Fumotom virou
o post 47442. O bot baixou a foto da fonte — ⏱ [MIDIA_MS] ms=749
bytes=29948 tipo=foto — e subiu os mesmos bytes de novo: ⏱ [ENVIO_MS]
op=publicar ms=399 midia=sim. Em 7 dias (10–17/12): download mediana 125 ms
(p99 2,5 s); envio com foto 478 ms × 163 ms sem foto. ~0,45 s de cada post
com foto, quase metade do tempo do bot. A versão de 04/2026 (232 linhas)
mandava `client.send_file(destino, event.message.photo, caption=...)`.

Exercita o trecho REAL (montar + publicacao.enviar e a saída). A única
fronteira fakeada é o CLIENTE TELEGRAM, que conta downloads e registra o
que cada envio levou.

  01  REPRODUÇÃO: post novo com foto comum → ZERO download; o send_file leva
      o PRÓPRIO Photo da fonte, com a legenda; estado e prova de mídia
      gravados; ⏱ [ENVIO_MS] foto=direta
  02  PLANO B: o Telegram recusa a referência → baixa UMA vez e publica os
      bytes pelo caminho de sempre; aviso FOTO_DIRETA_RECUSADA; foto=baixada
  03  recusada E download falho → texto puro, midia_chat "" e sem prova de
      mídia — o mesmo que o download falho fazia antes; foto=sem_imagem
  04  conteúdo PROTEGIDO (noforwards) → nem tenta: baixa, como sempre
  05  foto pequena (< 500 bytes declarados) → caminho de sempre ("pequeno")
  06  documento/vídeo, foto vazia e foto temporária → caminho de sempre
  07  legenda longa (> 1024) → a foto direto sem legenda e o texto em
      seguida, como os bytes; recusada → plano B com os bytes
  08  nova tentativa do envio (FloodWait) → não baixa de novo e volta a
      tentar a foto direto
  09  TROCA de imagem de post publicado (Portão A) → continua BAIXANDO e
      editando com os bytes, como hoje
  10  RENASCER (publicação nova) → foto direto
  11  edição que receba uma FotoDaFonte → vira os bytes do plano B
  12  foto_referenciavel: Photo comum, tamanho declarado (simples e
      progressivo), sem tamanho, protegida, temporária, vazia, documento
  13  ESTRUTURA: só os 2 sítios da publicação nova pedem referencia=True; o
      Portão A não; foto_da_fonte é folha (só stdlib); a saída não importa
      a montagem
  14  via()/efetiva() e o cache do plano B (baixa uma vez)
  15  FloodWait na foto direto NÃO é recusa: nada de baixar nem de insistir
      durante o bloqueio; espera e volta a tentar a foto direto

Execução (standalone):  python3 tests/test_foto_direta.py
"""
import ast
import asyncio
import itertools
import logging
import os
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
from pipeline import exclusao, foto_da_fonte, identidade, origem, saida  # noqa: E402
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


# ─────────────────────────────────────────────────────────────────
# A mídia do Telegram como o Telethon entrega (o nome do tipo é o que a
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
# Cliente Telegram fakeado — conta downloads e guarda o que cada envio levou
# ─────────────────────────────────────────────────────────────────
class ChatForwardsRestrictedError(RPCError):
    """O Telegram recusa reaproveitar a mídia (ex.: conteúdo protegido)."""


class MsgFake:
    def __init__(self, ident, com_midia):
        self.id = ident
        self.media = (MessageMediaPhoto(photo=types.SimpleNamespace(id=777))
                      if com_midia else None)


_IDS = itertools.count(5001)     # ids de mensagem do canal: nunca se repetem entre cenários


class ClienteFake:
    def __init__(self, bytes_midia=4096, falha_download=False,
                 recusar_referencia=0, falhas_bytes=0, flood_texto=0,
                 flood_referencia=0):
        self.downloads = 0
        self.envios_file = []      # o que cada send_file levou: "ref" ou nº de bytes
        self.legendas = []
        self.envios_texto = []     # (texto, link_preview)
        self.edits = []            # (msg_id, o que o file= levou)
        self.deletes = []
        self.bytes_midia = bytes_midia
        self.falha_download = falha_download
        self.recusar_referencia = recusar_referencia   # quantas referências recusar
        self.falhas_bytes = falhas_bytes               # quantos send_file de bytes falham
        self.flood_texto = flood_texto                 # quantos send_message levantam FloodWait
        self.flood_referencia = flood_referencia       # quantos envios da referência levam FloodWait
        self.ultimo_id = None                          # a última mensagem que entrou no canal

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
        self.envios_file.append(o_que)
        self.legendas.append(caption)
        if o_que == "ref" and self.flood_referencia:
            self.flood_referencia -= 1
            raise FloodWaitError(0)
        if o_que == "ref" and self.recusar_referencia:
            self.recusar_referencia -= 1
            raise ChatForwardsRestrictedError("CHAT_FORWARDS_RESTRICTED")
        if o_que != "ref" and self.falhas_bytes:
            self.falhas_bytes -= 1
            raise RuntimeError("upload falhou")
        self.ultimo_id = next(_IDS)
        return MsgFake(self.ultimo_id, com_midia=True)

    async def send_message(self, dest, texto, parse_mode=None, link_preview=None):
        if self.flood_texto:
            self.flood_texto -= 1
            raise FloodWaitError(0)
        self.envios_texto.append((texto, link_preview))
        self.ultimo_id = next(_IDS)
        return MsgFake(self.ultimo_id, com_midia=False)

    async def edit_message(self, dest, msg_id, texto, parse_mode=None, file=None):
        self.edits.append((msg_id, None if file is None else self._o_que(file)))
        return MsgFake(msg_id, com_midia=file is not None)

    async def delete_messages(self, dest, msg_id):
        self.deletes.append(msg_id)
        return afetadas(msg_id)


def instalar(c):
    modulo_client.client = c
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
        return [l for l in self.linhas if marca in l]


# ─────────────────────────────────────────────────────────────────
# Fixtures (as da frente E5.0, com a mensagem de origem real)
# ─────────────────────────────────────────────────────────────────
_SEQ = {"n": 90000}


def novo_id():
    _SEQ["n"] += 1
    return _SEQ["n"]


def norm(fonte, chat=FUMOTOM, texto="Air Fryer Mondial 4L R$ 199,90",
         oferta=None, midia_key=None):
    oferta = oferta or f"amazon|B0FOTO{novo_id()}"
    mk = midia_key if midia_key is not None else (
        f"photo:{fonte.media.photo.id}" if isinstance(fonte.media, MessageMediaPhoto)
        and hasattr(fonte.media.photo, "id") else "doc:1")
    return MensagemNormalizada(
        msg_id=novo_id(), chat=chat, texto_limpo=texto, texto_analise=texto,
        mapa={"http://o": "http://a"}, preservar=[], plat="amazon",
        sku=oferta.split("|")[1], ids_globais=[oferta.split("|")[1]],
        idents=[("amazon", oferta.split("|")[1], "produto")],
        tem_midia=True, media_obj=fonte, midia_key=mk)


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
    async def corpo():
        montada = await montar(n)
        return await enviar(montada, n, enr=derivar(n), is_edit=is_edit)
    with Captura("SISTEMA", "ENVIO") as cap:
        ok = cenario(corpo)
    return ok, cap


# ══════════════════════════════════════════════════════════════════
# 01 — REPRODUÇÃO
# ══════════════════════════════════════════════════════════════════
def test_01_reproducao_post_novo_vai_com_a_foto_da_fonte(r: Resultado):
    c = instalar(ClienteFake())
    fonte = foto_da_mensagem(ident=59384)
    n = norm(fonte)
    ok, cap = publicar(n)
    r.check(ok is True, "01.publicou")
    r.check(c.downloads == 0, "01.zero_download",
            f"downloads={c.downloads} — a foto da fonte não precisa ser baixada")
    r.check(c.envios_file == ["ref"], "01.send_file_com_a_referencia", str(c.envios_file))
    r.check(c.legendas and c.legendas[0] and "Air Fryer" in c.legendas[0],
            "01.com_a_legenda", str(c.legendas))
    r.check(c.envios_texto == [], "01.sem_mensagem_de_texto_extra", str(c.envios_texto))
    dest = c.ultimo_id
    est = db_get_post(dest)
    r.check(est is not None and est["midia_chat"] == FUMOTOM, "01.midia_chat",
            f"{est and est['midia_chat']!r}")
    r.check(g.midia_aceita_get(dest) == "photo:59384", "01.prova_de_midia",
            f"{g.midia_aceita_get(dest)!r}")
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=direta" in env[0] and "midia=sim" in env[0],
            "01.medicao_foto_direta", str(env))
    r.check(cap.com("[MIDIA_MS]") == [], "01.sem_medicao_de_download", str(cap.com("[MIDIA_MS]")))


# ══════════════════════════════════════════════════════════════════
# 02/03 — PLANO B
# ══════════════════════════════════════════════════════════════════
def test_02_recusada_baixa_uma_vez_e_publica_os_bytes(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1))
    n = norm(foto_da_mensagem(ident=61001))
    ok, cap = publicar(n)
    r.check(ok is True, "02.publicou")
    r.check(c.envios_file == ["ref", 4096], "02.ref_depois_bytes", str(c.envios_file))
    r.check(c.downloads == 1, "02.um_download", f"downloads={c.downloads}")
    r.check(c.legendas[-1] and "Air Fryer" in c.legendas[-1], "02.bytes_com_legenda")
    dest = c.ultimo_id
    r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, "02.midia_chat")
    r.check(g.midia_aceita_get(dest) == "photo:61001", "02.prova_de_midia")
    av = cap.com("FOTO_DIRETA_RECUSADA")
    r.check(len(av) == 1 and "ChatForwardsRestrictedError" in av[0], "02.aviso", str(av))
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=baixada" in env[0], "02.medicao_baixada", str(env))


def test_03_recusada_e_download_falho_sai_sem_imagem_como_antes(r: Resultado):
    c = instalar(ClienteFake(recusar_referencia=1, falha_download=True))
    n = norm(foto_da_mensagem(ident=61002))
    ok, cap = publicar(n)
    r.check(ok is True, "03.publicou")
    r.check(c.envios_file == ["ref"], "03.so_a_tentativa_direta", str(c.envios_file))
    r.check(len(c.envios_texto) == 1, "03.texto_puro", str(c.envios_texto))
    dest = c.ultimo_id
    r.check(db_get_post(dest)["midia_chat"] == "", "03.midia_chat_vazio",
            f"{db_get_post(dest)['midia_chat']!r} — o post não tem imagem")
    r.check(g.midia_aceita_get(dest) == "", "03.sem_prova_de_midia")
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=sem_imagem" in env[0], "03.medicao", str(env))


# ══════════════════════════════════════════════════════════════════
# 04/05/06 — o caminho de sempre
# ══════════════════════════════════════════════════════════════════
def test_04_protegida_baixa_como_sempre(r: Resultado):
    c = instalar(ClienteFake())
    n = norm(foto_da_mensagem(ident=61003, noforwards=True))
    ok, cap = publicar(n)
    r.check(ok is True, "04.publicou")
    r.check(c.envios_file == [4096], "04.sem_tentativa_direta", str(c.envios_file))
    r.check(c.downloads == 1, "04.um_download")
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=baixada" in env[0], "04.medicao", str(env))


def test_05_foto_pequena_segue_a_regra_do_download(r: Resultado):
    c = instalar(ClienteFake(bytes_midia=300))
    n = norm(foto_da_mensagem(ident=61004, sizes=[PhotoSize(120), PhotoSize(300)]))
    ok, _ = publicar(n)
    r.check(ok is True, "05.publicou")
    r.check("ref" not in c.envios_file, "05.sem_tentativa_direta", str(c.envios_file))
    r.check(c.downloads == 1, "05.baixou_como_sempre")
    r.check(len(c.envios_texto) == 1, "05.texto_puro_como_o_pequeno", str(c.envios_texto))


def test_06_outras_midias_seguem_o_caminho_de_sempre(r: Resultado):
    casos = [
        ("documento", MensagemFonte(MessageMediaDocument(
            document=types.SimpleNamespace(id=5)))),
        ("foto_vazia", MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty(3)))),
        ("temporaria", foto_da_mensagem(ident=61005, ttl=10)),
    ]
    for nome, fonte in casos:
        c = instalar(ClienteFake())
        n = norm(fonte, midia_key="doc:5" if nome == "documento" else None)
        ok, _ = publicar(n)
        r.check(ok is True, f"06.{nome}.publicou")
        r.check("ref" not in c.envios_file, f"06.{nome}.sem_tentativa_direta",
                str(c.envios_file))
        r.check(c.downloads == 1, f"06.{nome}.baixou", f"downloads={c.downloads}")


# ══════════════════════════════════════════════════════════════════
# 07/08 — legenda longa e nova tentativa
# ══════════════════════════════════════════════════════════════════
def test_07_legenda_longa(r: Resultado):
    longo = "Oferta " + "x" * 1100

    async def enviar_direto(c):
        foto = FotoDaFonte(Photo(70001), lambda: _baixar_fake(c))
        return await saida._enviar_msg_no_sem(longo, foto, destino="canal"), foto

    c = instalar(ClienteFake())
    msg, foto = asyncio.run(enviar_direto(c))
    r.check(c.envios_file == ["ref"] and c.legendas == [None], "07.foto_sem_legenda",
            f"{c.envios_file} {c.legendas}")
    r.check(c.envios_texto == [(longo, False)], "07.texto_em_seguida", str(c.envios_texto)[:80])
    r.check(msg is not None and msg.media is None, "07.devolve_o_texto")
    r.check(foto.via == foto_da_fonte.DIRETA and c.downloads == 0, "07.direta")

    c = instalar(ClienteFake(recusar_referencia=1))
    msg, foto = asyncio.run(enviar_direto(c))
    r.check(c.envios_file == ["ref", 4096] and c.legendas == [None, None],
            "07.recusada_bytes_sem_legenda", f"{c.envios_file} {c.legendas}")
    r.check(c.envios_texto == [(longo, False)], "07.recusada_texto_em_seguida")
    r.check(foto.via == foto_da_fonte.BAIXADA and c.downloads == 1, "07.baixada")


async def _baixar_fake(c):
    import io
    c.downloads += 1
    return io.BytesIO(b"x" * 4096)


def test_08_nova_tentativa_nao_baixa_de_novo_e_volta_a_tentar_direto(r: Resultado):
    # 1ª tentativa: referência recusada, os bytes também falham (as 2
    # formas) e o texto puro leva FloodWait → o laço de _aplicar_novo_envio
    # espera e tenta de novo; a 2ª vai direto.
    c = instalar(ClienteFake(recusar_referencia=1, falhas_bytes=2, flood_texto=1))
    n = norm(foto_da_mensagem(ident=61006))
    ok, cap = publicar(n)
    r.check(ok is True, "08.publicou")
    r.check(c.downloads == 1, "08.um_download_so", f"downloads={c.downloads}")
    r.check(c.envios_file == ["ref", 4096, 4096, "ref"], "08.sequencia", str(c.envios_file))
    dest = c.ultimo_id
    r.check(g.midia_aceita_get(dest) == "photo:61006", "08.saiu_com_a_foto")
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=direta" in env[0] and "tentativas=2" in env[0],
            "08.medicao", str(env))


# ══════════════════════════════════════════════════════════════════
# 09/10/11 — troca de imagem, renascer e a trava da edição
# ══════════════════════════════════════════════════════════════════
def _post_vivo(dest, ofertas, score, texto, lider, midia_chat):
    db_registrar_post(dest, ofertas, score, texto, "amazon", lider,
                      time.time() + VIDA_OFERTA_S, 0, midia_chat=midia_chat,
                      score_versao=V_CONTEUDO)


def test_09_troca_de_imagem_continua_com_os_bytes(r: Resultado):
    """Post publicado SEM imagem; chega a mesma oferta com foto → TROCA
    (Portão A): baixa e edita com os BYTES, exatamente como hoje."""
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0TROCA1"
    _post_vivo(dest, [oferta], 99, "texto antigo", FADA, "")
    n = norm(foto_da_mensagem(ident=61007), chat=FADA, oferta=oferta)
    ok, _ = publicar(n)
    r.check(ok is True, "09.ok")
    r.check(c.downloads == 1, "09.baixou", f"downloads={c.downloads}")
    com_file = [f for _, f in c.edits if f is not None]
    r.check(com_file == [4096], "09.editou_com_bytes", str(c.edits))
    r.check("ref" not in c.envios_file, "09.sem_referencia", str(c.envios_file))


def test_10_renascer_e_publicacao_nova_vai_direto(r: Resultado):
    c = instalar(ClienteFake())
    dest = novo_id()
    oferta = "amazon|B0RENASCE"
    _post_vivo(dest, [oferta], 10, "texto antigo", FADA, FADA)
    n = norm(foto_da_mensagem(ident=61008), chat=FADA, oferta=oferta,
             texto="a oferta voltou ao estoque R$ 50")
    ok, cap = publicar(n)
    r.check(ok is True, "10.ok")
    r.check(any("RENASCER" in l or "REATIVA" in l or "🐣" in l for l in cap.linhas),
            "10.foi_renascer", "\n".join(cap.linhas[-8:]))
    r.check(c.envios_file == ["ref"], "10.direto", str(c.envios_file))
    r.check(c.downloads == 0, "10.zero_download", f"downloads={c.downloads}")


def test_11_edicao_com_foto_da_fonte_vira_bytes(r: Resultado):
    async def corpo(c):
        dest = novo_id()
        _post_vivo(dest, [f"amazon|B0ED{dest}"], 5, "t", FADA, FADA)
        foto = FotoDaFonte(Photo(70002), lambda: _baixar_fake(c))
        res = await saida._editar_inner_no_sem(dest, "texto novo", foto,
                                                trocar_midia=True)
        return res, foto

    c = instalar(ClienteFake())
    res, foto = asyncio.run(corpo(c))
    r.check(res.ok and res.midia_aplicada, "11.editou", str(res))
    r.check([f for _, f in c.edits] == [4096], "11.com_bytes", str(c.edits))
    r.check(foto.via == foto_da_fonte.BAIXADA, "11.via_baixada")


# ══════════════════════════════════════════════════════════════════
# 12 — foto_referenciavel
# ══════════════════════════════════════════════════════════════════
def test_12_foto_referenciavel(r: Resultado):
    comum = foto_da_mensagem(ident=1)
    r.check(foto_referenciavel(comum) is comum.media.photo, "12.comum")
    prog = foto_da_mensagem(sizes=[PhotoStrippedSize(), PhotoSize(320),
                                   PhotoSizeProgressive([3000, 12000, 29948])])
    r.check(foto_referenciavel(prog) is prog.media.photo, "12.progressiva")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSizeProgressive([100, 499])]))
            is None, "12.progressiva_pequena")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(500)])) is not None,
            "12.limite_500_passa")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoSize(499)])) is None,
            "12.499_nao")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[])) is not None, "12.sem_tamanho_vai")
    r.check(foto_referenciavel(foto_da_mensagem(sizes=[PhotoStrippedSize()])) is not None,
            "12.so_miniatura_vai")
    r.check(foto_referenciavel(foto_da_mensagem(noforwards=True)) is None, "12.protegida")
    r.check(foto_referenciavel(foto_da_mensagem(ttl=5)) is None, "12.temporaria")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=PhotoEmpty()))) is None,
            "12.vazia")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaPhoto(photo=None))) is None,
            "12.sem_photo")
    r.check(foto_referenciavel(MensagemFonte(MessageMediaDocument(
        document=types.SimpleNamespace(id=1)))) is None, "12.documento")
    r.check(foto_referenciavel(MensagemFonte(None)) is None, "12.sem_midia")
    r.check(foto_referenciavel(object()) is None, "12.objeto_qualquer")
    r.check(foto_referenciavel(None) is None, "12.none")


# ══════════════════════════════════════════════════════════════════
# 13 — ESTRUTURA
# ══════════════════════════════════════════════════════════════════
def _chamadas_materializar(arv):
    """(linha, tem_referencia_True, dentro_de_if_trocar_midia) por chamada."""
    pais = {}
    for no in ast.walk(arv):
        for filho in ast.iter_child_nodes(no):
            pais[filho] = no
    out = []
    for no in ast.walk(arv):
        if isinstance(no, ast.Call) and getattr(no.func, "id", "") == "materializar_imagem":
            ref = any(k.arg == "referencia" and isinstance(k.value, ast.Constant)
                      and k.value.value is True for k in no.keywords)
            outros = [k.arg for k in no.keywords if k.arg != "referencia"]
            p, troca = pais.get(no), False
            while p is not None:
                if isinstance(p, ast.If) and "trocar_midia" in ast.unparse(p.test):
                    troca = True
                p = pais.get(p)
            out.append((no.lineno, ref, troca, outros))
    return out


def test_13_estrutura(r: Resultado):
    sitios = _chamadas_materializar(ast.parse(ler_fonte("pipeline/publicacao.py")))
    r.check(len(sitios) == 3, "13.tres_sitios", str(sitios))
    troca = [s for s in sitios if s[2]]
    novos = [s for s in sitios if not s[2]]
    r.check(len(troca) == 1 and troca[0][1] is False, "13.portao_A_sem_referencia",
            f"a troca de imagem continua com os bytes: {troca}")
    r.check(len(novos) == 2 and all(s[1] for s in novos), "13.portao_B_com_referencia",
            f"a publicação nova vai direto: {novos}")
    r.check(all(s[3] == [] for s in sitios), "13.sem_outros_parametros", str(sitios))

    arv = ast.parse(ler_fonte("pipeline/foto_da_fonte.py"))
    imports = set()
    for no in ast.walk(arv):
        if isinstance(no, ast.Import):
            imports |= {a.name.split(".")[0] for a in no.names}
        elif isinstance(no, ast.ImportFrom):
            imports.add((no.module or "").split(".")[0])
    r.check(imports <= {"__future__", "typing"}, "13.foto_da_fonte_folha", str(imports))

    saida_src = ast.parse(ler_fonte("pipeline/saida.py"))
    mods = set()
    for no in ast.walk(saida_src):
        if isinstance(no, ast.ImportFrom):
            mods.add(no.module or "")
            mods |= {f"{no.module}.{a.name}" for a in no.names}
        elif isinstance(no, ast.Import):
            mods |= {a.name for a in no.names}
    r.check(not any("montagem" in m for m in mods), "13.saida_sem_montagem", str(sorted(mods)))
    def chama(rel, nome):
        return [n.lineno for n in ast.walk(ast.parse(ler_fonte(rel)))
                if isinstance(n, ast.Call)
                and (getattr(n.func, "attr", None) == nome or getattr(n.func, "id", None) == nome)]
    r.check(chama("pipeline/foto_da_fonte.py", "download_media") == []
            and chama("pipeline/saida.py", "download_media") == []
            and chama("pipeline/saida.py", "preparar_imagem_tg") == [],
            "13.download_so_na_montagem",
            "o plano B baixa pela corrotina que a montagem entrega, nunca na saída")


# ══════════════════════════════════════════════════════════════════
# 14 — via / efetiva / cache do plano B
# ══════════════════════════════════════════════════════════════════
def test_14_via_efetiva_e_cache(r: Resultado):
    chamadas = {"n": 0}

    async def baixar_ok():
        chamadas["n"] += 1
        return b"bytes"

    async def baixar_falho():
        chamadas["n"] += 1
        return None

    f = FotoDaFonte(Photo(1), baixar_ok)
    r.check(bool(f) is True, "14.sempre_verdadeira")
    r.check(foto_da_fonte.via(f) == "pendente", "14.pendente")
    asyncio.run(f.baixar()); asyncio.run(f.baixar())
    r.check(chamadas["n"] == 1, "14.baixa_uma_vez", str(chamadas))
    r.check(f.via == foto_da_fonte.BAIXADA and foto_da_fonte.efetiva(f) is f, "14.baixada")

    chamadas["n"] = 0
    f2 = FotoDaFonte(Photo(2), baixar_falho)
    asyncio.run(f2.baixar()); asyncio.run(f2.baixar())
    r.check(chamadas["n"] == 1, "14.falho_tambem_uma_vez")
    r.check(f2.via == foto_da_fonte.SEM_IMAGEM and foto_da_fonte.efetiva(f2) is None,
            "14.sem_imagem_vale_none")

    f3 = FotoDaFonte(Photo(3), baixar_ok)
    f3.via = foto_da_fonte.DIRETA
    r.check(foto_da_fonte.efetiva(f3) is f3 and foto_da_fonte.via(f3) == "direta", "14.direta")
    r.check(foto_da_fonte.via(None) == "-" and foto_da_fonte.via(b"x") == "baixada",
            "14.via_sem_e_bytes")
    r.check(foto_da_fonte.efetiva(None) is None and foto_da_fonte.efetiva(b"x") == b"x",
            "14.efetiva_bytes")


# ══════════════════════════════════════════════════════════════════
# 15 — FloodWait na foto direto
# ══════════════════════════════════════════════════════════════════
def test_15_floodwait_na_foto_direta_espera_e_tenta_de_novo(r: Resultado):
    c = instalar(ClienteFake(flood_referencia=1))
    n = norm(foto_da_mensagem(ident=61009))
    ok, cap = publicar(n)
    r.check(ok is True, "15.publicou")
    r.check(c.downloads == 0, "15.nao_baixou_no_bloqueio", f"downloads={c.downloads}")
    r.check(c.envios_file == ["ref", "ref"], "15.so_a_foto_direta_duas_vezes",
            f"{c.envios_file} — nenhum envio extra durante o bloqueio")
    r.check(c.envios_texto == [], "15.sem_texto_puro", str(c.envios_texto))
    r.check(cap.com("FOTO_DIRETA_RECUSADA") == [], "15.nao_e_recusa")
    r.check(g.midia_aceita_get(c.ultimo_id) == "photo:61009", "15.saiu_com_a_foto")
    env = cap.com("[ENVIO_MS]")
    r.check(len(env) == 1 and "foto=direta" in env[0] and "tentativas=2" in env[0],
            "15.medicao", str(env))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "FOTO DIRETO DA FONTE · árvore real"))
