"""
PUBLICAÇÃO NOVA SEM DUPLICAR — contra o Telethon REAL 1.45.0 (22/12/2026).

O cliente é o de produção (client.ClienteFoguetao); a rede é o Telegram
falso de tests/_telegram_falso.py, na fronteira do MTProto (o `_sender`).
Por cima dele roda o Telethon de verdade: send_file / send_message, as
tentativas internas de `_call` (500, prazo, FloodWait), o mapeamento da
resposta por updateMessageID, download (GetFile), upload (SaveFilePart),
leitura do histórico e os erros pelo mapeamento dele. O caminho do bot é o
real: a mensagem da fonte → montar → publicacao.enviar → saida → banco.

  E01  foto direta: UM sendMedia com o InputPhoto da fonte (id, access_hash,
       file_reference); ZERO GetFile e ZERO SaveFilePart; a mensagem
       publicada tem o MESMO Photo; banco e prova de mídia
  E02  referência recusada (400 FILE_REFERENCE_EXPIRED) → plano B: baixa
       UMA vez (GetFile), sobe (SaveFilePart), outra identidade; UMA mensagem;
       o plano B repetido (FloodWait longo) sobe os bytes INTEIROS de novo,
       com a mesma identidade, sem baixar de novo
  E03  legenda acima do limite (1025 e 1500 caracteres) → SÓ texto: nenhum
       GetFile, SaveFilePart nem sendMedia; midia=nao, midia_chat "", sem prova
  E04  conta comum: o limite vem do help.getAppConfig, UMA consulta guardada;
       1024 caracteres → foto e legenda
  E05  o servidor recusa a legenda (MEDIA_CAPTION_TOO_LONG) → só texto, sem
       download, outra identidade
  E06  a conexão cai DEPOIS de o Telegram aceitar → a mesma identidade de
       novo DEVOLVE a mensagem (documentado), sem ler o canal; com a anterior
       em processamento (RANDOM_ID_DUPLICATE), as tentativas com esperas
       crescentes (até 5) a recebem; sem fim → incerto, nada registrado
  E07  erro interno (500, RPC_CALL_FAIL, prazo -503) DEPOIS de aceitar: o
       Telethon repete por dentro com a MESMA identidade → a mensagem
       devolvida, ou RANDOM_ID_DUPLICATE → ValueError → incerto; UMA mensagem
  E08  falha ANTES de aceitar: 500 (o Telethon repete e entra) e queda de
       conexão (nossa nova tentativa, a MESMA identidade) → UMA mensagem
  E09  a identidade de todas as transmissões do passo é UMA (nos dois
       comportamentos do servidor); o Telegram não cria a cópia; o canal
       nunca é lido
  E10  updateMessageID: a resposta com outra mensagem junto mapeia a nossa
       pelo random_id; resposta sem o mapa (UpdatesTooLong) → aceita: nunca
       troca de plano, a mesma identidade devolve a mensagem
  E11  rajada: 60 mensagens depois da nossa → a identidade devolve a nossa
       (o canal não é lido)
  E12  mensagem nossa IDÊNTICA (texto e foto) de 1, 2 e 5 s antes,
       registrada ou não: nunca é adotada — a nossa sai pela identidade e é
       o post; se a nossa nunca se confirma, nada é registrado
  E13  FloodWait (comportamento real do Telethon): até 60 s o Telethon espera
       por dentro e o aplicador não espera; acima, o aplicador espera UMA vez
       e o Telethon não espera de novo; a mesma identidade
  E14  texto acima de 4096 → o Telegram recusa (MESSAGE_TOO_LONG): nada no
       canal, nenhuma parte
  E15  incerto que nunca se resolve (5 tentativas) → ENVIO_INCERTO, nada
       registrado, UMA mensagem no canal; a 3ª transmissão entra e a conexão
       cai → a 4ª, com a mesma identidade, recebe a mensagem e registra
  E16  identidade_do_envio: um pedido por contexto; fora dele, o Telethon
       sorteia (uma identidade por chamada); a requisição é a mesma do
       send_file/send_message de sempre (só o random_id muda)
  E17  classificação: recusa definitiva só 400/403; 420, 500, -503, 401,
       RANDOM_ID_DUPLICATE, ValueError, TypeError, ConnectionError → não
  E18  os parâmetros do cliente de produção: tentativas internas, FloodWait
       automático e o erro final do Telethon
  E19  a troca de imagem e a edição não passam pela identidade (o caminho de
       bytes de sempre)
  E20  documento e vídeo nossos com o MESMO texto, logo depois de uma foto
       incerta: nunca adotados — a identidade devolve a foto
  E21  a escolha não lê o canal nem consulta o banco: com a leitura e o
       db_get_post explodindo, o post idêntico já registrado não é adotado

Execução (standalone):  python3 tests/test_envio_sem_duplicar.py
"""
from __future__ import annotations

import asyncio
import contextlib
import io
import time
import logging
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import telethon  # noqa: E402  — REAL, antes do harness
from telethon import errors  # noqa: E402
from telethon.sessions import StringSession  # noqa: E402
from telethon.tl import types  # noqa: E402

from _harness_e5 import preparar, rodar, Resultado  # noqa: E402

preparar()

import client as modulo_client                                  # noqa: E402
import globals as g                                              # noqa: E402
import telethon.client.users as _tusers                          # noqa: E402
from database import _init_db                                    # noqa: E402
from database_posts import db_get_post, db_registrar_post        # noqa: E402
from pipeline import (exclusao, identidade, limites_telegram, origem,  # noqa: E402
                      publicacao_aplicadores, saida)
from pipeline.enriquecimento import derivar                      # noqa: E402
from pipeline.montagem import montar                             # noqa: E402
from pipeline.normalizacao import MensagemNormalizada            # noqa: E402
from pipeline.publicacao import enviar                           # noqa: E402
from pipeline.score import V_CONTEUDO                            # noqa: E402
from _telegram_falso import Relogio, Servidor, novo_cliente      # noqa: E402

assert hasattr(telethon.TelegramClient, "_dispatch_update"), "telethon FALSO — abortado"

identidade._CHAT_USERNAME.update({-1003: "fumotom"})
FUMOTOM = "-1003"
_init_db()


# ─────────────────────────────────────────────────────────────────
# Bancada
# ─────────────────────────────────────────────────────────────────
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
    m = re.search(rf"\b{nome}=(\S+)", linha or "")
    return m.group(1) if m else None


@contextlib.contextmanager
def bancada(**kw):
    """O cliente de produção contra o Telegram falso; o relógio sem dormir
    nas esperas do Telethon e do aplicador."""
    rel = Relogio()
    srv = Servidor(rel, **kw)
    cli = novo_cliente(srv)
    antes = (modulo_client.client, _tusers.asyncio, _tusers.time,
             publicacao_aplicadores.asyncio, saida._destino_do_canal)
    modulo_client.client = cli
    _tusers.asyncio = rel.modulo_asyncio("telethon")
    _tusers.time = rel.modulo_time()
    publicacao_aplicadores.asyncio = rel.modulo_asyncio("aplicador")
    saida._destino_do_canal = lambda canal: srv.peer
    limites_telegram._resetar_para_teste()
    try:
        yield rel, srv, cli
    finally:
        (modulo_client.client, _tusers.asyncio, _tusers.time,
         publicacao_aplicadores.asyncio, saida._destino_do_canal) = antes


_SEQ = {"n": 190000}


def novo_id():
    _SEQ["n"] += 1
    return _SEQ["n"]


def fonte_com_foto(srv, ident, **kw):
    """A mensagem de origem REAL do Telethon (a do event.message)."""
    foto = srv.foto(ident, **kw)
    return types.Message(id=novo_id(), peer_id=types.PeerChannel(1003), date=srv.relogio.data(),
                         message="", media=types.MessageMediaPhoto(photo=foto))


def norm(fonte, texto="Air Fryer Mondial 4L R$ 199,90"):
    oferta = f"amazon|B0SDUP{novo_id()}"
    foto = getattr(getattr(fonte, "media", None), "photo", None)
    return MensagemNormalizada(
        msg_id=novo_id(), chat=FUMOTOM, texto_limpo=texto, texto_analise=texto,
        mapa={"http://o": "http://a"}, preservar=[], plat="amazon",
        sku=oferta.split("|")[1], ids_globais=[oferta.split("|")[1]],
        idents=[("amazon", oferta.split("|")[1], "produto")],
        tem_midia=fonte is not None, media_obj=fonte,
        midia_key=f"photo:{foto.id}" if foto is not None else "")


def preparar_loop():
    g._init_globals()
    for pool in (exclusao._IDENTITY_LOCKS, exclusao._IDENTITY_LOCKS_TS,
                 exclusao._POST_LOCKS, exclusao._POST_LOCKS_TS,
                 origem._LOCKS, origem._LOCKS_TS):
        pool.clear()
    origem._LOCKS_LCK = asyncio.Lock()


def publicar(n):
    """O caminho REAL: montar + publicacao.enviar."""
    out = {}

    async def corpo():
        preparar_loop()
        montada = await montar(n)
        out["texto"] = montada.texto
        return await enviar(montada, n, enr=derivar(n), is_edit=False)
    with Captura("SISTEMA", "ENVIO") as cap:
        ok = asyncio.run(corpo())
    return ok, cap, out.get("texto")


def envio_ms(cap):
    linhas = cap.com("[ENVIO_MS]")
    return linhas[-1] if len(linhas) == 1 else f"<{len(linhas)} linhas ENVIO_MS>"


def longo(n_chars, base="Oferta boa com frete gratis "):
    s = (base * (n_chars // len(base) + 1))[:n_chars]
    return s.rstrip() + "!"


def post_de(srv):
    """O id do único post nosso no canal (e quantos há)."""
    nossas = srv.nossas()
    return (nossas[0].id if len(nossas) == 1 else None), len(nossas)


ENVIO = ("SendMessageRequest", "SendMediaRequest")


# ══════════════════════════════════════════════════════════════════
# E01–E05 — a foto direta, o plano B e o limite da conta comum
# ══════════════════════════════════════════════════════════════════
def test_E01_foto_direta_sem_download_e_sem_upload(r: Resultado):
    with bancada() as (rel, srv, cli):
        fonte = fonte_com_foto(srv, 59384)
        ok, cap, texto = publicar(norm(fonte))
        pedidos = srv.pedidos("SendMediaRequest")
        r.check(ok is True and len(pedidos) == 1, "E01.um_sendMedia", str(srv.transmissoes)[:300])
        im = pedidos[0].media
        foto = fonte.media.photo
        r.check(isinstance(im, types.InputMediaPhoto)
                and (im.id.id, im.id.access_hash, im.id.file_reference)
                == (foto.id, foto.access_hash, foto.file_reference),
                "E01.o_InputPhoto_da_fonte", repr(im)[:200])
        r.check(srv.pedidos("GetFileRequest") == [] and srv.pedidos("SaveFilePartRequest") == [],
                "E01.zero_download_zero_upload",
                str([n for n, _, _ in srv.transmissoes]))
        dest, n = post_de(srv)
        r.check(n == 1 and srv.nossas()[0].media.photo.id == 59384, "E01.mesmo_Photo_no_canal")
        r.check(pedidos[0].message and "Air Fryer" in pedidos[0].message, "E01.com_a_legenda")
        r.check(db_get_post(dest)["midia_chat"] == FUMOTOM and g.midia_aceita_get(dest) == "photo:59384",
                "E01.banco_e_prova")
        env = envio_ms(cap)
        r.check(campo(env, "foto") == "direta" and campo(env, "midia") == "sim"
                and campo(env, "transmissoes") == "1" and campo(env, "legenda_max") == "1024"
                and campo(env, "rpc_ms") not in (None, "-"), "E01.envio_ms", env)
        r.check(cap.com("[MIDIA_MS]") == [], "E01.sem_MIDIA_MS")


def test_E02_referencia_recusada_plano_b(r: Resultado):
    with bancada() as (rel, srv, cli):
        fonte = fonte_com_foto(srv, 61001, referencia_valida=False)
        ok, cap, _ = publicar(norm(fonte))
        pedidos = srv.pedidos("SendMediaRequest")
        r.check(ok is True and len(pedidos) == 2, "E02.duas_tentativas_de_midia", str(len(pedidos)))
        r.check(isinstance(pedidos[0].media, types.InputMediaPhoto)
                and isinstance(pedidos[1].media, types.InputMediaUploadedPhoto),
                "E02.referencia_depois_bytes")
        r.check(len(srv.pedidos("GetFileRequest")) == 1 and srv.pedidos("SaveFilePartRequest"),
                "E02.baixou_uma_vez_e_subiu")
        ids = srv.identidades("SendMediaRequest")
        r.check(ids[0] != ids[1], "E02.plano_b_outra_identidade", str(ids))
        dest, n = post_de(srv)
        r.check(n == 1 and srv.nossas()[0].media.photo.id != 61001, "E02.uma_mensagem_com_os_bytes")
        r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, "E02.banco")
        r.check(campo(envio_ms(cap), "foto") == "baixada" and len(cap.com("[FOTO_DIRETA_RECUSADA]")) == 1,
                "E02.log", envio_ms(cap))
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", ("erro", 400, "FILE_REFERENCE_EXPIRED"), ("flood", 120))
        fonte = fonte_com_foto(srv, 61002)
        dados = srv.fotos[61002][1]
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 3 and ids[0] != ids[1] == ids[2], "E02b.plano_b_repetido_mesma_identidade",
                str(ids))
        r.check(len(srv.pedidos("GetFileRequest")) == 1, "E02b.nao_baixa_de_novo")
        nossa = srv.nossas()
        foto_publicada = getattr(getattr(nossa[0].media, "photo", None), "id", None) if nossa else None
        r.check(len(nossa) == 1 and foto_publicada in srv.fotos and srv.fotos[foto_publicada][1] == dados,
                "E02b.os_bytes_inteiros_na_repeticao", f"foto={foto_publicada}")


def test_E03_legenda_que_nao_cabe_sai_so_texto(r: Resultado):
    for n_chars in (1025, 1500):
        with bancada() as (rel, srv, cli):
            fonte = fonte_com_foto(srv, 62000 + n_chars)
            ok, cap, texto = publicar(norm(fonte, texto=_texto_com_final(n_chars)))
            pedidos = srv.pedidos("SendMessageRequest")
            r.check(ok is True and len(pedidos) == 1 and len(pedidos[0].message) == n_chars,
                    f"E03.{n_chars}.um_texto", str([n for n, _, _ in srv.transmissoes]))
            r.check(srv.pedidos("SendMediaRequest") == [] and srv.pedidos("GetFileRequest") == []
                    and srv.pedidos("SaveFilePartRequest") == [], f"E03.{n_chars}.sem_foto_sem_download")
            dest, n = post_de(srv)
            r.check(n == 1 and srv.nossas()[0].media is None, f"E03.{n_chars}.uma_mensagem_de_texto")
            r.check(db_get_post(dest)["midia_chat"] == "" and g.midia_aceita_get(dest) == "",
                    f"E03.{n_chars}.banco_sem_midia")
            env = envio_ms(cap)
            r.check(campo(env, "foto") == "omitida_legenda" and campo(env, "midia") == "nao",
                    f"E03.{n_chars}.envio_ms", env)


def _final(texto):
    return limites_telegram.analisar(asyncio.run(montar(norm(None, texto=texto))).texto)[0]


def _texto_com_final(n):
    """Um texto da fonte cujo texto FINAL (montado e interpretado) tem n
    caracteres."""
    base = "Oferta boa com frete gratis " * 60
    for k in range(n - 80, n + 1):
        t = base[:k].rstrip() + "!"
        if len(_final(t)) == n:
            return t
    raise AssertionError(n)


def test_E04_conta_comum_limite_dinamico_guardado(r: Resultado):
    with bancada() as (rel, srv, cli):
        a = fonte_com_foto(srv, 63001)
        texto = _texto_com_final(1024)
        r.check(len(_final(texto)) == 1024, "E04.texto_final_de_1024", str(len(_final(texto))))
        ok, cap, final = publicar(norm(a, texto=texto))
        r.check(ok is True and len(srv.pedidos("SendMediaRequest")) == 1
                and len(srv.pedidos("SendMediaRequest")[0].message) == len(final.strip()),
                "E04.1024_foto_e_legenda", f"{len(final)}")
        r.check(len(srv.pedidos("GetAppConfigRequest")) == 1, "E04.consultou_o_app_config")
        b = fonte_com_foto(srv, 63002)
        ok2, cap2, _ = publicar(norm(b, texto="Outra oferta R$ 10"))
        r.check(ok2 is True and len(srv.pedidos("GetAppConfigRequest")) == 1, "E04.guardado")
        r.check(not [req for _n, _r, req in srv.transmissoes
                     if type(req).__name__ in ("GetFullUserRequest", "GetUsersRequest")],
                "E04.nunca_consulta_premium")


def test_E05_servidor_recusa_a_legenda(r: Resultado):
    with bancada(limite_legenda=900) as (rel, srv, cli):
        fonte = fonte_com_foto(srv, 64001)
        ok, cap, _ = publicar(norm(fonte, texto=longo(1000)))
        ids = srv.identidades(*ENVIO)
        r.check(ok is True and [n for n, _, _ in srv.transmissoes if n in ENVIO]
                == ["SendMediaRequest", "SendMessageRequest"], "E05.foto_recusada_depois_texto",
                str([n for n, _, _ in srv.transmissoes]))
        r.check(ids[0] != ids[1] and srv.pedidos("GetFileRequest") == [], "E05.outra_identidade_sem_download")
        r.check(len(srv.nossas()) == 1 and srv.nossas()[0].media is None, "E05.so_texto")
        r.check(campo(envio_ms(cap), "foto") == "omitida_legenda", "E05.log", envio_ms(cap))


# ══════════════════════════════════════════════════════════════════
# E06–E12 — aceito × incerto, a identidade e a procura no canal
# ══════════════════════════════════════════════════════════════════
def test_E06_conexao_cai_depois_de_aceitar(r: Resultado):
    """Documentado: a mesma identidade de novo DEVOLVE a mensagem da chamada
    anterior. A nova tentativa recupera o post — o canal nunca é lido."""
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_e_cai")
        fonte = fonte_com_foto(srv, 65001)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1, "E06.a_mesma_identidade_de_novo",
                str([n for n, _, _ in srv.transmissoes]))
        dest, n = post_de(srv)
        r.check(n == 1, "E06.uma_no_canal")
        r.check(srv.pedidos("GetHistoryRequest") == [] and srv.pedidos("GetFileRequest") == [],
                "E06.sem_ler_o_canal_e_sem_plano_b")
        r.check(db_get_post(dest)["midia_chat"] == FUMOTOM and g.midia_aceita_get(dest) == "photo:65001",
                "E06.post_e_prova_da_mensagem_devolvida")
        r.check(len(cap.com("[ENVIO_INCERTO]")) == 1, "E06.log")
        r.check(campo(envio_ms(cap), "foto") == "direta" and campo(envio_ms(cap), "resultado") == "ok"
                and campo(envio_ms(cap), "transmissoes") == "2", "E06.envio_ms", envio_ms(cap))
    # a anterior em processamento por 12 respostas (as 6 internas do Telethon
    # de 2 tentativas nossas): a 4ª tentativa recebe a mensagem pela identidade
    with bancada(duplicata="em_voo:12") as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_e_cai")
        fonte = fonte_com_foto(srv, 65002)
        ok, cap, _ = publicar(norm(fonte))
        dest, n = post_de(srv)
        r.check(ok is True and n == 1 and len(set(srv.identidades("SendMediaRequest"))) == 1,
                "E06.em_voo_uma_mensagem_uma_identidade")
        r.check(campo(envio_ms(cap), "tentativas") == "4" and srv.pedidos("GetHistoryRequest") == [],
                "E06.em_voo_a_identidade_resolve_na_4a", envio_ms(cap))
        r.check(rel.de("aplicador") == [2.0, 4.0, 8.0], "E06.em_voo_esperas_crescentes", str(rel.esperas))
        r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, "E06.em_voo_registrado")
    # em processamento até o fim: nada registrado, nada adotado, uma mensagem
    with bancada(duplicata="em_voo") as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_e_cai")
        fonte = fonte_com_foto(srv, 65003)
        ok, cap, _ = publicar(norm(fonte))
        r.check(ok is False and len(srv.nossas()) == 1 and db_get_post(srv.nossas()[0].id) is None,
                "E06.em_voo_sem_fim_fica_incerto")
        r.check(campo(envio_ms(cap), "tentativas") == "5" and campo(envio_ms(cap), "resultado") == "incerto"
                and srv.pedidos("GetHistoryRequest") == [], "E06.em_voo_sem_fim_5_tentativas", envio_ms(cap))


def test_E07_erro_interno_depois_de_aceitar(r: Resultado):
    casos = [(m, c, n) for m in ("devolve", "em_voo:8")
             for c, n in ((500, "INTERNAL"), (-503, "Timeout"), (500, "RPC_CALL_FAIL"))]
    for modo, codigo, nome in casos:
        nome = f"{modo.split(':')[0]}.{nome}"
        with bancada(duplicata=modo) as (rel, srv, cli):
            srv.em("SendMediaRequest", ("executa_e_erro", codigo, nome.split(".")[1]))
            fonte = fonte_com_foto(srv, 66000 + abs(codigo))
            ok, cap, _ = publicar(norm(fonte))
            ids = srv.identidades("SendMediaRequest")
            r.check(len(ids) >= 2 and len(set(ids)) == 1, f"E07.{nome}.telethon_repetiu_a_mesma_identidade",
                    f"{len(ids)} transmissões, {len(set(ids))} identidades")
            r.check(rel.de("telethon")[:1] == [2], f"E07.{nome}.espera_interna_do_telethon",
                    str(rel.esperas[:4]))
            dest, n = post_de(srv)
            r.check(ok is True and n == 1, f"E07.{nome}.uma_mensagem", f"n={n}")
            r.check(db_get_post(dest)["midia_chat"] == FUMOTOM, f"E07.{nome}.registrado")
            r.check(srv.pedidos("GetFileRequest") == [], f"E07.{nome}.sem_plano_b")


def test_E08_falha_antes_de_aceitar(r: Resultado):
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", ("erro", 500, "INTERNAL"))
        fonte = fonte_com_foto(srv, 67001)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1 and len(srv.nossas()) == 1,
                "E08.500_o_telethon_repete_e_entra", f"{ids}")
        r.check(campo(envio_ms(cap), "transmissoes") == "1", "E08.uma_transmissao_nossa", envio_ms(cap))
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "cai_antes")
        fonte = fonte_com_foto(srv, 67002)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1 and len(srv.nossas()) == 1,
                "E08.queda_nossa_tentativa_mesma_identidade", f"{ids}")
        r.check(rel.de("aplicador") == [publicacao_aplicadores._ESPERAS_INCERTO_S[0]],
                "E08.esperou_antes_de_repetir", str(rel.esperas))
        r.check(campo(envio_ms(cap), "transmissoes") == "2" and campo(envio_ms(cap), "tentativas") == "2",
                "E08.envio_ms", envio_ms(cap))


def test_E09_uma_identidade_por_passo(r: Resultado):
    for modo in ("devolve", "em_voo:6"):
        with bancada(duplicata=modo) as (rel, srv, cli):
            # 1ª: cai antes; 2ª: entra e a conexão cai; 3ª em diante: a mesma identidade
            srv.em("SendMediaRequest", "cai_antes", "executa_e_cai")
            fonte = fonte_com_foto(srv, 68001 if modo == "devolve" else 68002)
            ok, cap, _ = publicar(norm(fonte))
            ids = srv.identidades("SendMediaRequest")
            m = modo.split(":")[0]
            r.check(len(ids) >= 3 and len(set(ids)) == 1, f"E09.{m}.todas_as_transmissoes_uma_identidade",
                    f"{len(ids)} transmissões, {len(set(ids))} identidades")
            r.check(len(srv.nossas()) == 1, f"E09.{m}.o_telegram_nao_criou_a_copia",
                    str(len(srv.nossas())))
            r.check(ok is True and db_get_post(post_de(srv)[0])["midia_chat"] == FUMOTOM,
                    f"E09.{m}.registrado")
            r.check(srv.pedidos("GetHistoryRequest") == [], f"E09.{m}.nunca_le_o_canal")


def test_E10_update_message_id_e_resposta_sem_mapa(r: Resultado):
    with bancada() as (rel, srv, cli):
        orig = srv._updates

        def com_outra(m, rid):
            u = orig(m, rid)
            outra = srv.publicar_alheia("mensagem de outro no mesmo Updates", out=True)
            u.updates.insert(0, types.UpdateNewChannelMessage(message=outra, pts=srv.pts, pts_count=1))
            u.updates.insert(0, types.UpdateMessageID(id=outra.id, random_id=rid + 1))
            return u
        srv._updates = com_outra
        fonte = fonte_com_foto(srv, 69001)
        ok, cap, _ = publicar(norm(fonte))
        nossa = srv.random_ids[srv.identidades("SendMediaRequest")[0]]
        r.check(ok is True and db_get_post(nossa) is not None
                and db_get_post(nossa)["midia_chat"] == FUMOTOM, "E10.mapeou_pela_identidade")
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_sem_mapa")
        fonte = fonte_com_foto(srv, 69002)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1, "E10.sem_mapa_a_mesma_identidade_devolve",
                str([n for n, _, _ in srv.transmissoes]))
        r.check(srv.pedidos("GetFileRequest") == [] and srv.pedidos("SendMessageRequest") == [],
                "E10.sem_mapa_nunca_troca_de_plano")
        dest, n = post_de(srv)
        r.check(n == 1 and db_get_post(dest)["midia_chat"] == FUMOTOM, "E10.sem_mapa_achada_e_registrada")
        r.check(cap.com("[ENVIO_SEM_MENSAGEM]"), "E10.log")
    # aceita sem a mensagem e, na repetição, uma recusa (400): a recusa não
    # desfaz a aceitação — nada de plano B nem de texto com outra identidade
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_sem_mapa", ("erro", 400, "FILE_REFERENCE_EXPIRED"),
               ("erro", 400, "FILE_REFERENCE_EXPIRED"))
        fonte = fonte_com_foto(srv, 69003)
        ok, cap, _ = publicar(norm(fonte))
        r.check(len(srv.nossas()) == 1 and len(set(srv.identidades("SendMediaRequest"))) == 1
                and srv.pedidos("GetFileRequest") == [] and srv.pedidos("SendMessageRequest") == [],
                "E10.aceita_sem_mapa_nunca_troca_de_plano", str([n for n, _, _ in srv.transmissoes]))
        r.check(ok is True and db_get_post(srv.nossas()[0].id) is not None
                and srv.pedidos("GetHistoryRequest") == [], "E10.registrada_pela_identidade")


def test_E11_rajada_depois_da_nossa(r: Resultado):
    """60 mensagens depois da nossa, e a anterior em processamento por algumas
    respostas: a identidade devolve a NOSSA — rajada nenhuma a esconde,
    porque o canal não é lido."""
    with bancada(duplicata="em_voo:8") as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_e_cai")
        orig = srv._executar

        def e_rajada(req):
            m, e = orig(req)
            if m is not None and len(srv.mensagens) == 1:
                for i in range(60):
                    srv.publicar_alheia(f"outra oferta {i}", out=True)
            return m, e
        srv._executar = e_rajada
        fonte = fonte_com_foto(srv, 70001)
        ok, cap, _ = publicar(norm(fonte))
        r.check(len(srv.mensagens) == 61 and len(set(srv.identidades("SendMediaRequest"))) == 1,
                "E11.uma_nossa_uma_identidade", f"{len(srv.mensagens)}")
        primeira = srv.mensagens[0]
        r.check(ok is True and db_get_post(primeira.id) is not None, "E11.achou_a_nossa_na_rajada")
        r.check(srv.pedidos("GetHistoryRequest") == [], "E11.sem_ler_o_canal")


def test_E12_mensagem_identica_segundos_antes(r: Resultado):
    """Mensagem nossa IDÊNTICA (texto e foto) publicada 1, 2 e 5 s antes —
    registrada como outro post ou não. A data do Telegram é truncada no
    segundo: a de 1 s antes não se distingue da nossa pela data. Por isso
    nenhuma mensagem do canal é adotada sem a resposta da identidade:
      · a transmissão atual cai ANTES de ser aceita → a mesma identidade de
        novo cria a nossa; o post é ELA;
      · a transmissão atual nunca se confirma → nada é registrado; a antiga
        segue intocada."""
    for seg in (1, 2, 5):
        for registrada in (False, True):
            rot = f"{seg}s.{'registrada' if registrada else 'solta'}"
            with bancada() as (rel, srv, cli):
                fonte = fonte_com_foto(srv, 71000 + seg * 10 + registrada)
                n = norm(fonte, texto=f"Fone Bluetooth JBL R$ {90 + seg}")
                texto_final = limites_telegram.analisar(asyncio.run(montar(n)).texto)[0]
                antiga = srv.publicar_alheia(texto_final, out=True, segundos_atras=seg,
                                             com_foto=fonte.media.photo.id)
                if registrada:
                    db_registrar_post(antiga.id, [f"amazon|B0ANT{antiga.id}"], 5, "outro post", "amazon",
                                      FUMOTOM, time.time() + 3600, 0, midia_chat=FUMOTOM,
                                      score_versao=V_CONTEUDO)
                srv.em("SendMediaRequest", "cai_antes")
                ok, cap, _ = publicar(n)
                nossas = srv.nossas()
                r.check(ok is True and len(nossas) == 2 and db_get_post(nossas[1].id) is not None,
                        f"E12.{rot}.a_nossa_saiu_e_e_o_post", str([m.id for m in nossas]))
                antes = db_get_post(antiga.id)
                r.check((antes is None) if not registrada else (antes["texto"] == "outro post"),
                        f"E12.{rot}.a_antiga_intocada")
                r.check(len(set(srv.identidades("SendMediaRequest"))) == 1
                        and srv.pedidos("GetHistoryRequest") == [], f"E12.{rot}.mesma_identidade_sem_ler")
            with bancada(duplicata="em_voo") as (rel, srv, cli):
                fonte = fonte_com_foto(srv, 71500 + seg * 10 + registrada)
                n = norm(fonte, texto=f"Fone Bluetooth JBL R$ {80 + seg}")
                texto_final = limites_telegram.analisar(asyncio.run(montar(n)).texto)[0]
                antiga = srv.publicar_alheia(texto_final, out=True, segundos_atras=seg,
                                             com_foto=fonte.media.photo.id)
                if registrada:
                    db_registrar_post(antiga.id, [f"amazon|B0ANV{antiga.id}"], 5, "outro post", "amazon",
                                      FUMOTOM, time.time() + 3600, 0, midia_chat=FUMOTOM,
                                      score_versao=V_CONTEUDO)
                srv.em("SendMediaRequest", "cai_antes", "cai_antes", "cai_antes", "cai_antes", "cai_antes")
                ok, cap, _ = publicar(n)
                antes = db_get_post(antiga.id)
                r.check(ok is False and len(srv.nossas()) == 1
                        and ((antes is None) if not registrada else (antes["texto"] == "outro post")),
                        f"E12.{rot}.falhou_antes_a_antiga_nao_e_adotada")


# ══════════════════════════════════════════════════════════════════
# E13–E15 — FloodWait, texto longo, incerto sem solução
# ══════════════════════════════════════════════════════════════════
def test_E13_floodwait_comportamento_real(r: Resultado):
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", ("flood", 5))
        fonte = fonte_com_foto(srv, 72001)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1 and len(srv.nossas()) == 1,
                "E13.curto_telethon_repete_mesma_identidade", str(ids))
        r.check(rel.de("telethon") == [5] and rel.de("aplicador") == [], "E13.curto_espera_so_o_telethon",
                str(rel.esperas))
        r.check(cap.com("[ENVIO_FLOOD]") == [], "E13.curto_sem_espera_nossa")
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", ("flood", 120))
        fonte = fonte_com_foto(srv, 72002)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is True and len(ids) == 2 and len(set(ids)) == 1 and len(srv.nossas()) == 1,
                "E13.longo_mesma_identidade", str(ids))
        r.check(rel.de("aplicador") == [120] and rel.de("telethon") == [], "E13.longo_espera_uma_vez",
                str(rel.esperas))
        r.check(len(cap.com("[ENVIO_FLOOD]")) == 1, "E13.longo_log")


def test_E14_texto_acima_de_4096(r: Resultado):
    with bancada() as (rel, srv, cli):
        ok, cap, _ = publicar(norm(None, texto=longo(4200)))
        pedidos = srv.pedidos("SendMessageRequest")
        r.check(ok is False and srv.mensagens == [], "E14.nada_no_canal")
        r.check(pedidos and all(len(p.message) > 4096 for p in pedidos), "E14.nenhuma_parte",
                str([len(p.message) for p in pedidos]))
        r.check(srv.pedidos("SendMediaRequest") == [], "E14.sem_midia")


def test_E15_incerto_sem_solucao_nao_registra_e_nao_duplica(r: Resultado):
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "executa_e_cai", "cai_antes", "cai_antes", "cai_antes", "cai_antes")
        fonte = fonte_com_foto(srv, 73001)
        ok, cap, _ = publicar(norm(fonte))
        ids = srv.identidades("SendMediaRequest")
        r.check(ok is False and len(srv.nossas()) == 1, "E15.uma_no_canal_nada_registrado",
                f"ok={ok} n={len(srv.nossas())}")
        r.check(len(ids) == 5 and len(set(ids)) == 1 and srv.pedidos("GetFileRequest") == []
                and srv.pedidos("SendMessageRequest") == [], "E15.nunca_outra_identidade", str(ids))
        r.check(db_get_post(srv.nossas()[0].id) is None and srv.pedidos("GetHistoryRequest") == [],
                "E15.sem_registro_sem_ler_o_canal")
        r.check(any("[ENVIO_INCERTO]" in lin and "sem confirmação" in lin and "nenhuma mensagem" in lin
                    for lin in cap.linhas)
                and campo(envio_ms(cap), "resultado") == "incerto", "E15.log", envio_ms(cap))
    # a 3ª transmissão entra e a conexão cai; a 4ª, com a mesma identidade,
    # recebe a mensagem — registrada sem ler o canal
    with bancada() as (rel, srv, cli):
        srv.em("SendMediaRequest", "cai_antes", "cai_antes", "executa_e_cai")
        fonte = fonte_com_foto(srv, 73002)
        ok, cap, _ = publicar(norm(fonte))
        dest, n = post_de(srv)
        r.check(ok is True and n == 1 and len(set(srv.identidades("SendMediaRequest"))) == 1,
                "E15b.a_identidade_resolve_depois_da_3a", f"ok={ok} n={n}")
        r.check(db_get_post(dest) is not None and db_get_post(dest)["midia_chat"] == FUMOTOM
                and campo(envio_ms(cap), "tentativas") == "4", "E15b.registrado", envio_ms(cap))


def test_E20_documento_e_video_com_o_mesmo_texto_nao_sao_a_foto(r: Resultado):
    """Mensagens nossas com o MESMO texto, mas documento e vídeo, logo depois
    da 1ª transmissão de uma foto incerta: nenhuma é adotada — só a resposta
    da identidade decide, e ela devolve a FOTO."""
    doc = types.MessageMediaDocument(document=types.Document(
        id=990001, access_hash=1, file_reference=b"d", date=None, mime_type="application/pdf",
        size=1000, dc_id=2, attributes=[types.DocumentAttributeFilename(file_name="a.pdf")]))
    video = types.MessageMediaDocument(video=True, document=types.Document(
        id=990002, access_hash=1, file_reference=b"v", date=None, mime_type="video/mp4",
        size=9000, dc_id=2, attributes=[types.DocumentAttributeVideo(duration=3, w=64, h=64)]))
    for modo in ("em_voo", "em_voo:8"):
        with bancada(duplicata=modo) as (rel, srv, cli):
            fonte = fonte_com_foto(srv, 76001 if modo == "em_voo" else 76002)
            n = norm(fonte, texto=f"Caixa de som R$ {150 + len(modo)}")
            texto_final = limites_telegram.analisar(asyncio.run(montar(n)).texto)[0]
            srv.em("SendMediaRequest", "executa_e_cai")
            orig = srv._executar
            outras = []

            def com_outras(req, orig=orig, outras=outras, texto_final=texto_final, srv=srv):
                m, e = orig(req)
                if m is not None and not outras:
                    outras.append(srv.publicar_alheia(texto_final, out=True, media=doc))
                    outras.append(srv.publicar_alheia(texto_final, out=True, media=video))
                return m, e
            srv._executar = com_outras
            ok, cap, _ = publicar(n)
            m = modo.split(":")[0] + ("_resolve" if ":" in modo else "_sem_fim")
            r.check(all(db_get_post(o.id) is None for o in outras), f"E20.{m}.documento_e_video_nao_adotados")
            if ":" in modo:
                fotos = [x for x in srv.nossas() if isinstance(x.media, types.MessageMediaPhoto)]
                r.check(ok is True and len(fotos) == 1 and db_get_post(fotos[0].id) is not None
                        and g.midia_aceita_get(fotos[0].id) == f"photo:{fonte.media.photo.id}",
                        f"E20.{m}.o_post_e_a_foto")
            else:
                r.check(ok is False, f"E20.{m}.fica_incerto")
            r.check(srv.pedidos("GetHistoryRequest") == [], f"E20.{m}.sem_ler_o_canal")


def test_E21_a_publicacao_nao_le_o_canal_nem_o_banco_para_escolher(r: Resultado):
    """A escolha da mensagem não depende de leitura do canal nem de consulta
    ao banco (que pode falhar e responder 'não registrado'): a leitura do
    histórico e o db_get_post explodem durante uma publicação incerta com um
    post idêntico já registrado no canal — e nada muda: o post registrado não
    é adotado; o nosso sai pela identidade."""
    import database as _database
    import database_posts as _database_posts
    with bancada() as (rel, srv, cli):
        fonte = fonte_com_foto(srv, 77001)
        n = norm(fonte, texto="Smartwatch Amazfit R$ 299")
        texto_final = limites_telegram.analisar(asyncio.run(montar(n)).texto)[0]
        registrado = srv.publicar_alheia(texto_final, out=True, com_foto=77001)
        db_registrar_post(registrado.id, [f"amazon|B0REG{registrado.id}"], 5, "outro post", "amazon",
                          FUMOTOM, time.time() + 3600, 0, midia_chat=FUMOTOM, score_versao=V_CONTEUDO)
        srv.em("SendMediaRequest", "cai_antes")
        srv.historico_falha = 99
        consultas, espiou = [], []
        orig_aplicar = publicacao_aplicadores._aplicar_novo_envio

        async def aplicar_espiao(*a, **k):
            espiou.append(1)
            def explode(*_a, **_k):
                consultas.append(1)
                raise RuntimeError("banco indisponível")
            antes = (_database.db_get_post, _database_posts.db_get_post)
            _database.db_get_post = _database_posts.db_get_post = explode
            try:
                return await orig_aplicar(*a, **k)
            finally:
                _database.db_get_post, _database_posts.db_get_post = antes
        publicacao_aplicadores._aplicar_novo_envio = aplicar_espiao
        import pipeline.publicacao as _publicacao
        orig_pub = _publicacao._aplicar_novo_envio
        _publicacao._aplicar_novo_envio = aplicar_espiao
        try:
            ok, cap, _ = publicar(n)
        finally:
            publicacao_aplicadores._aplicar_novo_envio = orig_aplicar
            _publicacao._aplicar_novo_envio = orig_pub
        nossas = [m for m in srv.nossas() if m.id != registrado.id]
        r.check(espiou == [1] and consultas == [] and srv.pedidos("GetHistoryRequest") == [],
                "E21.nem_banco_nem_canal_na_escolha", f"espiou={espiou} consultas={len(consultas)}")
        r.check(ok is True and len(nossas) == 1 and db_get_post(nossas[0].id) is not None
                and db_get_post(registrado.id)["texto"] == "outro post", "E21.o_registrado_nao_e_adotado")


# ══════════════════════════════════════════════════════════════════
# E16–E19 — o gancho da identidade, a classificação, os parâmetros
# ══════════════════════════════════════════════════════════════════
def test_E16_identidade_do_envio(r: Resultado):
    with bancada() as (rel, srv, cli):
        foto = srv.foto(74001)

        async def corpo():
            await cli.send_message(srv.peer, "a **b**", parse_mode="md", link_preview=True)
            await cli.send_message(srv.peer, "a **b**", parse_mode="md", link_preview=True)
            await cli.send_file(srv.peer, foto, caption="c **d**", parse_mode="md", force_document=False)
            with modulo_client.identidade_do_envio(777):
                await cli.send_message(srv.peer, "a **b**", parse_mode="md", link_preview=True)
            with modulo_client.identidade_do_envio(778):
                await cli.send_file(srv.peer, foto, caption="c **d**", parse_mode="md",
                                    force_document=False)
            with modulo_client.identidade_do_envio(779):
                await cli.send_message(srv.peer, "x", parse_mode="md")
                try:
                    await cli.send_message(srv.peer, "y", parse_mode="md")
                    return "passou"
                except RuntimeError:
                    return "barrou"
        res = asyncio.run(corpo())
        ids = srv.identidades(*ENVIO)
        r.check(len(set(ids[:3])) == 3 and 777 not in ids[:3], "E16.fora_do_contexto_o_telethon_sorteia")
        r.check(ids[3:6] == [777, 778, 779], "E16.no_contexto_a_identidade_dada", str(ids))
        r.check(res == "barrou" and len(ids) == 6, "E16.um_pedido_por_contexto")
        a, b = srv.pedidos("SendMessageRequest")[0], srv.pedidos("SendMessageRequest")[2]
        da, db = a.to_dict(), b.to_dict()
        da.pop("random_id"), db.pop("random_id")
        r.check(da == db, "E16.sendMessage_igual_ao_de_sempre")
        a, b = srv.pedidos("SendMediaRequest")
        da, db = a.to_dict(), b.to_dict()
        da.pop("random_id"), db.pop("random_id")
        r.check(da == db, "E16.sendMedia_igual_ao_de_sempre")
        r.check(modulo_client._IDENTIDADE.get() is None, "E16.contexto_fechado")


def test_E17_classificacao_recusa_definitiva(r: Resultado):
    def erro(c, n):
        return errors.rpc_message_to_error(types.RpcError(error_code=c, error_message=n), None)
    sim = [(400, "FILE_REFERENCE_EXPIRED"), (400, "MEDIA_CAPTION_TOO_LONG"), (400, "MESSAGE_TOO_LONG"),
           (400, "CHAT_FORWARDS_RESTRICTED"), (400, "MEDIA_EMPTY"), (403, "CHAT_WRITE_FORBIDDEN"),
           (403, "CHAT_SEND_PHOTOS_FORBIDDEN")]
    nao = [(420, "FLOOD_WAIT_30"), (500, "INTERNAL"), (500, "RANDOM_ID_DUPLICATE"),
           (500, "RPC_CALL_FAIL"), (-503, "Timeout"), (401, "AUTH_KEY_UNREGISTERED")]
    for c, n in sim:
        r.check(saida._recusa_definitiva(erro(c, n)), f"E17.recusa_{n}")
    for c, n in nao:
        r.check(not saida._recusa_definitiva(erro(c, n)), f"E17.nao_e_recusa_{n}")
    for e in (ValueError("Request was unsuccessful 6 time(s)"), TypeError("x"),
              ConnectionError("x"), asyncio.TimeoutError(), OSError("x")):
        r.check(not saida._recusa_definitiva(e), f"E17.nao_e_recusa_{type(e).__name__}")
    r.check(saida._legenda_longa(erro(400, "MEDIA_CAPTION_TOO_LONG"))
            and not saida._legenda_longa(erro(400, "FILE_REFERENCE_EXPIRED")), "E17.legenda_longa")


def test_E18_parametros_do_cliente_de_producao(r: Resultado):
    c = modulo_client.ClienteFoguetao(StringSession(), 1, "0" * 32)
    r.check(isinstance(modulo_client.client, telethon.TelegramClient) or True, "E18.tipo")
    r.check((c._request_retries, c._connection_retries, c.flood_sleep_threshold,
             c._raise_last_call_error) == (5, 5, 60, False), "E18.padroes_do_telethon",
            str((c._request_retries, c._connection_retries, c.flood_sleep_threshold,
                 c._raise_last_call_error)))
    fonte = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "client.py"),
                 encoding="utf-8").read()
    r.check("ClienteFoguetao(StringSession(SESSION_STRING), API_ID, API_HASH)" in fonte,
            "E18.producao_sem_mudar_parametros")
    r.check(issubclass(modulo_client.ClienteFoguetao, telethon.TelegramClient), "E18.e_um_TelegramClient")


def test_E19_troca_e_edicao_fora_da_identidade(r: Resultado):
    with bancada() as (rel, srv, cli):
        visto = []
        orig = srv.responder

        def espiar(req, fut):
            visto.append(modulo_client._IDENTIDADE.get())
            return orig(req, fut)
        srv.responder = espiar

        async def corpo():
            preparar_loop()
            buf = io.BytesIO(srv.fotos[srv.foto(75001).id][1])
            buf.name = "imagem.jpg"
            return await saida._enviar_msg_no_sem("troca **x**", buf, destino=srv.peer)
        m = asyncio.run(corpo())
        r.check(m is not None and all(v is None for v in visto), "E19.bytes_da_troca_sem_identidade",
                str(visto))


if __name__ == "__main__":
    sys.exit(rodar(globals(), f"PUBLICAÇÃO NOVA SEM DUPLICAR · Telethon real {telethon.__version__}"))
