"""
Módulo 3 — Saída no destino.

Responsabilidade ÚNICA: conversar com o Telegram do grupo de destino —
enviar, editar, substituir (apagar+reenviar). I/O puro.

NÃO faz (é do orquestrador, publicacao.py):
  - db_set_estado / qualquer persistência;
  - edit_count / contadores;
  - mapas origem→destino;
  - decisão de score / janela;
  - conhecimento da identidade da oferta.

_SEM_ENVIO é consumido aqui (declarado em config, instanciado em
globals._init_globals): não é estado de negócio, é controle de
throughput / proteção de FloodWait do Telegram.

[E3.3] ESTE MÓDULO É O ÚNICO DONO DO _SEM_ENVIO
------------------------------------------------
O semáforo limita RECURSO TELEGRAM. CONSISTÊNCIA DE DOMÍNIO é dos
locks (origem → identidade → post) e não passa por aqui. As duas
responsabilidades não se misturam.

Por isso a aquisição vive na FRONTEIRA DE I/O, e não a montante:
decisão, banco, trabalho síncrono e espera por lock_post não podem
consumir vaga de envio. Antes da E3.3 a aquisição ficava em
publicacao._enviar_inner, acima de decidir() e do lock do post —
caminhos que terminam em DESCARTE gastavam vaga sem fazer uma única
chamada ao Telegram.

CONTRATO DE AQUISIÇÃO — uma operação de saída, UMA aquisição:

  PÚBLICAS (ADQUIREM o semáforo; por isso NUNCA podem ser chamadas
  de dentro de outra pública):
      _enviar_msg, conferir_envio  ([Foto direto] a publicação nova e a
                                   última procura do passo pendente)
      editar_msg
      _substituir_post_com_midia
      apagar_post                 ([Frente 8] remoção do post fundido)
      responder                   ([Comentários] resposta ao post do canal)
      operar                      (uma operação com nova tentativa)
      ler_em, ler_ids, copiar_para, apagar_em, recentes
                                  ([Canais] a mudança de canal — cada uma é
                                   UMA operação por `operar`; quem encadeia
                                   os passos é pipeline.transferencia)

  INTERNAS (NÃO adquirem; uso EXCLUSIVO de dentro de uma pública):
      _enviar_msg_no_sem
      _publicar_no_sem, _executar_no_sem, _transmitir_no_sem,
      _candidatas_no_sem, _conferir_no_sem
      _editar_inner_no_sem
      _substituir_inner_no_sem

  `operar`: UMA aquisição por tentativa; FloodWait e falha de conexão
  esperam FORA dela. Nenhum outro módulo adquire o _SEM_ENVIO.

[Canais, 15/12/2026] O post vive no principal OU no canal de cupons
(pipeline.canais): `msg_id_dest` das rotinas do POST é a CHAVE do post —
negativa no canal de cupons — e é aqui, na fronteira com o Telegram, que
ela vira (canal, id da mensagem). ANTES de qualquer operação no post
(edição, resposta, substituição, remoção), a ROTA é preparada
(`_rota`: pipeline.transferencia.preparar, fora do semáforo): a mudança de
canal em aberto vai ao desfecho que diz onde a mensagem está; rota incerta
→ a operação não sai (falha como falharia sem o canal).

asyncio.Semaphore NÃO é reentrante — e com 3 vagas a reentrada não
falha na hora: ela só trava quando 3 tarefas estiverem aninhadas ao
mesmo tempo. É um deadlock que aparece somente sob carga. Daí a regra
ser ESTRUTURAL (duas famílias de nomes) e não uma recomendação.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import time
from datetime import datetime, timedelta, timezone
from typing import NamedTuple, Optional

from telethon.errors import (FloodWaitError, MessageIdInvalidError,
                             MessageNotModifiedError, RPCError)

import config
import medicao_edicao
from config import GRUPO_DESTINO
from logger import log_out
from pipeline import apagados_pelo_worker, canais, limites_telegram
from pipeline.foto_da_fonte import FotoDaFonte
from pipeline.mensagem_montada import MensagemMontada


# Legenda de mídia no caminho de BYTES de _enviar_msg_no_sem — a
# substituição (troca de imagem). Texto maior sai como foto sem legenda e,
# em seguida, o texto numa mensagem própria (é essa que se devolve). A
# PUBLICAÇÃO NOVA não usa isto: segue o limite da conta (EnvioNovo).
LIMITE_LEGENDA = 1024


# ── [E4.0] Resultado de uma edição ────────────────────────────────
class ResultadoEdicao(NamedTuple):
    """Contrato de retorno das primitivas de edição.

    `ok`             a operação de edição concluiu.
    `midia_aplicada` o edit_message(file=) retornou sem exceção NESTA
                     tentativa. É o ÚNICO fato que prova que a mídia
                     nova entrou.

    Existe porque `ok` sozinho é ambíguo: quando o edit com mídia falha
    e exigir_imagem=False, a primitiva degrada para uma edição
    texto-only e conclui com sucesso. Tratar esse `ok` como "mídia
    aceita" criaria estado falso — pior que uma escrita redundante.

    NamedTuple pelo idioma da casa (LinksParticionados,
    LinksResolvidos): contrato tipado e desempacotável. ATENÇÃO: uma
    NamedTuple é sempre truthy — chamadores testam `.ok`, nunca o
    objeto.
    """
    ok: bool
    midia_aplicada: bool


# ── Envio ─────────────────────────────────────────────────────────
async def _enviar_msg_no_sem(texto: str, img, *,
                             destino=GRUPO_DESTINO) -> object:
    """Envia SEM adquirir _SEM_ENVIO. Use APENAS de dentro de uma
    função pública que já segura o semáforo.

    Os fallbacks internos (send_file+caption → send_file sem caption →
    send_message) fazem parte DESTA operação e ficam sob a mesma vaga.

    [Foto direto] É o caminho de BYTES da SUBSTITUIÇÃO (troca de imagem),
    inalterado. A publicação nova não passa por aqui (_publicar_no_sem).
    Uma FotoDaFonte que chegue aqui vira os bytes do plano B — a mesma
    trava da edição.

    `destino`: o canal onde o post nasce (pipeline.canais). Default: o
    canal principal."""
    from client import client
    if isinstance(img, FotoDaFonte):
        img = await img.baixar()
    if img:
        if len(texto) <= LIMITE_LEGENDA:
            try:
                return await client.send_file(destino, img, caption=texto,
                                              parse_mode="md", force_document=False)
            except Exception as e:
                log_out.warning(f"⚠️ send_file+caption: {e}")
                try:
                    await client.send_file(destino, img, force_document=False)
                    return await client.send_message(destino, texto,
                                                     parse_mode="md", link_preview=True)
                except Exception as e2:
                    log_out.warning(f"⚠️ send_file sem caption: {e2}")
        else:
            try:
                await client.send_file(destino, img, force_document=False)
                return await client.send_message(destino, texto,
                                                 parse_mode="md", link_preview=False)
            except Exception as e:
                log_out.warning(f"⚠️ send_file longo: {e}")
    return await client.send_message(destino, texto,
                                     parse_mode="md", link_preview=True)


# ─────────────────────────────────────────────────────────────────
# [Foto direto] PUBLICAÇÃO NOVA — foto + legenda, ou só o texto, UMA vez
#
# Conta COMUM (decisão do dono, 21/12/2026):
#   · o texto FINAL cabe na legenda da conta (limites_telegram: caracteres)
#     → UMA mensagem, a foto e a legenda juntas. A foto comum vai direto da
#     fonte (plano A: o Photo da mensagem de origem, sem baixar e sem subir
#     os bytes); RECUSADA de vez pelo Telegram, o plano B baixa e manda os
#     bytes;
#   · não cabe → SÓ o texto, sem baixar nada (nunca foto sem legenda +
#     texto). O Telegram recusou a legenda (MEDIA_CAPTION_TOO_LONG) → só
#     texto.
#
# ZERO DUPLICADO (revisão de 22/12/2026) — cada mensagem a publicar é um
# PASSO com UMA identidade (random_id), sorteada uma vez:
#   · toda transmissão do passo — a 1ª, as internas do Telethon (erro 500,
#     prazo do servidor, FloodWait curto, reconexão: o mesmo objeto) e as
#     nossas novas tentativas — sai com a MESMA identidade
#     (client.identidade_do_envio). Pela documentação oficial
#     (core.telegram.org/api/updates, "updateMessageID updates"), o servidor
#     deduplica pelo random_id, para o mesmo destino, de qualquer sessão da
#     conta e sem prazo: a chamada repetida DEVOLVE as mensagens da chamada
#     anterior em vez de criar outra (RANDOM_ID_DUPLICATE só enquanto a
#     anterior ainda está em processamento). Repetir o passo é, ao mesmo
#     tempo, a nova tentativa e a conferência: se já entrou, a resposta traz
#     a mensagem (updateMessageID da mesma identidade);
#   · TROCAR de requisição (plano A → plano B, foto → só texto) é outra
#     identidade — só depois de uma RECUSA DEFINITIVA: erro 400 (validação)
#     ou 403 (permissão), que o Telegram devolve ANTES de executar, e só se
#     nenhuma transmissão anterior do passo ficou incerta. Todo o resto é
#     INCERTO e repete o MESMO passo: 500 / RpcCallFail / prazo do servidor
#     (as tentativas internas do Telethon esgotadas viram ValueError), queda
#     de conexão, TypeError, ValueError, qualquer outro (a documentação manda
#     tratar código desconhecido como 500);
#   · a resposta aceita que não traz a mensagem (sem updateMessageID para a
#     identidade) é ACEITA: o passo nunca troca de plano e é repetido com a
#     mesma identidade, que devolve a mensagem;
#   · a leitura do canal (conferir_envio) é o ÚLTIMO recurso, depois das
#     tentativas: só ACHA a mensagem desta identidade, publicada a partir da
#     1ª transmissão — e só quando ela é a ÚNICA candidata que não é outro
#     post já registrado (duas iguais: nenhuma é adotada, o envio fica
#     incerto). Não achar não prova nada — nunca autoriza uma identidade nova;
#   · FloodWait sobe: quem chama (_aplicar_novo_envio) espera FORA da vaga e
#     repete o MESMO passo.
#
# ALCANCE — a identidade vive no EnvioNovo, na MEMÓRIA do processo: protege
# todas as tentativas DESTA execução. Se o processo morrer entre o Telegram
# aceitar e o banco registrar o post (milissegundos; o desligamento normal
# drena as tarefas antes — main._encerrar), uma nova passagem da mesma
# oferta depois do reinício (uma edição da fonte, por exemplo) nasce com
# OUTRA identidade e pode publicar de novo. Fechar essa janela — gravar a
# identidade antes do envio, ou derivá-la da mensagem da fonte (cuidado: o
# Telegram nunca esquece um random_id e devolveria um post já apagado) — é
# outra frente.
# ─────────────────────────────────────────────────────────────────
FOTO_DIRETA = "direta"                  # a foto da fonte, sem baixar
FOTO_BAIXADA = "baixada"                # os bytes (plano B, ou mídia que não vai direto)
FOTO_OMITIDA = "omitida_legenda"        # o texto não cabe na legenda: só o texto, de propósito
FOTO_RECUSADA = "recusada"              # o Telegram recusou a foto (direta e bytes): só o texto
FOTO_SEM_IMAGEM = "sem_imagem"          # recusada e o download falhou: só o texto
TEXTO = "texto"

# O Telegram recusou ANTES de executar: 400 (a requisição é inválida) e 403
# (a conta não pode). Nunca 420 (FloodWait: repete), 500/-503 (pode ter
# executado), 401, 406, 303 — esses não autorizam trocar de requisição.
_CODIGOS_RECUSA = (400, 403)
_CONFERE_N = 50               # mensagens do canal lidas A PARTIR da 1ª transmissão
_FOLGA_RELOGIO_S = 2          # a data do Telegram é truncada no segundo
_RECUO_LEITURA_S = 10         # a leitura começa antes (a borda da busca por data)


def _recusa_definitiva(erro: BaseException) -> bool:
    return (isinstance(erro, RPCError) and not isinstance(erro, FloodWaitError)
            and getattr(erro, "code", None) in _CODIGOS_RECUSA)


def _legenda_longa(erro: BaseException) -> bool:
    """O Telegram disse que a LEGENDA não cabe (MEDIA_CAPTION_TOO_LONG): o
    problema é o texto, não a foto — sai só o texto, sem plano B."""
    return type(erro).__name__ == "MediaCaptionTooLongError"


class EnvioIncerto(Exception):
    """A transmissão pode ter sido aceita pelo Telegram: a próxima tentativa
    procura no canal e repete o MESMO passo (a mesma identidade)."""


def _nova_identidade() -> int:
    return int.from_bytes(os.urandom(8), "big", signed=True) or 1


class Passo:
    """UMA mensagem a publicar e a identidade (random_id) de todas as suas
    transmissões. `esperado`: o texto final (o que o canal mostra);
    `foto_id`: o Photo da fonte no plano A (a mensagem publicada tem o
    mesmo); `fonte`: a FotoDaFonte do plano B."""

    __slots__ = ("rotulo", "texto", "esperado", "arquivo", "foto_id", "fonte",
                 "random_id", "desde", "transmissoes", "incerto")

    def __init__(self, rotulo: str, texto: str, esperado: str, *, arquivo=None,
                 foto_id=None, fonte=None):
        self.rotulo = rotulo
        self.texto = texto
        self.esperado = esperado
        self.arquivo = arquivo
        self.foto_id = foto_id
        self.fonte = fonte
        self.random_id = _nova_identidade()
        self.desde: Optional[datetime] = None    # antes da 1ª transmissão (UTC)
        self.transmissoes = 0
        self.incerto = False

    @property
    def com_foto(self) -> bool:
        return self.rotulo in (FOTO_DIRETA, FOTO_BAIXADA)


class EnvioNovo:
    """O estado de UMA publicação nova através das novas tentativas de
    _aplicar_novo_envio: o limite de legenda usado, como a foto saiu (ou por
    que não saiu), o passo em curso — com a identidade dele — e a mensagem
    publicada. `aceito_sem_id`: o Telegram aceitou, mas a resposta não trouxe
    a mensagem — o passo nunca troca de plano; a mesma identidade, de novo,
    devolve a mensagem."""

    __slots__ = ("limite", "foto", "legenda_tam", "passo", "mensagem",
                 "aceito_sem_id", "transmissoes", "rpc_ms")

    def __init__(self):
        self.limite = None                       # limites_telegram.Limite
        self.foto: Optional[str] = None
        self.legenda_tam: Optional[int] = None   # o texto final, em caracteres
        self.passo: Optional[Passo] = None
        self.mensagem = None
        self.aceito_sem_id = False
        self.transmissoes = 0
        self.rpc_ms: Optional[int] = None        # a transmissão aceita

    def pendente(self) -> bool:
        """Há um passo que PODE estar no canal (incerto ou aceito sem a
        mensagem) e ainda não foi achado."""
        return (self.mensagem is None and self.passo is not None
                and (self.passo.incerto or self.aceito_sem_id))

    def com_midia(self) -> bool:
        """O post saiu COM a foto: o passo da foto (direta ou bytes) foi
        aceito — ou achado no canal. Fato do caminho percorrido: o que foi
        PUBLICADO, não o que foi preparado."""
        return self.mensagem is not None and self.foto in (FOTO_DIRETA, FOTO_BAIXADA)


def _tem_midia(m) -> bool:
    media = getattr(m, "media", None)
    return media is not None and type(media).__name__ != "MessageMediaWebPage"


def _id_da_foto(m):
    return getattr(getattr(getattr(m, "media", None), "photo", None), "id", None)


def _aceitar(envio: EnvioNovo, passo: Passo, mensagem) -> object:
    envio.passo = passo
    envio.mensagem = mensagem
    if passo.com_foto:
        envio.foto = passo.rotulo
    return mensagem


async def _candidatas_no_sem(client, destino, passo: Passo) -> list:
    """LEITURA do último recurso: as mensagens do canal que podem ser a DESTA
    identidade — lidas a partir da 1ª transmissão do passo (em ordem, da
    mais antiga: uma rajada depois dela não a esconde), nossas (out=True),
    com o mesmo texto final, a mesma mídia (no plano A, o mesmo Photo) e
    data ≥ a 1ª transmissão (folga de _FOLGA_RELOGIO_S). Não conseguiu ler:
    []. Só I/O e filtro do que veio — nada de banco (roda na vaga)."""
    if passo.desde is None:
        return []
    desde = passo.desde - timedelta(seconds=_FOLGA_RELOGIO_S)
    try:
        lidas = await client.get_messages(
            destino, limit=_CONFERE_N, reverse=True,
            offset_date=desde - timedelta(seconds=_RECUO_LEITURA_S))
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [ENVIO_CONFERIDO] {passo.rotulo} — não deu para ler o canal "
                        f"({type(e).__name__}): nada sai com outra identidade")
        return []
    candidatas = []
    for m in lidas or []:
        if getattr(m, "out", None) is not True:
            continue
        data = getattr(m, "date", None)
        if data is None or data < desde:
            continue
        if (getattr(m, "message", "") or "").strip() != passo.esperado:
            continue
        if _tem_midia(m) != passo.com_foto:
            continue
        if passo.foto_id is not None and _id_da_foto(m) != passo.foto_id:
            continue
        candidatas.append(m)
    return candidatas


def _escolher(passo: Passo, candidatas: list, excluir=None):
    """ESCOLHA do último recurso, pura: a mensagem só é a desta identidade se
    for a ÚNICA candidata que sobra — `excluir(id)` tira a que já é OUTRO
    post registrado (quem chama consulta o banco, fora da vaga). Duas ou
    mais: não há prova de qual é a nossa — None, e o envio fica incerto
    (melhor sem registro do que o vínculo com o post errado)."""
    restam = [m for m in candidatas
              if excluir is None or not excluir(getattr(m, "id", None))]
    if len(restam) == 1:
        m = restam[0]
        log_out.info(f"🔎 [ENVIO_CONFERIDO] {passo.rotulo} está no canal "
                     f"(id={getattr(m, 'id', '?')}) — não sai de novo")
        return m
    if restam:
        log_out.warning(f"⚠️ [ENVIO_CONFERIDO] {passo.rotulo} ambíguo: "
                        f"{len(restam)} mensagens iguais (ids={[getattr(m, 'id', '?') for m in restam]}) "
                        f"— nenhuma é adotada; o envio fica incerto")
        return None
    log_out.info(f"🔎 [ENVIO_CONFERIDO] {passo.rotulo} não achado no canal — nada sai "
                 f"com outra identidade")
    return None


async def _conferir_no_sem(client, destino, passo: Passo, excluir=None):
    """O ÚLTIMO recurso inteiro (leitura + escolha): a mensagem DESTA
    identidade, ou None — o que NÃO prova que não saiu. conferir_envio faz
    as duas partes separadas, para o `excluir` (banco) rodar fora da vaga."""
    return _escolher(passo, await _candidatas_no_sem(client, destino, passo), excluir)


async def _transmitir_no_sem(client, destino, envio: EnvioNovo, passo: Passo):
    """UMA transmissão do passo, com a identidade dele. (Message, None) quando
    o Telegram aceitou; (None, erro) quando RECUSOU de vez (nada deste passo
    saiu). FloodWait sobe. Resultado incerto: EnvioIncerto."""
    import client as modulo_client
    if passo.desde is None:
        passo.desde = datetime.now(timezone.utc)
    arquivo = passo.arquivo
    if hasattr(arquivo, "seek"):
        arquivo.seek(0)                  # os bytes do plano B, inteiros, a cada transmissão
    passo.transmissoes += 1
    envio.transmissoes += 1
    t0 = time.monotonic()
    try:
        with modulo_client.identidade_do_envio(passo.random_id):
            if passo.com_foto:
                msg = await client.send_file(destino, arquivo, caption=passo.texto,
                                             parse_mode="md", force_document=False)
            else:
                msg = await client.send_message(destino, passo.texto,
                                                parse_mode="md", link_preview=True)
    except FloodWaitError:
        raise
    except Exception as e:
        if _recusa_definitiva(e) and not passo.incerto:
            return None, e
        passo.incerto = True
        log_out.warning(f"⚠️ [ENVIO_INCERTO] {passo.rotulo} erro={type(e).__name__} "
                        f"transmissao={passo.transmissoes} — repete a MESMA identidade (se "
                        f"já entrou, o Telegram devolve a mensagem)")
        raise EnvioIncerto(passo.rotulo) from e
    envio.rpc_ms = round((time.monotonic() - t0) * 1000)
    if msg is None:
        # Aceita sem a mensagem na resposta (sem updateMessageID desta
        # identidade): entrou — nunca troca de plano; a mesma identidade,
        # de novo, devolve a mensagem.
        envio.aceito_sem_id = True
        passo.incerto = True
        log_out.warning(f"⚠️ [ENVIO_SEM_MENSAGEM] {passo.rotulo} aceito sem a mensagem "
                        f"na resposta — repete a MESMA identidade para recebê-la")
        raise EnvioIncerto(passo.rotulo)
    return msg, None


async def _executar_no_sem(client, destino, envio: EnvioNovo, passo: Passo) -> object:
    """Transmite o passo; na RECUSA DEFINITIVA, o próximo passo do plano —
    com outra identidade, porque nada do anterior saiu: legenda recusada →
    só texto; foto direta recusada → plano B (os bytes; download falho → só
    texto); bytes recusados → só texto; texto recusado → o erro sobe."""
    while True:
        envio.passo = passo
        msg, recusa = await _transmitir_no_sem(client, destino, envio, passo)
        if msg is not None:
            return _aceitar(envio, passo, msg)
        envio.passo = None
        nome = type(recusa).__name__
        if passo.rotulo == TEXTO:
            raise recusa
        so_texto = Passo(TEXTO, passo.texto, passo.esperado)
        if _legenda_longa(recusa):
            envio.foto = FOTO_OMITIDA
            log_out.warning(f"🖼 [FOTO_OMITIDA_LEGENDA] o Telegram recusou a legenda "
                            f"({nome}) — sai só o texto")
            passo = so_texto
        elif passo.rotulo == FOTO_DIRETA:
            passo.fonte.recusa = nome
            log_out.warning(f"🖼 [FOTO_DIRETA_RECUSADA] erro={nome} — plano B: baixa e reenvia")
            arquivo = await passo.fonte.baixar()
            if arquivo is None:
                envio.foto = FOTO_SEM_IMAGEM
                passo = so_texto
            else:
                passo = Passo(FOTO_BAIXADA, passo.texto, passo.esperado, arquivo=arquivo)
        else:
            envio.foto = FOTO_RECUSADA
            log_out.warning(f"⚠️ [FOTO_RECUSADA] erro={nome} — sai só o texto")
            passo = so_texto


async def _publicar_no_sem(texto: str, img, *, destino, envio: EnvioNovo) -> object:
    """A PUBLICAÇÃO NOVA, sem adquirir _SEM_ENVIO (a pública _enviar_msg
    segura a vaga). Devolve a Message que vale como o post.

    Nova tentativa (o mesmo EnvioNovo): a mensagem já publicada é devolvida;
    o passo em curso (incerto, aceito sem a mensagem ou em FloodWait) é
    transmitido de novo com a MESMA identidade — o Telegram devolve a
    mensagem que já criou, ou a cria agora. O plano (foto ou só texto) é
    decidido UMA vez, na 1ª."""
    from client import client
    if envio.mensagem is not None:
        return envio.mensagem
    passo = envio.passo
    if passo is not None:
        return await _executar_no_sem(client, destino, envio, passo)
    analise = limites_telegram.analisar(texto)
    plano = analise[0] if analise is not None else texto.strip()
    if not img:
        return await _executar_no_sem(client, destino, envio, Passo(TEXTO, texto, plano))
    lim = envio.limite or limites_telegram.limite_da_conta(None, None)
    envio.legenda_tam = limites_telegram.tamanho(plano)
    if envio.legenda_tam > lim.valor:
        envio.foto = FOTO_OMITIDA
        log_out.info(f"🖼 [FOTO_OMITIDA_LEGENDA] legenda={envio.legenda_tam} > "
                     f"legenda_max={lim.valor} ({limites_telegram.UNIDADE}) — sai só o texto")
        return await _executar_no_sem(client, destino, envio, Passo(TEXTO, texto, plano))
    if isinstance(img, FotoDaFonte) and img.foto is not None and not img.recusa:
        passo = Passo(FOTO_DIRETA, texto, plano, arquivo=img.foto,
                      foto_id=getattr(img.foto, "id", None), fonte=img)
    else:
        arquivo = await img.baixar() if isinstance(img, FotoDaFonte) else img
        if arquivo is None:
            envio.foto = FOTO_SEM_IMAGEM
            passo = Passo(TEXTO, texto, plano)
        else:
            passo = Passo(FOTO_BAIXADA, texto, plano, arquivo=arquivo)
    return await _executar_no_sem(client, destino, envio, passo)


async def responder(msg_id_dest: int, texto: str) -> object:
    """[Comentários] Responde ao post `msg_id_dest` (a chave: no canal onde
    ele vive — pipeline.canais) —
    a mensagem do canal MARCANDO o post, como as fontes fazem ("Precinho"
    respondendo a Fritadeira). Não é o grupo de discussão vinculado: é o
    próprio canal, onde o inscrito é notificado.

    Texto PURO (parse_mode=None: o texto da fonte vai como está), sem mídia
    e sem prévia de link, NÃO silencioso (silent=False: toca para os
    inscritos). Canal não tem tópico: reply_to é só o id do post.

    PÚBLICA: adquire o _SEM_ENVIO UMA vez. Devolve a Message enviada (o id
    é a prova do fato) ou levanta."""
    from client import client
    if not await _rota(msg_id_dest):
        raise RuntimeError(f"post:{msg_id_dest} com a rota incerta (mudança de canal)")
    destino = _destino_do_post(msg_id_dest)
    async with config._SEM_ENVIO:
        return await client.send_message(
            destino, texto, reply_to=canais.real(msg_id_dest), parse_mode=None,
            link_preview=False, silent=False)


def _destino_do_canal(canal: str):
    """[Canais] O destino do Telegram do canal. O canal de cupons desligado
    não tem para onde ir: falha — nunca cai no principal."""
    destino = canais.entidade(canal)
    if destino is None:
        raise RuntimeError(f"canal {canal} desligado")
    return destino


def _destino_do_post(chave_post):
    """[Canais] O canal onde o post (a chave) vive."""
    return _destino_do_canal(canais.canal(chave_post))


async def _rota(chave_post) -> bool:
    """[Canais] Prepara a rota do post ANTES da operação (fora do
    semáforo: o preparo pode ler o Telegram por `operar`). True = pode
    operar; False = mudança de canal em aberto sem desfecho que diga onde
    a mensagem está. Import tardio: pipeline.transferencia importa daqui."""
    from pipeline import transferencia
    return await transferencia.preparar(chave_post)


async def _enviar_msg(texto: str, img, *, canal: str = canais.PRINCIPAL,
                     envio: Optional[EnvioNovo] = None) -> object:
    """Envio PÚBLICO da PUBLICAÇÃO NOVA — UMA aquisição do _SEM_ENVIO
    cobrindo a operação inteira. `canal` (pipeline.canais): onde o post
    nasce; a chave dele é canais.chave(canal, enviada.id).

    O laço de re-tentativa de _aplicar_novo_envio fica FORA: cada
    tentativa é outra operação de saída, com a própria aquisição, e leva o
    MESMO `envio` (EnvioNovo) — o limite de legenda, o plano e o passo em
    curso, com a identidade dele, atravessam as tentativas. O limite da
    conta é obtido ANTES da vaga (limites_telegram, guardado), e só quando
    há imagem e o plano ainda não foi decidido."""
    destino = _destino_do_canal(canal)
    envio = envio if envio is not None else EnvioNovo()
    if img and envio.limite is None and envio.passo is None:
        envio.limite = await limites_telegram.limite_legenda()
    async with config._SEM_ENVIO:
        return await _publicar_no_sem(texto, img, destino=destino, envio=envio)


async def conferir_envio(envio: EnvioNovo, *, canal: str = canais.PRINCIPAL,
                         excluir=None) -> object:
    """PÚBLICA: a última procura, no canal, do passo que ficou pendente
    (incerto ou aceito sem a mensagem) depois das tentativas de
    _aplicar_novo_envio. Só a LEITURA ocupa a vaga do _SEM_ENVIO; a escolha
    — e o `excluir(id)` de quem chama, que pode ler o banco — roda fora dela.
    Uma única candidata: a mensagem (vale como o post). Nenhuma ou mais de
    uma: None — e nada é transmitido."""
    if envio.mensagem is not None or not envio.pendente():
        return envio.mensagem
    from client import client
    destino = _destino_do_canal(canal)
    async with config._SEM_ENVIO:
        candidatas = await _candidatas_no_sem(client, destino, envio.passo)
    achada = _escolher(envio.passo, candidatas, excluir)
    return None if achada is None else _aceitar(envio, envio.passo, achada)


# ─────────────────────────────────────────────────────────────────
# Edição sem deadlock de semáforo.
# asyncio.Semaphore não é reentrante: se uma função que já segura
# _SEM_ENVIO chamar uma pública (que tenta o mesmo semáforo), trava.
# Por isso há duas versões:
#   - _editar_inner_no_sem: SEM semáforo, uso interno apenas
#   - editar_msg:           COM semáforo, callers externos
# ─────────────────────────────────────────────────────────────────
async def _editar_inner_no_sem(msg_id_dest: int, texto_novo: str,
                                imagem_nova=None,
                                exigir_imagem: bool = False,
                                trocar_midia: bool = True) -> ResultadoEdicao:
    """Edita mensagem sem adquirir _SEM_ENVIO. Use APENAS dentro de
    funções que já seguram o semáforo. A mensagem do POST `msg_id_dest`
    (a chave), no canal onde ele vive (pipeline.canais); sumida, pede a
    conferência.

    Com exigir_imagem=True, se a edição COM imagem falhar (post nasceu
    sem mídia), devolve False SEM editar só o texto, para o chamador cair
    no fallback de substituição (deletar+repostar).

    [FASE 1] SEPARAÇÃO CONTEÚDO × MÍDIA
    ------------------------------------
    `trocar_midia` é a AUTORIZAÇÃO EXPLÍCITA para a mídia ser tocada.
    Sem ela, `imagem_nova` é IGNORADA e a chamada edita apenas a
    legenda — a mídia publicada permanece intacta.

    Isto existe porque, no primitivo original, decidir o TEXTO
    arrastava a MÍDIA junto: passar `imagem_nova` fazia o
    edit_message usar `file=`, que SUBSTITUI a mídia do post. Não
    havia caminho para "evolui o texto, mantém a imagem".

    Default True: preserva byte-a-byte o comportamento de todo caller
    que não se pronuncia. A separação é OPT-IN de quem decide.

    Invariante: `trocar_midia=False` NUNCA altera a mídia publicada.
    Invariante: `trocar_midia=True` reproduz exatamente o comportamento
                anterior, inclusive o fallback de exigir_imagem.
    ATENÇÃO: `exigir_imagem=True` com `trocar_midia=False` é
    contraditório — sem autorização não há imagem a exigir. A Fase 2
    (política de mídia) é quem deve impedir essa combinação."""
    from client import client
    chave_post = msg_id_dest
    try:
        destino = _destino_do_post(chave_post)
    except RuntimeError as e:
        log_out.error(f"❌ edit post:{chave_post}: {e}")
        return ResultadoEdicao(False, False)
    msg_id_dest = canais.real(chave_post)
    # A mídia só entra na chamada se houver AUTORIZAÇÃO e imagem.
    midia = imagem_nova if trocar_midia else None
    # [Foto direto] A edição troca a imagem com os BYTES, como sempre: a
    # foto direto da fonte é só da publicação nova (o Portão A materializa
    # bytes). Se uma FotoDaFonte chegar aqui, vira os bytes do plano B.
    if isinstance(midia, FotoDaFonte):
        midia = await midia.baixar()
    for t in range(1, 4):
        # [E4.0] Prova de mídia, POR TENTATIVA: cada retry recomeça em
        # False. Só vira True na linha imediatamente após o
        # edit_message(file=) retornar sem exceção — nunca inferida de
        # ok, de trocar_midia, de exigir_imagem nem da existência da
        # imagem candidata.
        midia_aplicada = False
        try:
            if midia:
                try:
                    await client.edit_message(
                        destino, msg_id_dest, texto_novo,
                        parse_mode="md", file=midia,
                    )
                    midia_aplicada = True
                except MessageIdInvalidError:
                    raise                   # [Frente M] tratado abaixo (G3)
                except Exception as e_img:
                    if exigir_imagem:
                        log_out.info(
                            f"🖼 imagem não entrou (post sem mídia) "
                            f"dest_id={chave_post}: {e_img}"
                        )
                        return ResultadoEdicao(False, False)
                    await client.edit_message(
                        destino, msg_id_dest, texto_novo,
                        parse_mode="md",
                    )
            else:
                await client.edit_message(
                    destino, msg_id_dest, texto_novo,
                    parse_mode="md",
                )
            log_out.info(f"✏️ Editado | dest_id={chave_post}")
            return ResultadoEdicao(True, midia_aplicada)
        except MessageNotModifiedError:
            # Nada mudou no destino — conservadoramente, a mídia NÃO
            # foi aplicada.
            return ResultadoEdicao(True, False)
        except FloodWaitError as e:
            if e.seconds > 120:
                log_out.warning(
                    f"⚠️ FloodWait longo {e.seconds}s — abortando edição"
                )
                return ResultadoEdicao(False, False)
            await asyncio.sleep(e.seconds)
        except MessageIdInvalidError:
            # [Frente M] O Telegram não acha a mensagem. NÃO prova que o
            # dono apagou: para as tentativas e pede a conferência por id
            # (pipeline.post_apagado), que é quem decide.
            log_out.warning(f"⚠️ [EDIT_POST_SUMIU] dest_id={chave_post} — "
                            f"sem novas tentativas; conferência por id agendada")
            apagados_pelo_worker.suspeitar(chave_post, "EDICAO")
            return ResultadoEdicao(False, False)
        except Exception as e:
            log_out.error(f"❌ edit t={t}: {e}")
            if t < 3:
                await asyncio.sleep(2 ** t)
    return ResultadoEdicao(False, False)


async def editar_msg(msg_id_dest: int, texto_novo: str,
                     imagem_nova=None,
                     exigir_imagem: bool = False,
                     trocar_midia: bool = True) -> ResultadoEdicao:
    """Edição PÚBLICA — UMA aquisição do _SEM_ENVIO cobrindo a operação
    inteira: as até 3 tentativas, o backoff exponencial e o sleep de
    FloodWait desta edição ficam TODOS sob a mesma vaga (regra: o
    semáforo limita o I/O e o retry/FloodWait daquela operação).

    Assinatura idêntica à de _editar_inner_no_sem: esta função só
    acrescenta a aquisição, não interpreta nem altera parâmetro algum.
    A vaga saiu: fim da fila da edição medida em curso (medicao_edicao).
    [Canais] A rota é preparada antes; incerta, a edição falha sem sair."""
    if not await _rota(msg_id_dest):
        log_out.error(f"❌ edit post:{msg_id_dest}: rota incerta (mudança de canal em aberto)")
        return ResultadoEdicao(False, False)
    async with config._SEM_ENVIO:
        medicao_edicao.comecou()
        return await _editar_inner_no_sem(
            msg_id_dest, texto_novo, imagem_nova,
            exigir_imagem=exigir_imagem, trocar_midia=trocar_midia
        )


def exclusao_provada(resultado) -> bool:
    """[Frente M] Telethon 1.45.0, canal: delete_messages devolve
    [AffectedMessages] (um por bloco de 100); pts_count = quantas o Telegram
    apagou DE FATO. Só pts_count > 0 prova a exclusão. 0 (a mensagem já não
    existia: o dono apagou), lista vazia ou formato desconhecido não provam
    nada. Regra ÚNICA de prova de exclusão: a substituição do post e a
    mudança de canal (pipeline.transferencia) usam esta."""
    if not isinstance(resultado, (list, tuple)) or not resultado:
        return False
    total = 0
    for item in resultado:
        n = getattr(item, "pts_count", None)
        if not isinstance(n, int) or isinstance(n, bool):
            return False
        total += n
    return total > 0


def _abortar_substituicao(msg_id_dest: int, motivo: str) -> None:
    """[Frente M] Todo aborto DEPOIS do marcar() termina igual: tira a
    anotação (o worker não apagou — ou não há prova), pede a conferência
    por id e não reenvia (o caller cai para a edição comum)."""
    log_out.warning(f"⚠️ [SUBSTITUICAO_ABORTADA] post:{msg_id_dest} {motivo} — "
                    f"não reenvia; conferência por id agendada")
    apagados_pelo_worker.desmarcar(msg_id_dest)
    apagados_pelo_worker.suspeitar(msg_id_dest, "SUBSTITUICAO")
    return None


# ─────────────────────────────────────────────────────────────────
# Substituição com mídia (deletar + reenviar).
# Se delete falha, ABORTA (retorna None). O caller cai pra edição comum
# (que não duplica). Sem essa proteção, o canal duplicaria.
# ─────────────────────────────────────────────────────────────────
async def _substituir_inner_no_sem(
    msg_id_dest_antigo: int, montada: MensagemMontada,
) -> Optional[object]:
    """Apaga a mensagem antiga e reenvia com a imagem nova.

    [Canais] `msg_id_dest_antigo` é a CHAVE do post: apaga e reenvia no
    canal onde ele vive; a chave nova é canais.chave(aquele canal,
    enviada.id). A substituição NUNCA muda o post de canal: a mudança de
    canal é só a transferência recuperável (pipeline.transferencia).

    SEM adquirir _SEM_ENVIO: usa _enviar_msg_no_sem no reenvio, porque
    a vaga já é segurada pela pública _substituir_post_com_midia e
    readquiri-la aqui seria aninhamento."""
    from client import client
    try:
        destino = _destino_do_post(msg_id_dest_antigo)
        real_antigo = canais.real(msg_id_dest_antigo)
        # 1. Apaga a mensagem antiga. [Frente M] Anotada ANTES: o aviso desta
        # exclusão chega com o post ainda vivo no banco e não é do dono.
        apagados_pelo_worker.marcar(msg_id_dest_antigo)
        try:
            apagou = await client.delete_messages(destino, real_antigo)
        except FloodWaitError as e:
            if e.seconds <= 30:
                await asyncio.sleep(e.seconds)
                try:
                    apagou = await client.delete_messages(
                        destino, real_antigo,
                    )
                except Exception as e2:
                    return _abortar_substituicao(
                        msg_id_dest_antigo, f"delete 2ª tentativa: {e2}")
            else:
                return _abortar_substituicao(
                    msg_id_dest_antigo, f"FloodWait {e.seconds}s no delete")
        except Exception as e:
            return _abortar_substituicao(
                msg_id_dest_antigo, f"delete_messages: {e}")
        # [Frente M] Reenvio só com a exclusão PROVADA. pts_count 0 = a
        # mensagem já não existia (o dono apagou): reenviar ressuscitaria
        # o post apagado.
        if not exclusao_provada(apagou):
            return _abortar_substituicao(
                msg_id_dest_antigo,
                f"exclusão sem prova (retorno {type(apagou).__name__})")

        # 2. Reenvia com a imagem nova
        sent = None
        for t in range(1, 4):
            try:
                sent = await _enviar_msg_no_sem(montada.texto, montada.imagem,
                                                destino=destino)
                break
            except FloodWaitError as e:
                if e.seconds > 60:
                    log_out.warning(
                        f"⚠️ FloodWait longo {e.seconds}s — abortando reenvio"
                    )
                    return None
                await asyncio.sleep(e.seconds)
            except Exception as e:
                log_out.error(f"❌ reenvio t={t}: {e}")
                if t < 3:
                    await asyncio.sleep(2 ** t)

        if sent:
            log_out.info(
                f"🔄 [REENVIO_OK] {msg_id_dest_antigo} → {sent.id} "
                f"@{montada.chat}"
            )
        return sent
    except Exception as e:
        log_out.error(f"❌ _substituir_post_com_midia: {e}", exc_info=True)
        return None


async def _substituir_post_com_midia(
    msg_id_dest_antigo: int, montada: MensagemMontada,
) -> Optional[object]:
    """Substituição PÚBLICA — UMA aquisição do _SEM_ENVIO cobrindo
    DELETE + REPOST como UMA ÚNICA operação de Telegram.

    A vaga NÃO é solta entre o delete e o reenvio. Soltá-la alargaria a
    janela em que o post já foi apagado e ainda não foi reenviado, pelo
    tempo de espera por uma vaga — regressão inaceitável.

    A SEMÂNTICA do fallback é preservada byte a byte: quem decide se
    ele acontece continua sendo d.permite_substituir, rebaixado por
    decidir() quando a política de mídia diz PRESERVA. Esta frente só
    move a fronteira do limitador de I/O. [Canais] A rota é preparada
    antes; incerta, não substitui (o caller cai para a edição comum)."""
    if not await _rota(msg_id_dest_antigo):
        log_out.warning(f"⚠️ [SUBSTITUICAO_ABORTADA] post:{msg_id_dest_antigo} rota incerta "
                        f"(mudança de canal em aberto) — não apaga nem reenvia")
        return None
    async with config._SEM_ENVIO:
        return await _substituir_inner_no_sem(msg_id_dest_antigo, montada)


# ─────────────────────────────────────────────────────────────────
# [Frente 8] Remoção física do post FUNDIDO.
#
# Pública: UMA aquisição do _SEM_ENVIO por remoção. Não decide nada e
# não persiste nada — quem fundiu (pipeline.convergencia) é quem chama,
# SEMPRE depois do commit da fusão e fora de qualquer lock de domínio.
# Erros (FloodWait inclusive) SOBEM para o chamador, que é o dono da
# política de nova tentativa.
# ─────────────────────────────────────────────────────────────────
async def apagar_post(msg_id_dest: int) -> bool:
    """Apaga a mensagem do post (a chave: no canal onde ele vive). True
    quando o Telegram aceitou. [Canais] A rota é preparada antes; incerta,
    levanta (quem chama — a remoção — tenta de novo)."""
    from client import client
    if not await _rota(msg_id_dest):
        raise RuntimeError(f"post:{msg_id_dest} com a rota incerta (mudança de canal)")
    destino = _destino_do_post(msg_id_dest)
    apagados_pelo_worker.marcar(msg_id_dest)     # [Frente M] não é do dono
    async with config._SEM_ENVIO:
        await client.delete_messages(destino, canais.real(msg_id_dest))
    return True


# ─────────────────────────────────────────────────────────────────
# [Canais] O post que mudou de NATUREZA muda de canal (pipeline.canais).
# Uma vez por mudança: o caso medido (12/12/2026, post 46738) foi 1 em
# 7 dias. Aqui só o I/O, cada passo UMA operação por `operar` (uma
# aquisição do _SEM_ENVIO por tentativa; nunca aninhada), com o canal e o
# id EXPLÍCITOS (sem a rota da chave): a ordem dos passos, o diário que
# torna a mudança recuperável e a retomada são de pipeline.transferencia.
# ─────────────────────────────────────────────────────────────────
def _midia_copiavel(mensagem):
    """A mídia do post (foto/documento) para reuso por referência; None
    para texto puro ou prévia de link (que o Telegram gera sozinho)."""
    midia = getattr(mensagem, "media", None)
    if midia is None or type(midia).__name__ == "MessageMediaWebPage":
        return None
    return midia


async def _copiar_para(c, destino, mensagem):
    """Cópia fiel do que está no ar: texto cru + entidades de formatação
    (parse_mode=None) e a mídia por referência, sem novo upload."""
    midia = _midia_copiavel(mensagem)
    if midia is not None:
        return await c.send_file(
            destino, midia, caption=mensagem.message or "",
            formatting_entities=mensagem.entities or None, parse_mode=None,
            force_document=False)
    return await c.send_message(
        destino, mensagem.message or "",
        formatting_entities=mensagem.entities or None, parse_mode=None,
        link_preview=True)


async def ler_em(canal: str, msg_id: int):
    """A mensagem `msg_id` do `canal` (None: o Telegram não a devolveu).
    Leitura: falha de conexão tenta de novo; o resto sobe."""
    destino = _destino_do_canal(canal)
    return await operar(lambda c: c.get_messages(destino, ids=int(msg_id)))


async def ler_ids(canal: str, ids: list):
    """As mensagens `ids` do `canal`, numa chamada (até 100; o Telegram
    devolve None para o id que não existe). Leitura."""
    destino = _destino_do_canal(canal)
    return await operar(lambda c: c.get_messages(destino, ids=[int(i) for i in ids]))


async def copiar_para(canal: str, mensagem):
    """Copia `mensagem` (o que está no ar) para o `canal`; devolve a
    mensagem nova. Não sai duas vezes: falha de conexão sobe na hora."""
    destino = _destino_do_canal(canal)
    return await operar(lambda c: _copiar_para(c, destino, mensagem), conexao=False)


async def apagar_em(canal: str, msg_id: int):
    """delete_messages da mensagem `msg_id` do `canal`; devolve o retorno
    CRU (a prova é exclusao_provada). Quem chama anota antes
    (apagados_pelo_worker). Falha de conexão sobe na hora."""
    destino = _destino_do_canal(canal)
    return await operar(lambda c: c.delete_messages(destino, int(msg_id)), conexao=False)


async def recentes(canal: str, limite: int):
    """As `limite` mensagens mais novas do `canal` (leitura)."""
    destino = _destino_do_canal(canal)
    return await operar(lambda c: c.get_messages(destino, limit=int(limite)))


# ─────────────────────────────────────────────────────────────────
# Uma operação no Telegram com nova tentativa (as leituras, a cópia e a
# exclusão da mudança de canal — pipeline.transferencia — passam por aqui).
# ─────────────────────────────────────────────────────────────────
_TENTATIVAS = 3           # por operação, só para falha transitória
_FLOOD_MAX_S = 300        # FloodWait acima disso: a operação é abandonada


async def operar(op, conexao: bool = True):
    """Uma operação no Telegram sob o orçamento global de envio
    (_SEM_ENVIO). FloodWait e falha de conexão: espera FORA do semáforo
    e tenta de novo (até _TENTATIVAS); o resto sobe. `conexao=False`: a
    falha de conexão sobe na hora (operação que não pode sair duas vezes)."""
    from client import client
    for tentativa in range(1, _TENTATIVAS + 1):
        sem = config._SEM_ENVIO or contextlib.nullcontext()
        try:
            async with sem:
                medicao_edicao.comecou()       # fim da fila da edição medida
                return await op(client)
        except FloodWaitError as e:
            if e.seconds > _FLOOD_MAX_S or tentativa == _TENTATIVAS:
                raise
            espera = e.seconds
        except (ConnectionError, OSError, asyncio.TimeoutError):
            if tentativa == _TENTATIVAS or not conexao:
                raise
            espera = 2 ** tentativa
        await asyncio.sleep(espera)
