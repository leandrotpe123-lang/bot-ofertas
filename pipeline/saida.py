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
      _enviar_msg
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
# [Foto direto] PUBLICAÇÃO NOVA — foto + legenda, ou só o texto
#
# Conta COMUM (decisão do dono, 21/12/2026):
#   · o texto FINAL cabe na legenda da conta (limites_telegram: o valor e a
#     unidade da fonte) → UMA mensagem, a foto e a legenda juntas. A foto
#     comum vai direto da fonte (plano A, sem baixar); RECUSADA pelo
#     Telegram, o plano B baixa e manda os bytes;
#   · não cabe → SÓ o texto, sem baixar nada (nunca foto sem legenda +
#     texto). Texto acima do limite de mensagem: partes;
#   · RECUSA × INCERTO: só o erro que o Telegram RESPONDEU (RPCError) ou que
#     o Telethon levantou ANTES de mandar (TypeError, ValueError) prova que
#     nada saiu. Queda de conexão, prazo estourado ou qualquer outro erro é
#     INCERTO: o Telegram pode ter aceitado. Nada sai de novo — nem o plano
#     B, nem a mesma mensagem — antes de CONFERIR no canal (_conferir_no_sem:
#     as últimas mensagens); sem conseguir conferir, não reenvia;
#   · FloodWait sobe na hora: quem chama (_aplicar_novo_envio) espera o
#     prazo e tenta de novo, com o MESMO EnvioNovo — nada que o Telegram já
#     aceitou sai de novo.
# ─────────────────────────────────────────────────────────────────
FOTO_DIRETA = "direta"                  # a foto da fonte, sem baixar
FOTO_BAIXADA = "baixada"                # os bytes (plano B, ou mídia que não vai direto)
FOTO_OMITIDA = "omitida_legenda"        # o texto não cabe na legenda: só o texto, de propósito
FOTO_RECUSADA = "recusada"              # o Telegram recusou a foto (direta e bytes): só o texto
FOTO_SEM_IMAGEM = "sem_imagem"          # recusada e o download falhou: só o texto
_SO_TEXTO = (FOTO_OMITIDA, FOTO_RECUSADA, FOTO_SEM_IMAGEM)
TEXTO = "texto"

# O Telegram RESPONDEU com erro, ou o Telethon recusou ANTES de mandar:
# nada saiu. Todo o resto é incerto.
_ERROS_SEGUROS = (RPCError, TypeError, ValueError)
_CONFERE_N = 20               # últimas mensagens do canal lidas para conferir
_FOLGA_RELOGIO_S = 30         # a mensagem conferida é desta tentativa (data ≥ início − folga)


def _legenda_longa(erro: str) -> bool:
    """O Telegram disse que a LEGENDA não cabe (MEDIA_CAPTION_TOO_LONG): o
    problema é o texto, não a foto — sai só o texto, sem plano B."""
    return erro == "MediaCaptionTooLongError"


class EnvioIncerto(Exception):
    """O envio pode ter sido aceito pelo Telegram: nada sai de novo antes de
    conferir no canal (EnvioNovo.incerto guarda o que conferir)."""


class EnvioNovo:
    """O estado de UMA publicação nova através das novas tentativas de
    _aplicar_novo_envio: o limite de legenda usado, como a foto saiu (ou por
    que não saiu), as partes do texto — com quantas o Telegram já aceitou,
    que nunca saem de novo — e o envio INCERTO a conferir. `primeira` é a
    mensagem que vale como o post quando o post é só texto (a 1ª parte)."""

    __slots__ = ("limite", "foto", "legenda_tam", "partes", "aceitas", "primeira",
                 "ids", "incerto")

    def __init__(self):
        self.limite = None                       # limites_telegram.Limite
        self.foto: Optional[str] = None
        self.legenda_tam: Optional[int] = None   # o texto final na unidade do limite
        self.partes: list = []                   # (a enviar, entidades|None, esperado no canal)
        self.aceitas = 0
        self.primeira = None
        self.ids: list = []
        self.incerto: Optional[tuple] = None     # (rótulo, esperado, com_midia, desde)

    def aceitar(self, mensagem) -> None:
        self.aceitas += 1
        self.ids.append(getattr(mensagem, "id", None))
        if self.primeira is None:
            self.primeira = mensagem

    def com_midia(self) -> bool:
        """O post saiu COM a foto: o send_file da foto (direta ou bytes)
        voltou — ou foi CONFERIDO no canal. Fato do caminho percorrido: o
        que foi PUBLICADO, não o que foi preparado."""
        return self.foto in (FOTO_DIRETA, FOTO_BAIXADA)


def _desde() -> datetime:
    return datetime.now(timezone.utc) - timedelta(seconds=_FOLGA_RELOGIO_S)


def _incerto(envio: EnvioNovo, rotulo: str, esperado: str, com_midia: bool,
             desde: datetime, erro: BaseException) -> EnvioIncerto:
    envio.incerto = (rotulo, esperado, com_midia, desde)
    log_out.warning(f"⚠️ [ENVIO_INCERTO] {rotulo} erro={type(erro).__name__} — "
                    f"confere no canal antes de qualquer reenvio")
    return EnvioIncerto(rotulo)


def _tem_midia(m) -> bool:
    media = getattr(m, "media", None)
    return media is not None and type(media).__name__ != "MessageMediaWebPage"


async def _conferir_no_sem(client, destino, envio: EnvioNovo):
    """O envio INCERTO saiu? Lê as últimas mensagens do canal e procura a
    desta tentativa: o mesmo texto final, com (ou sem) mídia, nossa, desde o
    início da tentativa. Achou: é ela (nada sai de novo). Não achou: pode
    enviar. Não conseguiu ler: EnvioIncerto de novo — não reenvia."""
    rotulo, esperado, com_midia, desde = envio.incerto
    try:
        recentes = await client.get_messages(destino, limit=_CONFERE_N)
    except FloodWaitError:
        raise
    except Exception as e:
        log_out.warning(f"⚠️ [ENVIO_INCERTO] {rotulo} — não deu para conferir "
                        f"({type(e).__name__}): não reenvia")
        raise EnvioIncerto(rotulo) from e
    for m in recentes or []:
        if getattr(m, "out", True) is False:
            continue
        data = getattr(m, "date", None)
        if data is not None and data < desde:
            continue
        if (getattr(m, "message", "") or "").strip() == esperado and _tem_midia(m) == com_midia:
            envio.incerto = None
            log_out.info(f"🔎 [ENVIO_CONFERIDO] {rotulo} saiu (id={getattr(m, 'id', '?')}) "
                         f"— não reenvia")
            return m
    envio.incerto = None
    log_out.info(f"🔎 [ENVIO_CONFERIDO] {rotulo} não saiu — pode enviar")
    return None


async def _foto_no_sem(client, destino, texto: str, arquivo, envio: EnvioNovo,
                       rotulo: str, esperado: str):
    """A foto (o Photo da fonte ou os bytes) com a legenda, que já se sabe
    que cabe. (Message, "") quando saiu; (None, erro) quando o Telegram
    RECUSOU — nada saiu. FloodWait sobe. Resultado incerto: EnvioIncerto."""
    desde = _desde()
    try:
        msg = await client.send_file(destino, arquivo, caption=texto,
                                     parse_mode="md", force_document=False)
    except FloodWaitError:
        raise
    except _ERROS_SEGUROS as e:
        return None, type(e).__name__
    except Exception as e:
        raise _incerto(envio, rotulo, esperado, True, desde, e) from e
    envio.foto = rotulo
    return msg, ""


async def _texto_no_sem(client, destino, texto: str, envio: EnvioNovo) -> object:
    """Só o texto. Cabe numa mensagem (4096 caracteres e 35.000 bytes do texto
    final): o envio de sempre, idêntico. Não cabe: as partes de
    limites_telegram.dividir, com a formatação em entidades — calculadas UMA
    vez (guardadas no EnvioNovo) e enviadas a partir da primeira que o
    Telegram ainda não aceitou. Sem o parser do Telethon (nunca em produção),
    mede e divide o markdown cru, que nunca é menor, e cada parte vai com
    parse_mode="md" (o corte prefere o fim de linha)."""
    if not envio.partes:
        analise = limites_telegram.analisar(texto)
        plano, ents = analise if analise is not None else (texto.strip(), [])
        if limites_telegram.cabe_numa_mensagem(plano, ents):
            envio.partes = [(texto, None, plano)]        # uma mensagem: o envio de sempre
        else:
            envio.partes = [(t, e if analise is not None else None, t)
                            for t, e in limites_telegram.dividir(plano, ents)]
            log_out.info(f"✂️ [TEXTO_DIVIDIDO] partes={len(envio.partes)} "
                         f"caracteres={len(plano)} bytes={limites_telegram.bytes_utf8(plano)}")
    for i in range(envio.aceitas, len(envio.partes)):
        enviar, ents, esperado = envio.partes[i]
        desde = _desde()
        try:
            if ents is None:
                msg = await client.send_message(destino, enviar,
                                                parse_mode="md", link_preview=(i == 0))
            else:
                msg = await client.send_message(destino, enviar,
                                                formatting_entities=ents,
                                                parse_mode=None, link_preview=(i == 0))
        except FloodWaitError:
            raise
        except _ERROS_SEGUROS:
            raise                       # o Telegram recusou: nada saiu
        except Exception as e:
            raise _incerto(envio, TEXTO, esperado, False, desde, e) from e
        envio.aceitar(msg)
    return envio.primeira


async def _publicar_no_sem(texto: str, img, *, destino, envio: EnvioNovo) -> object:
    """A PUBLICAÇÃO NOVA, sem adquirir _SEM_ENVIO (a pública _enviar_msg
    segura a vaga). Devolve a Message que vale como o post."""
    from client import client
    if envio.incerto is not None:
        rotulo = envio.incerto[0]
        achada = await _conferir_no_sem(client, destino, envio)
        if achada is not None:
            if rotulo != TEXTO:
                envio.foto = rotulo
                return achada
            envio.aceitar(achada)
        # não saiu: segue de onde parou (a foto não foi recusada — o mesmo plano)
    if envio.aceitas or envio.foto in _SO_TEXTO or not img:
        return await _texto_no_sem(client, destino, texto, envio)
    analise = limites_telegram.analisar(texto)
    plano = analise[0] if analise is not None else texto.strip()
    lim = envio.limite or limites_telegram.limite_da_conta(None, None)
    envio.legenda_tam = limites_telegram.tamanho(plano, lim.unidade)
    if envio.legenda_tam > lim.valor:
        envio.foto = FOTO_OMITIDA
        log_out.info(f"🖼 [FOTO_OMITIDA_LEGENDA] legenda={envio.legenda_tam} > "
                     f"legenda_max={lim.valor} ({lim.unidade}) — sai só o texto")
        return await _texto_no_sem(client, destino, texto, envio)
    if isinstance(img, FotoDaFonte):
        if img.foto is not None and not img.recusa:
            msg, recusa = await _foto_no_sem(client, destino, texto, img.foto, envio,
                                             FOTO_DIRETA, plano)
            if msg is not None:
                return msg
            img.recusa = recusa
            if _legenda_longa(recusa):
                envio.foto = FOTO_OMITIDA
                log_out.warning(f"🖼 [FOTO_OMITIDA_LEGENDA] o Telegram recusou a legenda "
                                f"({recusa}) — sai só o texto")
                return await _texto_no_sem(client, destino, texto, envio)
            log_out.warning(f"🖼 [FOTO_DIRETA_RECUSADA] erro={recusa} — plano B: baixa e reenvia")
        arquivo = await img.baixar()
        if arquivo is None:
            envio.foto = FOTO_SEM_IMAGEM
            return await _texto_no_sem(client, destino, texto, envio)
    else:
        arquivo = img
    msg, recusa = await _foto_no_sem(client, destino, texto, arquivo, envio,
                                     FOTO_BAIXADA, plano)
    if msg is not None:
        return msg
    envio.foto = FOTO_OMITIDA if _legenda_longa(recusa) else FOTO_RECUSADA
    log_out.warning(f"⚠️ [FOTO_RECUSADA] erro={recusa} — sai só o texto")
    return await _texto_no_sem(client, destino, texto, envio)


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
    MESMO `envio` (EnvioNovo) — o limite de legenda e o que o Telegram já
    aceitou atravessam as tentativas. O limite da conta é obtido ANTES da
    vaga (limites_telegram, guardado), e só quando há imagem."""
    destino = _destino_do_canal(canal)
    envio = envio if envio is not None else EnvioNovo()
    if img and envio.limite is None:
        envio.limite = await limites_telegram.limite_legenda()
    async with config._SEM_ENVIO:
        return await _publicar_no_sem(texto, img, destino=destino, envio=envio)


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
