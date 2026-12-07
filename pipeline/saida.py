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
      editar_por_id               (herdada; mesma família de editar_msg)
      _substituir_post_com_midia
      apagar_post                 ([Frente 8] remoção do post fundido)
      responder                   ([Comentários] resposta ao post do canal)
      operar                      ([Cupons] uma operação com nova tentativa)

  INTERNAS (NÃO adquirem; uso EXCLUSIVO de dentro de uma pública):
      _enviar_msg_no_sem
      _editar_inner_no_sem
      _substituir_inner_no_sem

  [Cupons] pipeline.espelho_cupons NÃO adquire o semáforo: toda operação
  dele no Telegram passa por `operar` (UMA aquisição por tentativa;
  FloodWait e falha de conexão esperam FORA dela). A `op` pode chamar
  _enviar_msg_no_sem / _editar_inner_no_sem com destino= o canal de
  cupons — mesma regra, nunca aninhada, nunca de dentro de outra pública.
  Nenhum outro módulo adquire o _SEM_ENVIO.

asyncio.Semaphore NÃO é reentrante — e com 3 vagas a reentrada não
falha na hora: ela só trava quando 3 tarefas estiverem aninhadas ao
mesmo tempo. É um deadlock que aparece somente sob carga. Daí a regra
ser ESTRUTURAL (duas famílias de nomes) e não uma recomendação.
"""
from __future__ import annotations

import asyncio
import contextlib
from typing import NamedTuple, Optional

from telethon.errors import (FloodWaitError, MessageIdInvalidError,
                             MessageNotModifiedError)

import config
import medicao_edicao
from config import GRUPO_DESTINO
from logger import log_out
from pipeline import apagados_pelo_worker
from pipeline.mensagem_montada import MensagemMontada


class _Mudo:
    """Logger que não escreve: as rotinas de envio/edição servem também
    ao canal de cupons (destino=), que não loga."""
    def __getattr__(self, _nome):
        return lambda *a, **k: None


_SEM_LOG = _Mudo()

# Legenda de mídia no Telegram. Texto maior sai como foto sem legenda e,
# em seguida, o texto numa mensagem própria (é essa que se devolve).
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

    `destino` — o canal de cupons usa a MESMA rotina (publicação
    simultânea, pipeline.espelho_cupons). Default: o canal principal.
    Só o canal principal loga."""
    from client import client
    log = log_out if destino == GRUPO_DESTINO else _SEM_LOG
    if img:
        if len(texto) <= LIMITE_LEGENDA:
            try:
                return await client.send_file(destino, img, caption=texto,
                                              parse_mode="md", force_document=False)
            except Exception as e:
                log.warning(f"⚠️ send_file+caption: {e}")
                try:
                    await client.send_file(destino, img, force_document=False)
                    return await client.send_message(destino, texto,
                                                     parse_mode="md", link_preview=True)
                except Exception as e2:
                    log.warning(f"⚠️ send_file sem caption: {e2}")
        else:
            try:
                await client.send_file(destino, img, force_document=False)
                return await client.send_message(destino, texto,
                                                 parse_mode="md", link_preview=False)
            except Exception as e:
                log.warning(f"⚠️ send_file longo: {e}")
    return await client.send_message(destino, texto,
                                     parse_mode="md", link_preview=True)


async def responder(msg_id_dest: int, texto: str) -> object:
    """[Comentários] Responde ao post `msg_id_dest` do canal principal —
    a mensagem do canal MARCANDO o post, como as fontes fazem ("Precinho"
    respondendo a Fritadeira). Não é o grupo de discussão vinculado: é o
    próprio canal, onde o inscrito é notificado.

    Texto PURO (parse_mode=None: o texto da fonte vai como está), sem mídia
    e sem prévia de link, NÃO silencioso (silent=False: toca para os
    inscritos). Canal não tem tópico: reply_to é só o id do post.

    PÚBLICA: adquire o _SEM_ENVIO UMA vez. Devolve a Message enviada (o id
    é a prova do fato) ou levanta."""
    from client import client
    async with config._SEM_ENVIO:
        return await client.send_message(
            GRUPO_DESTINO, texto, reply_to=int(msg_id_dest), parse_mode=None,
            link_preview=False, silent=False)


async def _enviar_msg(texto: str, img) -> object:
    """Envio PÚBLICO — UMA aquisição do _SEM_ENVIO cobrindo a operação
    inteira, inclusive os fallbacks internos.

    O laço de re-tentativa de _aplicar_novo_envio fica FORA: cada
    tentativa envia um payload DIFERENTE (a 2ª degrada para img=None),
    logo é outra operação de saída, com a própria aquisição. Nunca
    duas ao mesmo tempo, nunca aninhadas."""
    async with config._SEM_ENVIO:
        return await _enviar_msg_no_sem(texto, img)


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
                                trocar_midia: bool = True,
                                *, destino=GRUPO_DESTINO) -> ResultadoEdicao:
    """Edita mensagem sem adquirir _SEM_ENVIO. Use APENAS dentro de
    funções que já seguram o semáforo. `destino` como em
    _enviar_msg_no_sem (default: o canal principal; só ele loga).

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
    log = log_out if destino == GRUPO_DESTINO else _SEM_LOG
    # A mídia só entra na chamada se houver AUTORIZAÇÃO e imagem.
    midia = imagem_nova if trocar_midia else None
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
                        log.info(
                            f"🖼 imagem não entrou (post sem mídia) "
                            f"dest_id={msg_id_dest}: {e_img}"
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
            log.info(f"✏️ Editado | dest_id={msg_id_dest}")
            return ResultadoEdicao(True, midia_aplicada)
        except MessageNotModifiedError:
            # Nada mudou no destino — conservadoramente, a mídia NÃO
            # foi aplicada.
            return ResultadoEdicao(True, False)
        except FloodWaitError as e:
            if e.seconds > 120:
                log.warning(
                    f"⚠️ FloodWait longo {e.seconds}s — abortando edição"
                )
                return ResultadoEdicao(False, False)
            await asyncio.sleep(e.seconds)
        except MessageIdInvalidError as e:
            # [Frente M] O Telegram não acha a mensagem. NÃO prova que o
            # dono apagou: no canal principal, para as tentativas e pede a
            # conferência por id (pipeline.post_apagado), que é quem decide.
            # O canal de cupons segue o caminho de sempre (nunca suspeita).
            if destino == GRUPO_DESTINO:
                log.warning(f"⚠️ [EDIT_POST_SUMIU] dest_id={msg_id_dest} — "
                            f"sem novas tentativas; conferência por id agendada")
                apagados_pelo_worker.suspeitar(msg_id_dest, "EDICAO")
                return ResultadoEdicao(False, False)
            log.error(f"❌ edit t={t}: {e}")
            if t < 3:
                await asyncio.sleep(2 ** t)
        except Exception as e:
            log.error(f"❌ edit t={t}: {e}")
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
    A vaga saiu: fim da fila da edição medida em curso (medicao_edicao)."""
    async with config._SEM_ENVIO:
        medicao_edicao.comecou()
        return await _editar_inner_no_sem(
            msg_id_dest, texto_novo, imagem_nova,
            exigir_imagem=exigir_imagem, trocar_midia=trocar_midia
        )


async def editar_por_id(msg_id_dest: int, texto_novo: str,
                        imagem_nova=None) -> ResultadoEdicao:
    """Versão pública (com semáforo) pra callers externos que não
    seguram _SEM_ENVIO. Delega pra _editar_inner_no_sem."""
    async with config._SEM_ENVIO:
        return await _editar_inner_no_sem(
            msg_id_dest, texto_novo, imagem_nova
        )


def exclusao_provada(resultado) -> bool:
    """[Frente M] Telethon 1.45.0, canal: delete_messages devolve
    [AffectedMessages] (um por bloco de 100); pts_count = quantas o Telegram
    apagou DE FATO. Só pts_count > 0 prova a exclusão. 0 (a mensagem já não
    existia: o dono apagou), lista vazia ou formato desconhecido não provam
    nada. Regra ÚNICA de prova de exclusão: a substituição do principal e o
    canal de cupons (pipeline.espelho_cupons) usam esta."""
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

    SEM adquirir _SEM_ENVIO: usa _enviar_msg_no_sem no reenvio, porque
    a vaga já é segurada pela pública _substituir_post_com_midia e
    readquiri-la aqui seria aninhamento."""
    from client import client
    try:
        # 1. Apaga a mensagem antiga. [Frente M] Anotada ANTES: o aviso desta
        # exclusão chega com o post ainda vivo no banco e não é do dono.
        apagados_pelo_worker.marcar(msg_id_dest_antigo)
        try:
            apagou = await client.delete_messages(GRUPO_DESTINO, msg_id_dest_antigo)
        except FloodWaitError as e:
            if e.seconds <= 30:
                await asyncio.sleep(e.seconds)
                try:
                    apagou = await client.delete_messages(
                        GRUPO_DESTINO, msg_id_dest_antigo,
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
                sent = await _enviar_msg_no_sem(montada.texto, montada.imagem)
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
    move a fronteira do limitador de I/O."""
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
    """Apaga a mensagem do destino. True quando o Telegram aceitou."""
    from client import client
    apagados_pelo_worker.marcar(msg_id_dest)     # [Frente M] não é do dono
    async with config._SEM_ENVIO:
        await client.delete_messages(GRUPO_DESTINO, msg_id_dest)
    return True


# ─────────────────────────────────────────────────────────────────
# [Cupons] Uma operação no Telegram com nova tentativa. O canal de cupons
# (pipeline.espelho_cupons) não adquire o _SEM_ENVIO: cada operação dele
# passa por aqui. Veio de espelho_cupons._io sem alterar uma linha.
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
