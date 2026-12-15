"""Camada 6 — Publicação / Aplicadores de caminho decidido.

Responsabilidade ÚNICA: EXECUTAR um caminho JÁ DECIDIDO — evoluir um
post existente, sincronizar o conteúdo do líder, aplicar um upgrade de
mídia, ou publicar um post novo. Envia, persiste o estado e registra o
resultado.

NENHUMA DECISÃO acontece aqui. A escolha do caminho é de
pipeline.publicacao, que chama decidir() sob o lock do post. Esta
fronteira é física justamente porque as docstrings originais já
proibiam decidir aqui — agora o módulo não tem como.

Consome _marcar de publicacao_estado (contrato interno da camada;
ver cabeçalho daquele módulo).

[FASE 2] SEPARAÇÃO CONTEÚDO × MÍDIA
------------------------------------
Todo caminho que pode tocar a imagem publicada passa `trocar_midia=`
para a primitiva de edição. O valor vem de `d.trocar_midia`, decidido
por pipeline.midia_politica — este módulo NÃO decide mídia, apenas
obedece.

INVARIANTE: nenhum caminho daqui altera a mídia publicada contra a
política. Vale para os TRÊS caminhos: edição, fallback de substituição
(governado por d.permite_substituir, já rebaixado pela política em
decidir()) e sincronização.

[Frente 8] COMPOSIÇÃO EXIBIDA + GATILHO DE CONVERGÊNCIA
-------------------------------------------------------
Os caminhos que mudam o CONTEÚDO do post (novo envio, evolução,
substituição, sincronização) gravam `exibidas` — as âncoras da mensagem
cujo texto passou a estar no ar — e, só DEPOIS da persistência
bem-sucedida, chamam `pos_escrita(msg_id_efetivo)`. O msg_id efetivo é
o NOVO quando houve substituição. O upgrade de mídia não muda conteúdo:
não grava composição e não chama `pos_escrita`. Este módulo continua
sem decidir nada: quem decide a fusão é pipeline.convergencia.

[Cupons] Post de cupom sai nos DOIS canais: a edição SEM troca de mídia e
a publicação SEM mídia do canal de cupons (pipeline.espelho_cupons) são
disparadas no mesmo instante das do principal; a publicação e a edição COM
mídia do canal de cupons começam DEPOIS que a do principal terminou, com a
foto que ficou no ar por referência (nunca dois pedidos de mídia do mesmo
post ao mesmo tempo). O principal nunca as aguarda. Quando o principal
termina — ok ou não —, o aplicador só AGENDA a conferência ou a
reconciliação (sem await): o que não saiu igual é refeito copiando o que
está no ar. Desligado sem CANAL_CUPONS.

[Canais, 15/12/2026] O post VIVE num canal só (pipeline.canais): nasce
no canal da natureza do que exibe — a linha da Fada no canal de cupons, o
resto no principal (espelho_cupons.canal_da_natureza) — e, quando uma
escrita de conteúdo muda essa natureza, MUDA DE CANAL logo depois de
gravada e antes da convergência (`_no_canal_certo`: cópia por referência,
exclusão provada do antigo, database.db_mover_post). A chave do post do
canal de cupons é negativa. O post que nasceu nos DOIS canais antes da
separação (espelho_cupons.tem_copia) segue como antes até o fim da vida:
não muda de canal e é o único com o qual o espelho ainda fala.

[Medição] Cada edição do principal vira uma linha ⏱ [EDICAO_MS] (cid,
operação, troca de mídia, fila, ms, resultado) e leva o cid à do canal de
cupons; nada de texto, link ou código (medicao_edicao).
"""
from __future__ import annotations

import asyncio
import time

from telethon.errors import FloodWaitError

import globals as g
import medicao_edicao

from config import GRUPO_DESTINO
from database import (db_mover_post, db_ofertas_de_post, db_registrar_post,
                      db_remover_post)
from logger import log_out, log_sys
# [E4.0] chave_midia é PURA (só lê atributos de um Message já
# desserializado). Aqui ela tem um único uso: EVIDÊNCIA de que o
# Message devolvido pelo Telegram realmente saiu com mídia.
from pipeline.ingestao import chave_midia
from pipeline.saida import (
    _enviar_msg,
    editar_msg,
    mover,
    _substituir_post_com_midia,
)
from pipeline import canais, espelho_cupons
from pipeline.score_escala import V_CONTEUDO
from pipeline.vida_oferta import estampar

# Contrato INTERNO da camada — ver cabeçalho de publicacao_estado.
from pipeline.publicacao_estado import _marcar


async def _editar_medido(rastro, msg_id_dest, texto, imagem, *,
                         exigir_imagem, trocar_midia):
    """editar_msg com a linha ⏱ [EDICAO_MS] do principal. `rastro` =
    (cid, op): o mesmo cid vai para a operação do canal de cupons."""
    med = medicao_edicao.Medida(rastro[0], "principal", rastro[1], trocar_midia)
    with medicao_edicao.medir(med):
        res = await editar_msg(msg_id_dest, texto, imagem,
                               exigir_imagem=exigir_imagem,
                               trocar_midia=trocar_midia)
        med.resultado = "ok" if res.ok else "falha"
        return res


def _espelho_depois(msg_id_dest, junto, res, midia, rastro) -> None:
    """[Cupons] A edição do principal TERMINOU (ok ou não). Com edição em
    paralelo no canal de cupons: a conferência. Sem: a reconciliação pelo
    que está no ar — também na falha, porque a edição pode ter entrado e
    só a resposta se perdido. Nunca aguardado. [Canais] Só para o post com
    cópia (nasceu nos dois canais): o post novo não tem cópia."""
    if junto is not None:
        espelho_cupons.conferir(msg_id_dest, junto, res, rastro=rastro)
    elif _com_espelho(msg_id_dest):
        espelho_cupons.conteudo(msg_id_dest, midia=midia, rastro=rastro)


def _com_espelho(msg_id_dest) -> bool:
    """[Canais] O espelho ainda fala deste post? No modo anterior
    (CANAIS_SEPARADOS=0), sempre — como antes; com a regra dos canais, só o
    post que nasceu nos dois canais (tem a cópia)."""
    return not canais.separados() or espelho_cupons.tem_copia(msg_id_dest)


def _canal_alvo(msg_id_dest, exibidas) -> str:
    """[Canais] O canal onde o post deve viver depois de passar a exibir
    `exibidas` (None = o conteúdo não mudou). O post com cópia não muda."""
    if exibidas is None or not canais.separados() or espelho_cupons.tem_copia(msg_id_dest):
        return canais.canal(msg_id_dest)
    return espelho_cupons.canal_da_natureza(exibidas)


async def _no_canal_certo(msg_id_dest: int, exibidas, identity: str = "") -> int:
    """[Canais] O post GRAVOU o conteúdo novo (`exibidas`). Se a natureza dele
    mudou (cupom ↔ produto), ele muda de canal: cópia do que está no ar,
    exclusão provada do antigo (saida.mover) e a chave nova em todo o banco
    (db_mover_post) e na mídia aceita. Devolve a chave em vigor — a antiga
    quando nada mudou de lugar. Sob o lock do post, antes da convergência."""
    alvo = _canal_alvo(msg_id_dest, exibidas)
    if alvo == canais.canal(msg_id_dest):
        return msg_id_dest
    nova = await mover(msg_id_dest, alvo)
    if nova is None:
        return msg_id_dest
    chave = canais.chave(alvo, nova.id)
    if not db_mover_post(msg_id_dest, chave):
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {identity} post:{msg_id_dest} saiu do ar e "
                      f"post:{chave} entrou, mas o banco não mudou de chave")
        return msg_id_dest
    midia = g.midia_aceita_get(msg_id_dest)
    g.midia_aceita_drop(msg_id_dest)
    g.midia_aceita_set(chave, midia)
    log_out.info(f"🔀 [MUDOU_DE_CANAL] post:{msg_id_dest} ({canais.canal(msg_id_dest)}) "
                 f"→ post:{chave} ({alvo})")
    return chave


async def _aplicar_evolucao(montada, norm, d, estado, msg_id_dest,
                            edit_count, ofertas_familia, identity,
                            *, exibidas=None, pos_escrita=None) -> bool:
    """Executa a EVOLUÇÃO de um post existente: edita no lugar ou, em
    fallback autorizado, substitui com mídia. Persiste o novo estado com
    a união da família. Sem decisão — o caminho já foi decidido a montante.

    [FASE 2] A imagem só entra se a política autorizou (d.trocar_midia).
    Quando ela diz PRESERVA, o texto evolui e a mídia publicada fica
    intacta — e o fallback de substituição está desarmado (decidir() já
    rebaixou d.permite_substituir), porque repostar apagaria a imagem
    boa de forma irrecuperável."""
    # [Cupons] Post de cupom: a MESMA edição sai no canal de cupons em
    # paralelo; com troca de mídia, a de lá vem depois (_espelho_depois).
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "evolucao")
    imagem, junto = await espelho_cupons.edicao_junto(
        msg_id_dest, exibidas, montada.texto, montada.imagem, d.trocar_midia,
        rastro=rastro)
    res = await _editar_medido(
        rastro, msg_id_dest, montada.texto, imagem,
        exigir_imagem=d.exigir_imagem, trocar_midia=d.trocar_midia)
    if res.ok:
        # Edição preserva o msg_id: NÃO removemos o post.
        # db_registrar_post faz upsert atômico e, como
        # ofertas_familia ⊇ ofertas do post, reescreve todas
        # sem apagar nenhuma — sem a janela do delete+insert
        # em que a família sumiria do índice e outra task
        # poderia duplicar. (db_remover_post é só p/ substituição.)
        #
        # midia_chat=None significa PRESERVAR o valor gravado (o
        # COALESCE resolve no banco). Só declaramos nova origem de
        # mídia quando a política autorizou a troca.
        db_registrar_post(
            msg_id_dest, ofertas_familia, d.novo_score, montada.texto,
            montada.plat, norm.chat,
            estado.get("janela_fim", 0), edit_count + 1,
            midia_chat=(norm.chat if d.trocar_midia else None),
            score_versao=V_CONTEUDO, exibidas=exibidas,
            lider_msg=montada.msg_id)
        # [Canais] A natureza mudou: o post muda de canal ANTES da
        # convergência (que compara com os vizinhos do canal dele).
        chave = await _no_canal_certo(msg_id_dest, exibidas, identity)
        if pos_escrita is not None:
            pos_escrita(chave)
        _espelho_depois(msg_id_dest, junto, res, res.midia_aplicada, rastro)
        # [E4.0] Só APÓS a I/O e só com prova: midia_aplicada. Um
        # `res.ok` que caiu em texto-only NÃO registra nada, então a
        # mesma mídia continua elegível na próxima chegada.
        if res.midia_aplicada:
            g.midia_aceita_set(chave, getattr(norm, "midia_key", ""))
        log_out.info(
            f"✏️ [EDITADO_OK] {identity} novo_score={d.novo_score}"
            f"{' +img' if d.trocar_midia else ''}")
        log_out.info(
            f"🧭 TL | id={montada.msg_id} chat={norm.chat} | "
            f"PROMOVIDO | dest={chave} "
            f"novo_score={d.novo_score} "
            f"na_janela={'sim' if d.na_janela else 'nao'}")
        return True

    if not d.permite_substituir:
        log_out.warning(
            f"⚠️ [EDIT_FALHOU] {identity} motivo={d.motivo} "
            f"midia={d.motivo_midia}")
        _espelho_depois(msg_id_dest, junto, res, d.trocar_midia, rastro)
        return True

    log_out.info(
        f"🔄 [SUBSTITUI_FALLBACK] {identity} "
        f"score {d.score_atual}→{d.novo_score} chat={norm.chat}")
    canal_novo = _canal_alvo(msg_id_dest, exibidas)
    sent = await _substituir_post_com_midia(msg_id_dest, montada, canal_novo=canal_novo)
    if sent:
        nova = canais.chave(canal_novo, sent.id)
        db_remover_post(msg_id_dest)
        # [E4.0] O corpo físico mudou: o post antigo deixa de existir e
        # a chave só migra se o Message NOVO realmente tiver mídia — o
        # reenvio pode ter degradado para texto.
        g.midia_aceita_drop(msg_id_dest)
        if chave_midia(sent):
            g.midia_aceita_set(nova, getattr(norm, "midia_key", ""))
        # O repost nasce COM a mídia da mensagem — e só chegou aqui
        # porque a política autorizou (d.permite_substituir já foi
        # rebaixado por decidir() quando ela diz PRESERVA).
        db_registrar_post(
            nova, ofertas_familia, d.novo_score, montada.texto,
            montada.plat, norm.chat,
            estado.get("janela_fim", 0), edit_count + 1,
            chat_origem=norm.chat if norm else "",
            msg_id_origem=montada.msg_id,
            midia_chat=(norm.chat if montada.imagem else ""),
            score_versao=V_CONTEUDO, exibidas=exibidas,
            lider_msg=montada.msg_id, substitui=msg_id_dest)
        if pos_escrita is not None:
            pos_escrita(nova)               # a chave NOVA, nunca a antiga
        if _com_espelho(msg_id_dest):
            espelho_cupons.substituido(msg_id_dest, sent)
        log_out.info(
            f"✅ [SUBSTITUIDO_OK] {identity} "
            f"novo_id={nova} score={d.novo_score}")
    else:
        log_out.warning(f"⚠️ [SUBSTITUI_FALHOU] {identity}")
        _espelho_depois(msg_id_dest, junto, res, d.trocar_midia, rastro)
    return True


async def _aplicar_sincronizacao(montada, norm, score, estado, msg_id_dest,
                                 ofertas_familia, identity, d,
                                 *, exibidas=None, pos_escrita=None) -> bool:
    """Executa a SINCRONIZAÇÃO: espelha no post o conteúdo editado pelo
    LÍDER. Distinta da evolução — NÃO incrementa edit_count, não disputa
    score. Preserva líder, janela e contador; atualiza texto/score e a
    família (união). Sem decisão — o caminho já foi decidido a montante.

    [FASE 2] Espelha o TEXTO do líder; a IMAGEM segue a política. Era
    aqui o vazamento principal: um líder de mídia ruim editando a
    própria mensagem sobrescrevia a imagem boa publicada, porque
    montada.imagem ia direto para a primitiva sem consulta nenhuma."""
    # [E4.0] SEM DELTA REAL ⇒ SEM I/O. Texto idêntico ao publicado e
    # política sem troca de mídia: a edição no Telegram não mudaria
    # nada. A ação continua SINCRONIZAR e TUDO o que vem abaixo —
    # familia.unir já calculada pelo chamador, db_registrar_post,
    # líder, janela, edit_count — segue idêntico. A economia é
    # exclusivamente a chamada ao Telegram.
    no_op = d.texto_igual and not d.trocar_midia
    junto = res = None
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "sincronizacao")
    if no_op:
        ok, midia_aplicada = True, False
    else:
        # [Cupons] A mesma sincronização sai no canal de cupons em paralelo
        # (com troca de mídia, depois: _espelho_depois abaixo).
        imagem, junto = await espelho_cupons.edicao_junto(
            msg_id_dest, exibidas, montada.texto, montada.imagem,
            d.trocar_midia, rastro=rastro)
        res = await _editar_medido(
            rastro, msg_id_dest, montada.texto, imagem, exigir_imagem=False,
            trocar_midia=d.trocar_midia)
        ok, midia_aplicada = res.ok, res.midia_aplicada
    if not ok:
        log_out.warning(f"⚠️ [SYNC_FALHOU] {identity} chat={norm.chat}")
        _espelho_depois(msg_id_dest, junto, res, d.trocar_midia, rastro)
        return True
    if midia_aplicada:
        g.midia_aceita_set(msg_id_dest, getattr(norm, "midia_key", ""))
    db_registrar_post(
        msg_id_dest, ofertas_familia, score, montada.texto,
        montada.plat, estado.get("lider", "") or norm.chat,
        estado.get("janela_fim", 0), estado.get("edit_count", 0),
        midia_chat=(norm.chat if d.trocar_midia else None),
        score_versao=V_CONTEUDO, exibidas=exibidas)
    # [Canais] O líder mudou a natureza do post (12/12/2026, post 46738: a
    # campanha virou produto): muda de canal antes da convergência.
    chave = await _no_canal_certo(msg_id_dest, exibidas, identity)
    if pos_escrita is not None:
        pos_escrita(chave)
    if not no_op:
        _espelho_depois(msg_id_dest, junto, res, midia_aplicada, rastro)
    log_out.info(
        f"🔁 [SINCRONIZADO] {identity} chat={norm.chat} score={score} "
        f"edit_count={estado.get('edit_count', 0)} (preservado)"
        f"{' +img' if d.trocar_midia else ''}"
        f"{' no-op' if no_op else ''} midia={d.motivo_midia}")
    return True


async def _aplicar_upgrade_midia(montada, norm, d, estado, msg_id_dest,
                                 identity) -> bool:
    """[FASE 2] Executa APENAS a troca de mídia, quando a decisão de
    CONTEÚDO foi IGNORAR mas a política de mídia autorizou o upgrade.

    O texto reenviado é o TEXTO PUBLICADO (estado["texto"]), nunca o da
    mensagem nova: a decisão textual disse IGNORAR e não pode ser
    contornada por este caminho.

    UPGRADE_MIDIA não altera: texto, score, líder, edit_count, janela,
    família/ofertas. Altera SOMENTE a mídia publicada e midia_chat.
    O orçamento (_MAX_EDITS) pertence à evolução TEXTUAL — como o
    upgrade é monotônico (só sobe de classe), ele acontece no máximo
    uma vez por post e não precisa de orçamento próprio.

    As ofertas vêm de db_ofertas_de_post — LEITURA pura. Não usar
    familia.unir(msg_id, []): é operação de domínio, e unir com lista
    vazia seria um leitor disfarçado com semântica de escrita."""
    texto_atual = estado.get("texto", "") or montada.texto
    # [Cupons] A troca de mídia do canal de cupons sai DEPOIS da do
    # principal, por referência (_espelho_depois abaixo) — nunca as duas
    # juntas.
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "upgrade_midia")
    imagem, junto = await espelho_cupons.edicao_junto(
        msg_id_dest, None, texto_atual, montada.imagem, True, rastro=rastro)
    res = await _editar_medido(
        rastro, msg_id_dest, texto_atual, imagem,
        exigir_imagem=False, trocar_midia=True)
    if not res.ok:
        log_out.warning(
            f"⚠️ [UPGRADE_MIDIA_FALHOU] {identity} chat={norm.chat}")
        _espelho_depois(msg_id_dest, junto, res, True, rastro)
        return True
    # [E4.0] Prova antes do registro — ver _aplicar_evolucao.
    if res.midia_aplicada:
        g.midia_aceita_set(msg_id_dest, getattr(norm, "midia_key", ""))
    # Regrava o MESMO estado, mudando só midia_chat. As ofertas vêm do
    # índice para que o upsert não perca a família existente.
    db_registrar_post(
        msg_id_dest, db_ofertas_de_post(msg_id_dest),
        estado.get("score", 0), texto_atual,
        # plat do POST, não do candidato: db_registrar_post é
        # INSERT OR REPLACE e reescreve a linha inteira. Uma operação de
        # MÍDIA não pode trocar a plataforma do post. Fallback só para
        # legado com plat vazio.
        estado.get("plat") or montada.plat,
        estado.get("lider", ""),
        estado.get("janela_fim", 0), estado.get("edit_count", 0),
        midia_chat=norm.chat)
    # O texto não muda aqui: sem mídia aplicada, nada a levar ao canal de
    # cupons (junto é sempre None — troca de mídia nunca sai em paralelo).
    if res.midia_aplicada:
        _espelho_depois(msg_id_dest, junto, res, True, rastro)
    # score_versao NAO e passado: o score nao foi tocado, entao rotular
    # como v2 criaria um score v1 com etiqueta v2 — estado corrompido,
    # pior que continuar legado. O post moderniza quando o TEXTO evoluir.
    log_out.info(
        f"🖼 [UPGRADE_MIDIA] {identity} {d.motivo_midia} "
        f"chat={norm.chat} texto=preservado "
        f"edit_count={estado.get('edit_count', 0)} (preservado)")
    return True


async def _aplicar_novo_envio(montada, norm, ofertas, score,
                              identity, *, exibidas=None, superar=None,
                              pos_escrita=None) -> bool:
    """Executa a PUBLICAÇÃO de um post novo: envia com retry, registra a
    janela e dispara os efeitos colaterais (idempotência, saturação,
    burst). Sem decisão — chamado quando não há post parente vivo."""
    img = montada.imagem
    chaves = ofertas if exibidas is None else exibidas
    if canais.separados():
        # [Canais] O post nasce SÓ no canal da natureza do que exibe: a
        # linha da Fada no canal de cupons, o resto no principal. Sem cópia.
        canal, para_cupons = espelho_cupons.canal_da_natureza(chaves), False
    else:
        # [Cupons] Modo anterior (CANAIS_SEPARADOS=0): post de cupom sai
        # também no canal de cupons. SEM mídia: os dois envios começam no
        # mesmo instante. COM mídia: o principal sai sozinho, pelo mesmo
        # caminho de um post de produto, e a cópia só começa depois
        # (espelho_cupons.publicar_depois) — dois SendMedia do mesmo post ao
        # mesmo tempo faziam um deles esperar ~10 s em silêncio e seguravam
        # todo envio de mídia do processo nesse intervalo.
        canal, para_cupons = canais.PRINCIPAL, espelho_cupons.vai_para_cupons(chaves)
    tarefa_cupons = None
    if para_cupons and img is None:
        tarefa_cupons = espelho_cupons.publicar_junto(montada.texto, None)
    t_envio = time.monotonic()
    sent = None
    for t in range(1, 4):
        try:
            sent = await _enviar_msg(montada.texto, img, canal=canal); break
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds)
        except Exception as e:
            log_out.error(f"❌ envio t={t}: {e}")
            if t == 1: img = None
            elif t < 3: await asyncio.sleep(2 ** t)
    # Medição: só o envio ao Telegram (fila do _SEM_ENVIO, upload, SendMedia
    # e espera automática do Telethon) — sem texto, link ou destino real.
    log_sys.info(
        f"⏱ [ENVIO_MS] destino={canal} op=publicar "
        f"ms={round((time.monotonic() - t_envio) * 1000)} "
        f"resultado={'ok' if sent else 'falha'} tentativas={t} "
        f"midia={'sim' if montada.imagem is not None else 'nao'}")

    if not sent:
        log_out.error(f"❌ Envio falhou | @{montada.chat}")
        espelho_cupons.abortar(tarefa_cupons)
        return False
    if para_cupons and tarefa_cupons is None:
        espelho_cupons.publicar_depois(sent.id, sent, montada.texto, img)
    else:
        espelho_cupons.vincular(sent.id, tarefa_cupons, sent)
    chave = canais.chave(canal, sent.id)

    # Gravar estado IMEDIATAMENTE após envio. Falhas secundárias
    # (mapa, sat, burst) NÃO devem deixar o post sem registro — senão
    # um próximo post pode duplicar silenciosamente.
    if ofertas:
        try:
            # V1 — nascimento do ciclo: a estampa vem da autoridade única
            # da vida operacional (vida_oferta). Um valor, um dono.
            agora_v = time.time()
            janela_fim = estampar(agora_v)
            # [FASE 2] TRI-ESTADO de midia_chat, fixado no nascimento:
            #   "<chat>" → o post nasceu COM mídia, desta origem
            #   ""       → o post nasceu SEM mídia (aceita a primeira)
            # NULL fica reservado ao legado pré-Fase 2 e nunca é
            # gravado de propósito. `img` (e não montada.imagem) porque
            # o retry pode ter enviado sem imagem.
            db_registrar_post(
                chave, ofertas, score, montada.texto,
                montada.plat, norm.chat if norm else "",
                janela_fim, 0,
                chat_origem=norm.chat if norm else "",
                msg_id_origem=montada.msg_id,
                midia_chat=((norm.chat if norm else "") if img else ""),
                score_versao=V_CONTEUDO,
                exibidas=(ofertas if exibidas is None else exibidas),
                superar=superar,
                lider_msg=montada.msg_id)
            if pos_escrita is not None:
                pos_escrita(chave)
            # [E4.0] `img` diz o que TENTAMOS enviar; chave_midia(sent)
            # diz o que o Telegram REALMENTE publicou. _enviar_msg_no_sem
            # tem fallback que devolve um send_message puro — nesse caso
            # img é truthy e o post no ar não tem mídia. Só o Message
            # devolvido é prova.
            if img and chave_midia(sent):
                g.midia_aceita_set(chave, getattr(norm, "midia_key", ""))
            log_out.info(
                f"🧭 TL | id={montada.msg_id} "
                f"chat={norm.chat if norm else ''} | JANELA_CRIADA | "
                f"dest={chave} dur={janela_fim - agora_v:.0f}s score={score}")
        except Exception as e:
            log_sys.error(
                f"❌ db_registrar_post FALHOU pós-envio: {e}", exc_info=True)

    try:
        await _marcar(montada.msg_id)
    except Exception as e:
        log_sys.error(f"❌ _marcar: {e}")
    if norm is not None and norm.is_override:
        log_out.info(f"🔓 [OVERRIDE_OK] Post liberado publicado | id={chave}")

    log_out.info(
        f"🚀 [OK] @{montada.chat}→{canais.nome(canal)} | "
        f"{montada.msg_id}→{chave} | "
        f"{montada.plat.upper()} score={score} sku={montada.sku} "
        f"identity={identity}")
    return True
            
