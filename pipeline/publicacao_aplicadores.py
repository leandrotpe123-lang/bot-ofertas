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

[Canais, 15/12/2026] O post VIVE num canal só (pipeline.canais): nasce
no canal da natureza do que exibe — a linha da Fada no canal de cupons, o
resto no principal (espelho_cupons.canal_da_natureza) — e, quando uma
escrita de conteúdo muda essa natureza, MUDA DE CANAL logo depois de
gravada e antes da convergência (`_no_canal_certo` → a transferência
RECUPERÁVEL de pipeline.transferencia: diário no banco, cópia por
referência, exclusão provada do antigo, database.db_mover_post). A
substituição com mídia nunca muda o post de canal: reenvia onde ele vive e,
se a natureza pede outro canal, a transferência o leva depois. A chave do
post do canal de cupons é negativa.

[Medição] Cada edição do principal vira uma linha ⏱ [EDICAO_MS] (cid,
operação, troca de mídia, fila, ms, resultado); nada de texto, link ou
código (medicao_edicao).
"""
from __future__ import annotations

import asyncio
import time

from telethon.errors import FloodWaitError

import globals as g
import medicao_edicao

from database import db_ofertas_de_post, db_registrar_post, db_remover_post
from logger import log_out, log_sys
# [E4.0] chave_midia é PURA (só lê atributos de um Message já
# desserializado). Aqui ela tem um único uso: EVIDÊNCIA de que o
# Message devolvido pelo Telegram realmente saiu com mídia.
from pipeline.ingestao import chave_midia
from pipeline.saida import (
    EnvioIncerto,
    EnvioNovo,
    _enviar_msg,
    editar_msg,
    _substituir_post_com_midia,
)
from pipeline import canais, espelho_cupons, transferencia
from pipeline.midia_politica import PRESERVA_MIDIA_IGUAL, SEM_MIDIA
from pipeline.score_escala import V_CONTEUDO
from pipeline.vida_oferta import estampar

# Contrato INTERNO da camada — ver cabeçalho de publicacao_estado.
from pipeline.publicacao_estado import _marcar

# [Foto direto] A publicação nova: 3 tentativas; com um passo INCERTO (ou
# aceito sem a mensagem), até 5 — todas com a MESMA identidade, que é a única
# prova de que a mensagem é desta publicação: se ela já entrou, o Telegram a
# devolve. As esperas crescem (2, 4, 8, 8 s) para a chamada anterior, se ainda
# está em processamento (RANDOM_ID_DUPLICATE), terminar.
_TENTATIVAS_ENVIO = 3
_TENTATIVAS_IDENTIDADE = 5
_ESPERAS_INCERTO_S = (2.0, 4.0, 8.0, 8.0)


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


def _canal_alvo(msg_id_dest, exibidas) -> str:
    """[Canais] O canal onde o post deve viver depois de passar a exibir
    `exibidas` (None = o conteúdo não mudou)."""
    if exibidas is None or not canais.separados():
        return canais.canal(msg_id_dest)
    return espelho_cupons.canal_da_natureza(exibidas)


async def _no_canal_certo(msg_id_dest: int, exibidas, identity: str = "",
                          *, midia_do_produto: bool = True) -> int:
    """[Canais] O post GRAVOU o conteúdo novo (`exibidas`). Se a natureza dele
    mudou (cupom ↔ produto), ele muda de canal pela transferência
    RECUPERÁVEL (pipeline.transferencia: diário no banco, cópia, exclusão
    provada do antigo, troca de chave; a mudança que ficou em aberto é
    fechada antes). Devolve a chave em vigor — a antiga quando nada mudou
    de lugar (ou a troca de chave ficou pendente, com a rota desviada para a
    mensagem que existe). Sob o lock do post, antes da convergência.

    [Caso 47696] Do canal de cupons para o principal, só com a imagem
    certa no ar (`midia_do_produto`, _midia_do_produto): a cópia levaria a
    imagem do cupom ao principal (a TV LG com os cards de cupom, post
    47696). Sem ela, o post fica no canal de cupons — a mudança em aberto
    ainda é fechada — e muda na escrita seguinte que puser a imagem."""
    alvo = _canal_alvo(msg_id_dest, exibidas)
    if (not midia_do_produto and alvo == canais.PRINCIPAL
            and canais.canal(msg_id_dest) == canais.CUPONS):
        log_out.info(
            f"🛡 [CANAL_ADIADO] {identity or f'post:{msg_id_dest}'} — virou "
            f"produto, mas a imagem do produto não entrou: fica no canal de "
            f"cupons até ela entrar")
        alvo = canais.CUPONS
    return await transferencia.no_canal(msg_id_dest, alvo, identity)


def _midia_do_produto(d, estado, midia_aplicada: bool) -> bool:
    """[Caso 47696] A imagem no ar pode ir ao principal com o post? Sim se
    esta escrita APLICOU a imagem da mensagem, se o post não tem imagem
    nenhuma (nasceu texto: midia_chat "") ou se a imagem dele já é a da
    mensagem (PRESERVA/midia_igual). O post do canal de cupons com outra
    imagem — a do cupom — não vai."""
    if midia_aplicada or getattr(d, "motivo_midia", "") == PRESERVA_MIDIA_IGUAL:
        return True
    return (estado or {}).get("midia_chat") == SEM_MIDIA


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
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "evolucao")
    res = await _editar_medido(
        rastro, msg_id_dest, montada.texto, montada.imagem,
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
        # COALESCE resolve no banco). [Caso 47696] Só declaramos nova
        # origem de mídia com PROVA (midia_aplicada) — a mesma do mapa de
        # mídia aceita, abaixo: autorizar a troca não é tê-la feito.
        db_registrar_post(
            msg_id_dest, ofertas_familia, d.novo_score, montada.texto,
            montada.plat, norm.chat,
            estado.get("janela_fim", 0), edit_count + 1,
            midia_chat=(norm.chat if res.midia_aplicada else None),
            score_versao=V_CONTEUDO, exibidas=exibidas,
            lider_msg=montada.msg_id)
        # [Canais] A natureza mudou: o post muda de canal ANTES da
        # convergência (que compara com os vizinhos do canal dele).
        chave = await _no_canal_certo(
            msg_id_dest, exibidas, identity,
            midia_do_produto=_midia_do_produto(d, estado, res.midia_aplicada))
        if pos_escrita is not None:
            pos_escrita(chave)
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
        return True

    log_out.info(
        f"🔄 [SUBSTITUI_FALLBACK] {identity} "
        f"score {d.score_atual}→{d.novo_score} chat={norm.chat}")
    sent = await _substituir_post_com_midia(msg_id_dest, montada)
    if sent:
        # [Canais] reenviado no canal onde o post vive (a mesma rota da
        # substituição, pipeline.saida).
        nova = canais.chave(canais.canal(msg_id_dest), sent.id)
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
            # [Caso 47696] a origem da mídia só com prova: o reenvio pode
            # ter degradado para texto (a mesma prova do mapa, acima).
            midia_chat=(norm.chat if chave_midia(sent) else ""),
            score_versao=V_CONTEUDO, exibidas=exibidas,
            lider_msg=montada.msg_id, substitui=msg_id_dest)
        # [Canais] A natureza mudou: a transferência recuperável leva o post
        # reenviado ao canal dela, antes da convergência.
        chave = await _no_canal_certo(nova, exibidas, identity)
        if pos_escrita is not None:
            pos_escrita(chave)              # a chave NOVA, nunca a antiga
        log_out.info(
            f"✅ [SUBSTITUIDO_OK] {identity} "
            f"novo_id={chave} score={d.novo_score}")
    else:
        log_out.warning(f"⚠️ [SUBSTITUI_FALHOU] {identity}")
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
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "sincronizacao")
    if no_op:
        ok, midia_aplicada = True, False
    else:
        res = await _editar_medido(
            rastro, msg_id_dest, montada.texto, montada.imagem,
            # [Caso 47696] False como sempre — salvo a troca de natureza
            # (cupom → produto), em que o texto só sai com a imagem.
            exigir_imagem=d.exigir_imagem,
            trocar_midia=d.trocar_midia)
        ok, midia_aplicada = res.ok, res.midia_aplicada
    if not ok:
        log_out.warning(f"⚠️ [SYNC_FALHOU] {identity} chat={norm.chat}")
        return True
    if midia_aplicada:
        g.midia_aceita_set(msg_id_dest, getattr(norm, "midia_key", ""))
    db_registrar_post(
        msg_id_dest, ofertas_familia, score, montada.texto,
        montada.plat, estado.get("lider", "") or norm.chat,
        estado.get("janela_fim", 0), estado.get("edit_count", 0),
        # [Caso 47696] a origem da mídia só com prova (midia_aplicada).
        midia_chat=(norm.chat if midia_aplicada else None),
        score_versao=V_CONTEUDO, exibidas=exibidas)
    # [Canais] O líder mudou a natureza do post (12/12/2026, post 46738: a
    # campanha virou produto): muda de canal antes da convergência — com a
    # imagem do produto no ar (caso 47696).
    chave = await _no_canal_certo(
        msg_id_dest, exibidas, identity,
        midia_do_produto=_midia_do_produto(d, estado, midia_aplicada))
    if pos_escrita is not None:
        pos_escrita(chave)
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
    rastro = (medicao_edicao.novo_cid(msg_id_dest), "upgrade_midia")
    res = await _editar_medido(
        rastro, msg_id_dest, texto_atual, montada.imagem,
        exigir_imagem=False, trocar_midia=True)
    if not res.ok:
        log_out.warning(
            f"⚠️ [UPGRADE_MIDIA_FALHOU] {identity} chat={norm.chat}")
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
        # [Caso 47696] a origem da mídia só com prova: a edição com a
        # imagem recusada cai para a do texto (ok, sem mídia).
        midia_chat=(norm.chat if res.midia_aplicada else None))
    # score_versao NAO e passado: o score nao foi tocado, entao rotular
    # como v2 criaria um score v1 com etiqueta v2 — estado corrompido,
    # pior que continuar legado. O post moderniza quando o TEXTO evoluir.
    # [Caso 47696] `aplicada`: a imagem entrou de fato (prova da edição). Em
    # post que nasceu texto, é o que mostra se o MTProto põe mídia nele.
    log_out.info(
        f"🖼 [UPGRADE_MIDIA] {identity} {d.motivo_midia} "
        f"aplicada={'sim' if res.midia_aplicada else 'nao'} "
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
    # [Canais] O post nasce SÓ no canal da natureza do que exibe: a linha da
    # Fada no canal de cupons, o resto no principal (sem canal de cupons
    # ligado, tudo no principal). Sem cópia.
    canal = espelho_cupons.canal_da_natureza(chaves)
    t_envio = time.monotonic()
    sent = None
    # [Foto direto] UM estado para todas as tentativas: o limite de legenda
    # da conta, o plano (foto ou só texto) e o passo em curso, com a
    # IDENTIDADE dele (random_id). A nova tentativa (FloodWait, incerto ou
    # falha) repete o MESMO passo — o Telegram descarta a cópia do que já
    # aceitou — e nunca troca de plano sem uma recusa definitiva.
    envio = EnvioNovo()
    t = 0
    while t < _TENTATIVAS_ENVIO or (envio.pendente() and t < _TENTATIVAS_IDENTIDADE):
        t += 1
        try:
            sent = await _enviar_msg(montada.texto, img, canal=canal, envio=envio); break
        except FloodWaitError as e:
            log_out.warning(f"⏳ [ENVIO_FLOOD] seg={e.seconds} t={t} — espera fora da vaga "
                            f"e repete o MESMO envio")
            await asyncio.sleep(e.seconds)
        except EnvioIncerto:
            # O Telegram pode ter aceitado: a próxima tentativa repete a MESMA
            # identidade — se já entrou, a resposta traz a mensagem (nunca
            # troca de plano, nunca adota mensagem lida do canal).
            if t < _TENTATIVAS_IDENTIDADE:
                await asyncio.sleep(_ESPERAS_INCERTO_S[min(t, len(_ESPERAS_INCERTO_S)) - 1])
        except Exception as e:
            log_out.error(f"❌ envio t={t}: {e}")
            if t == 1: img = None
            elif t < _TENTATIVAS_ENVIO: await asyncio.sleep(2 ** t)
    if not sent and envio.pendente():
        passo = envio.passo
        desde = passo.desde.strftime("%H:%M:%S") if passo.desde else "?"
        log_out.error(
            f"❌ [ENVIO_INCERTO] @{montada.chat} id={montada.msg_id} {passo.rotulo} "
            f"{'aceito sem a mensagem' if envio.aceito_sem_id else 'sem confirmação'} "
            f"em {t} tentativas (1ª transmissão {desde} UTC): nada saiu com outra "
            f"identidade e nenhuma mensagem do canal foi adotada sem a resposta dela — "
            f"o post pode estar no canal sem registro")
    # [Foto direto] A MÍDIA PUBLICADA, não a preparada: o post saiu com a
    # foto só se o passo da foto foi aceito — a resposta da identidade dele
    # trouxe a mensagem (EnvioNovo.com_midia). O texto que não cabe na legenda sai sem foto, de
    # propósito; a recusa também pode tirá-la. A PROVA de mídia segue
    # exigindo, além disso, o Message devolvido (chave_midia) — E4.0.
    publicou_midia = bool(sent) and envio.com_midia()
    # Medição: só o envio ao Telegram (fila do _SEM_ENVIO, upload, SendMedia
    # e espera automática do Telethon) — sem texto, link ou destino real.
    # `foto`: direta (a foto da fonte, sem baixar), baixada (os bytes),
    # omitida_legenda (o texto não cabe na legenda da conta: só o texto, de
    # propósito), recusada / sem_imagem (só o texto) ou - (sem imagem).
    # `legenda_max`: o limite da conta comum; `legenda`: o texto final, em
    # caracteres; `transmissoes`: as chamadas de envio desta publicação (as
    # internas do Telethon não contam); `rpc_ms`: só a chamada aceita.
    log_sys.info(
        f"⏱ [ENVIO_MS] destino={canal} op=publicar "
        f"ms={round((time.monotonic() - t_envio) * 1000)} "
        f"resultado={'ok' if sent else ('incerto' if envio.pendente() else 'falha')} "
        f"tentativas={t} "
        f"midia={'sim' if publicou_midia else 'nao'} "
        f"foto={envio.foto or '-'} "
        f"legenda_max={envio.limite.valor if envio.limite else '-'} "
        f"legenda={envio.legenda_tam if envio.legenda_tam is not None else '-'} "
        f"transmissoes={envio.transmissoes} "
        f"rpc_ms={envio.rpc_ms if envio.rpc_ms is not None else '-'}")

    if not sent:
        log_out.error(f"❌ Envio falhou | @{montada.chat}")
        return False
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
            # gravado de propósito. [Foto direto] Pela mídia PUBLICADA
            # (publicou_midia): o retry, a legenda que não cabe e a recusa
            # podem ter mandado só o texto.
            db_registrar_post(
                chave, ofertas, score, montada.texto,
                montada.plat, norm.chat if norm else "",
                janela_fim, 0,
                chat_origem=norm.chat if norm else "",
                msg_id_origem=montada.msg_id,
                midia_chat=((norm.chat if norm else "") if publicou_midia else ""),
                score_versao=V_CONTEUDO,
                exibidas=(ofertas if exibidas is None else exibidas),
                superar=superar,
                lider_msg=montada.msg_id)
            if pos_escrita is not None:
                pos_escrita(chave)
            # [E4.0] Só o Message devolvido é prova: chave_midia(sent) diz o
            # que o Telegram REALMENTE publicou. Post só de texto
            # (publicou_midia False) não grava prova de mídia.
            if publicou_midia and chave_midia(sent):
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
            
