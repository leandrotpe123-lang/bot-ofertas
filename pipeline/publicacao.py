"""Camada 6 — Publicação: envio, edição e disputa."""
#
# Implementação: pipeline.publicacao_estado (idempotência e ponte de
# Origem), pipeline.publicacao_aplicadores (execução do caminho
# decidido) e pipeline.publicacao_log (observabilidade da decisão).
#
# Este arquivo retém a ORQUESTRAÇÃO: a cadeia de locks
# (origem → identidade → post), a chamada a
# decidir() sob o lock do post, e o roteamento para o aplicador.
# A DECISÃO mora aqui; a EXECUÇÃO mora nos aplicadores.
#
# [Frente 8] Dois acréscimos, ambos de roteamento:
#   · post FUNDIDO nunca recebe decisão: relido sob o lock, se tiver
#     fused_into a mensagem é redirecionada ao sobrevivente (nunca vira
#     post novo);
#   · depois que um caminho de CONTEÚDO persistiu (evolução,
#     sincronização, substituição, renascimento), a convergência roda
#     com o msg_id efetivo — FORA do lock do post e ainda dentro dos
#     locks de origem e identidade. A primeira publicação de uma oferta
#     sem família viva não dispara nada.
#
# _marcar NÃO é reexportado: é contrato interno da camada, não
# público.
from __future__ import annotations
import contextlib
import time
from dataclasses import replace
from typing import Optional

import config
import globals as g
import medicao_desempenho

from database import (db_exibida, db_get_post, db_ofertas_de_post,
                      db_origens_do_post)
from logger import log_out
from pipeline.decisao import impressao
from pipeline.decisao import (EVOLUIR, IGNORAR, RENASCER, SINCRONIZAR,
                              decidir)
from pipeline import canais
from pipeline import convergencia
from pipeline import espelho_cupons
from pipeline import exclusao
from pipeline import familia
from pipeline import origem
from pipeline import origem_apagada
from pipeline import reinjecao
from pipeline import retencao_cupons
from pipeline.natureza import natureza
from pipeline.resolucao_identidade import (eh_chave_destino, eh_chave_produto,
                                           eh_identidade_cupom)
from pipeline.montagem import MensagemMontada, materializar_imagem
from pipeline.mensagem_normalizada import MensagemNormalizada
from pipeline.enriquecimento import MensagemEnriquecida
from pipeline.publicacao_aplicadores import (
    _aplicar_evolucao,
    _aplicar_novo_envio,
    _aplicar_sincronizacao,
    _aplicar_upgrade_midia,
)
from pipeline.publicacao_estado import destino_vivo_de_origem
from pipeline.publicacao_log import _log_decisao


def _cupom_com_destino(ofertas) -> bool:
    """[ML lista] FATO: o candidato é CUPOM (âncora de cupom, nenhuma de
    produto) e DECLARA destino — a lista de cada cupom."""
    ofertas = list(ofertas or ())
    return eh_identidade_cupom(ofertas) and any(eh_chave_destino(k) for k in ofertas)


def _criacao_reservada(montada, norm, ofertas) -> bool:
    """[Fontes] Regra do dono (12/12/2026): a fonte SÓ IMAGEM
    (config.FONTES_SO_IMAGEM) nunca cria post. Vale para as duas rotas de
    post novo (novo envio e renascimento). Reservada: registra no log e
    nada publica. O cupom sem código de fora da Fada dos Cupons nem chega
    aqui: é descartado na entrada (pipeline.fontes)."""
    if norm is None:
        return False
    chat = str(getattr(norm, "chat", "") or "")
    if chat not in config.FONTES_SO_IMAGEM:
        return False
    log_out.info(
        f"🚫 [CRIACAO_RESERVADA] id={montada.msg_id} chat={chat} "
        f"motivo=FONTE_SO_IMAGEM — esta fonte não cria post; nada publicado")
    if _cupom_com_destino(ofertas):
        # [ML lista] Chegou ANTES de quem cria, com a lista de cupom: ela
        # vale quando o post nascer (decisao, exceção da fonte só imagem).
        # UMA nova passagem pelo ponto de entrada (pipeline.reinjecao), que
        # entra como edição e acha o post — o mesmo caminho da conversão
        # transitória, nunca um segundo caminho de escrita.
        from pipeline import reinjecao
        reinjecao.agendar(chat, int(getattr(norm, "msg_id", 0) or 0), "so_imagem_lista")
    return True


def _mesma_fonte_repostou(norm, msg_id_rel: int, ofertas) -> bool:
    """[Mesma fonte] O candidato é PRODUTO, a mesma fonte já está ligada
    ao post, e o texto desta mensagem difere (decisao.impressao) do de
    TODAS as mensagens dessa fonte ligadas ao post. A própria mensagem,
    se já ligada (a recuperada, a reentregue), está entre elas e é igual
    a si mesma: nunca é reenvio. Sem a impressão de alguma (reinício do
    processo): False — o comportamento anterior. Só leitura; quem decide
    é decisao.decidir."""
    if not any(eh_chave_produto(k) for k in (ofertas or ())):
        return False
    chat = str(getattr(norm, "chat", "") or "")
    msg_id = getattr(norm, "msg_id", None)
    if not chat or msg_id is None:
        return False
    ligadas = {(str(o), int(m)) for o, m in db_origens_do_post(msg_id_rel)}
    anteriores = [g.texto_origem_get(chat, m) for o, m in ligadas if o == chat]
    nova = impressao(getattr(norm, "texto_limpo", "") or "")
    if not anteriores or not nova or not all(anteriores):
        return False
    return all(a != nova for a in anteriores)


async def enviar(montada: MensagemMontada,
                 norm: Optional[MensagemNormalizada] = None,
                 *, enr: MensagemEnriquecida,
                 is_edit: bool = False) -> bool:
    """
    Publica ou edita mensagem no grupo destino.
    Aceita `is_edit` por coerência contratual com o orchestrator.
    Camada 1 do lock: serializa por OFERTA (ordem fixa) entre tasks que
    compartilham qualquer oferta. A camada 2 (lock do post) é aplicada
    dentro de _enviar_inner.

    ofertas/score vêm PRONTOS do enriquecimento em AMBOS os caminhos —
    esta camada CONSOME e nunca deriva (P2/P5). A edição recebe a porta
    pura (derivar); o efeito de memória de cupom ocorre 1x, só na
    publicação nova, dentro de enriquecer().
    `enr` é obrigatório e keyword-only: depois da F1d o orchestrator
    sempre o produz (derivar na edição, enriquecer no novo). Um guard
    tolerando None faria a publicação seguir com ofertas=[] — sem locks
    de identidade e sem família — em silêncio. O contrato recusa.
    """
    ofertas: list = enr.ofertas
    score:   int  = enr.score
    if norm is not None:
        # [Mesma fonte] o que esta mensagem DIZ, para a próxima da mesma
        # fonte saber se "nada mudou" (_mesma_fonte_repostou). Na edição,
        # atualiza. Só memória.
        g.texto_origem_set(norm.chat, norm.msg_id,
                           impressao(getattr(norm, "texto_limpo", "") or ""))
    # Destinos declarados do candidato — prontos do enriquecimento,
    # consumidos pela família e pela decisão. Vazio = comportamento
    # de antes.
    destinos: tuple = tuple(getattr(enr, "destinos", ()) or ())
    # [Corrida de adoção] Locks de identidade = ofertas concretas + os
    # mutexes SINTÉTICOS de adoção (cupom sem nome, container LIVE), numa
    # única ordenação — a ordem global de aquisição continua total. Os
    # mutexes só serializam: nunca entram em `ofertas` (família, banco,
    # decisão). Ver familia.mutexes_de_adocao.
    travas = sorted(set(ofertas) | set(familia.mutexes_de_adocao(
        ofertas, destinos, _container_de(norm, ofertas),
        ancora=_pagina_exibida(norm))))

# ── Camada 0: ORIGEM (Fase 1 do MB) — lock mais externo (I6) ──
    if norm is not None:
        async with medicao_desempenho.lock_medido(
                "origem", await origem.lock_origem(norm.chat, norm.msg_id)):
            if origem_apagada.apagada(norm.chat, norm.msg_id):
                # [Origem apagada] a fonte apagou esta mensagem enquanto
                # ela estava na fila: nada publica nem edita. Conferido
                # sob o MESMO lock em que a exclusão a marca.
                log_out.info(
                    f"🗑 [ORIGEM_APAGADA] ({norm.chat},{norm.msg_id}) — "
                    f"apagada na fonte antes de publicar; descartada")
                return True
            dest_fix = destino_vivo_de_origem(norm.chat, norm.msg_id)
            if dest_fix and not is_edit:
                log_out.info(
                    f"🔗 [ORIGEM_JA_PUBLICADA] ({norm.chat},{norm.msg_id})"
                    f"→post:{dest_fix} — NEW absorvido (I3)")
                return True
            if _identidade_pendente(norm, ofertas):
                # [Caso 47696] o que sobrou de uma conversão incompleta não
                # é a identidade da mensagem, e a passagem com o link que
                # faltou JÁ vem (pipeline.reinjecao): nada decide, nada
                # escreve, nada vincula — nem a família, nem a origem.
                log_out.info(
                    f"⏳ [IDENTIDADE_PENDENTE] ({norm.chat},{norm.msg_id}) "
                    f"ofertas={sorted(ofertas)} — "
                    f"{norm.links_sem_conversao} link(s) sem conversão e nova "
                    f"passagem agendada: nada decidido, nada vinculado")
                return True
            if dest_fix and _vinculo_reavaliado(norm, ofertas, dest_fix):
                dest_fix = None
            if ofertas:
                async with contextlib.AsyncExitStack() as stack:
                    for chave in travas:
                        await stack.enter_async_context(medicao_desempenho.lock_medido(
                            "identidade", await exclusao.lock_identidade(chave)))
                    return await _enviar_resolvido(
                        montada, norm, ofertas, score, is_edit, dest_fix,
                        destinos=destinos)
            return await _enviar_resolvido(
                montada, norm, ofertas, score, is_edit, dest_fix,
                destinos=destinos)
    if ofertas:
        async with contextlib.AsyncExitStack() as stack:
            for chave in travas:
                await stack.enter_async_context(medicao_desempenho.lock_medido(
                    "identidade", await exclusao.lock_identidade(chave)))
            return await _enviar_resolvido(montada, norm, ofertas, score,
                                           is_edit, destinos=destinos)
    return await _enviar_resolvido(montada, norm, ofertas, score, is_edit,
                                   destinos=destinos)


# ── [Frente 8] Redirecionamento de post fundido ────────────────────
_MAX_REDIRECIONAMENTOS = 3


class _PostFundido(Exception):
    """O post alvo foi fundido entre a resolução da família e o lock.
    Levantada ANTES de decidir(): nenhuma decisão sobre post fundido."""

    def __init__(self, perdedor: int, sobrevivente: int, status: str):
        super().__init__(f"post:{perdedor} fundido em post:{sobrevivente}")
        self.perdedor = perdedor
        self.sobrevivente = sobrevivente
        self.status = status


class _AdocaoObsoleta(Exception):
    """[Cupom sem nome] o post escolhido por adoção genérico × assinatura
    deixou de ser complementar entre a resolução da família e o lock.
    Levantada ANTES de decidir(): refaz a busca, sem alvo fixo."""


async def _enviar_resolvido(montada: MensagemMontada,
                            norm: Optional[MensagemNormalizada],
                            ofertas: list,
                            score: int,
                            is_edit: bool = False,
                            dest_fix=None,
                            *, destinos: tuple = ()) -> bool:
    """_enviar_inner + as duas pontas da Frente 8, dentro dos locks de
    origem e identidade que enviar() já segura:
      · post alvo fundido → refaz com o sobrevivente como alvo fixo;
      · caminhos de conteúdo que persistiram → convergência, FORA do
        lock do post (o finally roda depois de o lock ser solto)."""
    escritas: list = []
    try:
        for _ in range(_MAX_REDIRECIONAMENTOS + 1):
            try:
                return await _enviar_inner(
                    montada, norm, ofertas, score, is_edit, dest_fix,
                    destinos=destinos, escritas=escritas)
            except _PostFundido as f:
                log_out.info(
                    f"🔀 [REDIRECIONADO_FUSAO] id={montada.msg_id} "
                    f"chat={getattr(norm, 'chat', '')} post:{f.perdedor} "
                    f"→ post:{f.sobrevivente}")
                if f.status in ("pendente", "falhou"):
                    convergencia.agendar_remocao(f.perdedor)
                dest_fix = f.sobrevivente
            except _AdocaoObsoleta:
                continue
        log_out.warning(
            f"⚠️ [REDIRECIONAMENTO_ESGOTADO] id={montada.msg_id} — cadeia "
            f"de fusão com mais de {_MAX_REDIRECIONAMENTOS} saltos; "
            f"nada publicado")
        return True
    finally:
        for escrito in escritas:
            await convergencia.consolidar(escrito)


def _identidade_pendente(norm, ofertas) -> bool:
    """[Caso 47696] A identidade desta passagem é só o que SOBROU de uma
    conversão incompleta — nenhuma âncora forte, link sem converter — e a
    nova passagem da série da conversão já está agendada?"""
    return (getattr(norm, "links_sem_conversao", 0) > 0
            and not familia.fortes(ofertas)
            and reinjecao.em_curso(norm.chat, norm.msg_id))


def _ancoras_do_post(msg_id_dest) -> set:
    return set(db_ofertas_de_post(msg_id_dest)) | db_exibida(msg_id_dest)


def _vinculo_reavaliado(norm, ofertas, dest_fix) -> bool:
    """[Caso 47696] O vínculo desta origem é PROVISÓRIO (encontro fraco,
    pipeline.origem) e a mensagem agora mostra um PRODUTO que o post não
    tem, sem nada forte em comum com ele: o vínculo não fixa o alvo — a
    família decide de novo, pelo que a mensagem é agora."""
    produtos = {k for k in ofertas if eh_chave_produto(k)}
    if not produtos or not origem.provisorio(norm.chat, norm.msg_id):
        return False
    if familia.fortes(ofertas) & _ancoras_do_post(dest_fix):
        return False
    log_out.info(
        f"🔓 [VINCULO_PROVISORIO] ({norm.chat},{norm.msg_id})→post:{dest_fix}"
        f" — ligado por encontro fraco; agora mostra {sorted(produtos)}, que o"
        f" post não tem: a família decide de novo")
    return True


def _encontro_fraco(d, ofertas, msg_id_rel, pontes: bool) -> bool:
    """[Caso 47696] O encontro que vai virar vínculo de origem é FRACO? A
    mensagem não foi aplicada ao post (descarte), não chegou por uma das
    pontes com prova (destino, código, número, lançamento) e não tem nada
    forte em comum com ele."""
    if d.acao != IGNORAR or pontes:
        return False
    return not (familia.fortes(ofertas) & _ancoras_do_post(msg_id_rel))


def _muda_natureza(ofertas, exibida, msg_id_rel) -> bool:
    """[Caso 47696] FATO: a mensagem é PRODUTO e o post é da linha de
    cupons — pelo que exibe, ou por ainda viver no canal de cupons (o post
    que já mostra produto ali: escrito antes desta frente, ou com a mudança
    de canal em aberto). Escrever o texto dela o transforma em produto: a
    imagem tem de ser a dela, junto com o texto (decisao)."""
    if not any(eh_chave_produto(k) for k in (ofertas or ())):
        return False
    return (espelho_cupons.da_linha_de_cupons(exibida)
            or canais.canal(msg_id_rel) == canais.CUPONS)


def _natureza_preservada(norm, exibida) -> bool:
    """O post EXIBE um produto e a mensagem não é de produto? Então ela não
    substitui o post (pipeline.natureza é a decisão única de natureza)."""
    if norm is None or not any(eh_chave_produto(k) for k in (exibida or ())):
        return False
    return natureza(norm) != "produto"


def _pagina_exibida(norm) -> str:
    """[Destino comum] A página que a mensagem exibe, para o encontro por
    destino: a âncora de URL — vazia quando o link é de um PRODUTO (o
    produto-veículo de um cupom nunca é a página da campanha). Sem página
    própria, a raiz do domínio quando ela é o 1º link (a vitrine): ponto de
    encontro, nunca identidade (a ponte exige prova além dela —
    familia.encontro_por_destino)."""
    if norm is None or getattr(norm, "ids_globais", None):
        return ""
    return (getattr(norm, "ancora_url", "") or getattr(norm, "pagina_raiz", "")
            or "")


def _container_de(norm: Optional[MensagemNormalizada], ofertas: list) -> str:
    """[Container] a chave da live da mensagem, quando a identidade dela
    é outra (forte): só serve para ADOTAR o post da mesma live com
    título equivalente se o forte não achou família (familia). Vazio
    quando não há live ou quando a live já é a própria oferta."""
    if norm is None:
        return ""
    ancora = getattr(norm, "ancora_url", "") or ""
    container = f"{norm.plat}|url|{ancora}" if ancora else ""
    if container in ofertas or not familia.eh_chave_container(container):
        return ""
    return container


def _limite_texto(estado: dict, chave_aceita: str) -> int:
    """Tamanho máximo do texto do post: legenda quando ele tem (ou pode
    ter) mídia, mensagem de texto quando nasceu sem. Na dúvida, legenda."""
    midia = estado.get("midia_chat")
    if midia is None or midia or chave_aceita:
        return retencao_cupons.LIMITE_LEGENDA
    return retencao_cupons.LIMITE_TEXTO


async def _enviar_inner(montada: MensagemMontada,
                        norm: Optional[MensagemNormalizada],
                        ofertas: list,
                        score: int,
                        is_edit: bool = False,
                        dest_fix=None,
                        *, destinos: tuple = (),
                        escritas: Optional[list] = None) -> bool:
    """Corpo real de enviar() — dentro dos locks de oferta. Acha o post
    parente por sobreposição, trava o post candidato, re-verifica sob o
    lock e decide pelo score (decisão intocada).

    [Frente 8] `escritas` recebe o msg_id efetivo de cada caminho de
    conteúdo que persistiu — insumo da convergência."""
    identity = ofertas[0] if ofertas else None   # rótulo de log
    pos = escritas.append if escritas is not None else None
    # Houve post parente? Só então uma publicação NOVA (estado sumido
    # sob o lock) pode ter vizinhos a convergir. Sem família viva, a
    # primeira publicação não dispara convergência nenhuma.
    alvo_existente = False
    exibidas_msg = None          # None = as próprias ofertas (aplicadores)

    if norm is not None and (ofertas or dest_fix):
        # Alvo FIXADO pelo vínculo de Origem (I2): edit de origem
        # vinculada nunca re-casa por conteúdo em outro post.
        container = _container_de(norm, ofertas)
        ancora = _pagina_exibida(norm)
        # O texto publicado traz o link da live: a composição EXIBIDA
        # inclui a chave do container (fraca — não conta como estrutura),
        # para que mensagens só-live do mesmo produto continuem achando o
        # post depois que um forte virou a referência dele.
        # [Encontro por destino] O cupom sem código exibe, do mesmo jeito,
        # o fato da página que publica (familia.link_exibido).
        link = familia.link_exibido(ofertas, ancora, destinos, container)
        # [Código declarado] o código ESCRITO sem crase, em posição de item
        # de cupom, também é fato exibido (nunca âncora).
        escritos = familia.codigos_no_texto(
            ofertas, getattr(norm, "texto_analise", "") or "",
            getattr(norm, "cupons", ()) or ())
        exibidas_msg = (list(ofertas) + ([container] if container else [])
                        + ([link] if link else []) + escritos)
        msg_id_rel = familia.post_da_familia(
            ofertas, dest_fix, destinos, titulo=montada.texto,
            container=container, link=link,
            completa=not getattr(norm, "links_sem_conversao", 0))
        # [CUPOM SEM CÓDIGO] lançamento × liberação — só mensagem NOVA de
        # cupom sem código. Em SOMBRA (padrão) a família é a mesma de
        # sempre: só registra. Em ATIVO, a família escolhida pela regra
        # nova não passa pela revalidação da ADOÇÃO (que a recusaria e
        # refaria a busca em laço).
        via_lancamento = False
        via_destino = False
        via_codigo = False
        via_numero = False
        prova_destino = ""
        if not dest_fix and not is_edit:
            msg_id_rel, via_lancamento = familia.lancamento_cupom(
                ofertas, norm.texto_analise, norm.chat, norm.msg_id,
                msg_id_rel, destinos=destinos, container=container)
            if msg_id_rel is None:
                # [Encontro por destino] cupom sem código × evento da mesma
                # página e do mesmo lançamento. Só sem família. A NOVA da
                # Frente M diz que a mensagem não é o lançamento do post que
                # ELA julgou (cupom × cupom); não diz nada do post do outro
                # lado da página, que esta regra julga com a mesma régua.
                achado = familia.encontro_por_destino(
                    ofertas, ancora, norm.texto_analise, norm.chat,
                    norm.msg_id, destinos=destinos, container=container)
                msg_id_rel, prova_destino = achado or (None, "")
                via_destino = msg_id_rel is not None
            if msg_id_rel is None:
                # [Código declarado] cupom sem crase × o mesmo código que
                # outra fonte declarou, com o mesmo benefício. Só sem
                # família, depois das outras pontes.
                msg_id_rel = familia.encontro_por_codigo(
                    ofertas, escritos, norm.texto_analise, norm.chat,
                    norm.msg_id, destinos=destinos, container=container)
                via_codigo = msg_id_rel is not None
            if msg_id_rel is None:
                # [Identidade numérica] o mesmo cupom sem código em outro
                # nível de detalhe ("R$ 20 OFF" × "R$ 20 OFF em R$ 60"), sem
                # chave em comum: números compatíveis + prova (condição
                # declarada igual, ou a mesma página única). Só sem família,
                # e fora da Frente M (que é a autoridade do tempo no ML e na
                # Shopee). Depois do código: o mesmo código prova mais, e o
                # código mencionado diferente nunca junta pelo número.
                achado = familia.encontro_numerico(
                    ofertas, norm.texto_analise, norm.chat, norm.msg_id,
                    link=link, destinos=destinos, container=container,
                    fatos_texto=escritos)
                msg_id_rel = achado[0] if achado else None
                via_numero = msg_id_rel is not None
        if msg_id_rel is not None:
            alvo_existente = True
            post_lock = await exclusao.lock_post(msg_id_rel)
            async with medicao_desempenho.lock_medido("post", post_lock):
                estado = db_get_post(msg_id_rel)   # re-verifica sob o lock
                if estado and estado.get("fused_into"):
                    # [Frente 8] fundido: nenhuma decisão aqui — e nunca
                    # o fallback "PUBLICAR" (ciclo morto → post novo).
                    raise _PostFundido(msg_id_rel, estado["fused_into"],
                                       estado.get("delete_status") or "")
                if estado and estado.get("delete_status"):
                    # [Frente M] o DONO apagou este post sem post que
                    # ficou (pipeline.post_apagado): até o fim da vida ele
                    # segue dono da identidade e das origens, mas nada vai
                    # ao canal — nem edição no apagado, nem post novo.
                    log_out.info(
                        f"🗑 [APAGADO_DONO_ABSORVIDO] "
                        f"({getattr(norm, 'chat', '')},{getattr(norm, 'msg_id', '')})"
                        f"→post:{msg_id_rel} — apagado pelo dono; nada vai ao canal")
                    return True
                if (not dest_fix and not via_lancamento and not via_destino
                        and not via_codigo and not via_numero
                        and familia.adocao_obsoleta(msg_id_rel, ofertas,
                                                    link)):
                    # [Cupom sem nome] adoção revalidada sob o lock: o
                    # alvo deixou de ser complementar → nova busca.
                    raise _AdocaoObsoleta()
                agora = time.time()
                # [E4.0] O fato da mídia aceita é lido AQUI, pelo
                # orquestrador, e entregue à decisão. decisao.py
                # permanece pura. A leitura acontece sob o lock do
                # post, o mesmo que serializa a escrita do mapa.
                # [E5.0] CONGELADO numa variável: a eventual segunda
                # decisão do Portão A reusa exatamente este valor —
                # reler _MIDIA_ACEITA entre as duas seria decidir com
                # dois fatos diferentes.
                chave_aceita = g.midia_aceita_get(msg_id_rel)
                # FATOS DE FAMÍLIA, também lidos sob o lock e CONGELADOS
                # pela mesma razão: as duas decisões do Portão A usam os
                # mesmos fatos. Destino > mecanismo (decisao, DECISÃO 0).
                destino_candidato = bool(destinos)
                destino_post = familia.tem_destino(msg_id_rel)
                # [Frente 8b] FATO estrutural, também congelado: a
                # composição forte do candidato contra o que o post EXIBE
                # (nunca o que ele só aprendeu, nunca a imagem).
                exibida_rel = db_exibida(msg_id_rel)
                composicao = familia.relacao_composicao(ofertas, exibida_rel)
                preservada = _natureza_preservada(norm, exibida_rel)
                if preservada:
                    # [Destino comum] Post de PRODUTO nunca vira texto de
                    # outra natureza (cupom, evento): caso real 17/11, o
                    # cupom BLACKPRIME15 do Samuel ("Teste aqui" → o
                    # notebook) EVOLUIU o post 38370 do Notebook ASUS e o
                    # título e o preço sumiram. Como todo REDUZ, não troca
                    # texto nem imagem. A edição do LÍDER segue a própria
                    # fonte (SINCRONIZAR, na decisão, antes deste fato).
                    log_out.info(
                        f"🛡 [NATUREZA_PRESERVADA] post:{msg_id_rel} exibe produto;"
                        f" ({getattr(norm, 'chat', '')},{getattr(norm, 'msg_id', '')})"
                        f" não é produto — não substitui")
                    composicao = familia.REDUZ
                elif (composicao is None and familia.so_container(ofertas)
                        and familia.fortes(exibida_rel)):
                    # [Container] o título casou, mas a mensagem só tem a
                    # live e o post já exibe identidade FORTE: substituir
                    # o texto apagaria o forte — o título nunca sobrescreve
                    # identidade forte. Como todo REDUZ, também não troca
                    # a imagem do post (decisao, [24423]).
                    composicao = familia.REDUZ
                # [ML lista] A versão COM DESTINO (cada cupom com a sua
                # lista) sobre o post só-mecanismo (`/sec/`) que não traz
                # todos os cupons exibidos: o texto composto mantém no ar
                # os que só o post tinha (retencao_cupons). A decisão
                # recebe a composição do que vai ser EXIBIDO — que cobre
                # tudo e acrescenta a lista (AMPLIA). Sem retenção segura,
                # nada muda: a edição segue bloqueada. O texto composto só
                # vai ao ar se a decisão for EVOLUIR (ver abaixo).
                composta = None
                # Nunca para a natureza preservada: o texto composto
                # ainda seria o do cupom/evento no lugar do produto.
                if (destino_candidato and not destino_post and not preservada
                        and composicao in (familia.REDUZ, familia.PARCIAL)):
                    composta = retencao_cupons.reter(
                        montada.texto, estado.get("texto") or "",
                        familia.fortes(exibida_rel) - familia.fortes(ofertas),
                        limite=_limite_texto(estado, chave_aceita))
                    if composta is not None:
                        composicao = familia.relacao_composicao(
                            list(ofertas) + list(composta.retidas),
                            exibida_rel)
                # [Mesma fonte] FATO de origem, lido sob o lock e
                # CONGELADO como os outros: a mesma fonte já está ligada
                # ao post por OUTRA mensagem. A regra é da decisão.
                mesma_fonte = (not is_edit
                               and _mesma_fonte_repostou(norm, msg_id_rel,
                                                         ofertas))
                # [Fontes] FATO de origem, congelado como os outros: a fonte
                # é SÓ IMAGEM (config.FONTES_SO_IMAGEM). A regra é da decisão.
                so_imagem = str(norm.chat) in config.FONTES_SO_IMAGEM
                # [ML lista] FATO, congelado como os outros: cupom com destino.
                cupom_com_destino = _cupom_com_destino(ofertas)
                # [Caso 47696] FATO, congelado como os outros: a escrita
                # transformaria o post de cupom em produto.
                muda_natureza = _muda_natureza(ofertas, exibida_rel, msg_id_rel)
                d = decidir(norm, montada, score, estado, agora, is_edit,
                            midia_key_aceita=chave_aceita,
                            midia_candidata=norm.tem_midia,
                            destino_candidato=destino_candidato,
                            destino_post=destino_post,
                            composicao=composicao,
                            retencao=composta is not None,
                            mesma_fonte=mesma_fonte,
                            so_imagem=so_imagem,
                            cupom_com_destino=cupom_com_destino,
                            muda_natureza=muda_natureza)

                # ══ [E5.0] PORTÃO A — MATERIALIZAÇÃO SOB DEMANDA ══
                # Só quando a política AUTORIZOU tocar a imagem
                # publicada. Fica aqui, antes de _log_decisao, do
                # roteamento e dos efeitos de família: o log jamais
                # pode registrar a decisão otimista se a aplicada for
                # a provada.
                if d.trocar_midia:
                    montada = replace(
                        montada, imagem=await materializar_imagem(norm))
                    if montada.imagem is None:
                        # Materialização falhou. REDECIDE com o fato
                        # provado, reusando estado, `agora` e chave
                        # aceita — só o fato muda. Nenhum campo de `d`
                        # é editado à mão: a política continua soberana
                        # e é ela que rebaixa trocar_midia,
                        # exigir_imagem e permite_substituir. É o que
                        # impede "Telegram tem mídia" + "download
                        # falhou" de alcançar o delete+repost.
                        d = decidir(norm, montada, score, estado, agora,
                                    is_edit,
                                    midia_key_aceita=chave_aceita,
                                    midia_candidata=False,
                                    destino_candidato=destino_candidato,
                                    destino_post=destino_post,
                                    composicao=composicao,
                                    retencao=composta is not None,
                                    mesma_fonte=mesma_fonte,
                                    so_imagem=so_imagem,
                                    cupom_com_destino=cupom_com_destino,
                                    muda_natureza=muda_natureza)

                # [ML lista] Só a EVOLUÇÃO leva o texto composto. Na
                # SINCRONIZAÇÃO o líder espelha a PRÓPRIA mensagem e o
                # bloco retido (de outra fonte) que já está no ar fica —
                # nunca um código que o próprio líder tirou. Qualquer
                # outra ação: nada composto.
                if d.acao == SINCRONIZAR:
                    composta = retencao_cupons.manter(
                        montada.texto, estado.get("texto") or "", ofertas,
                        exibida_rel,
                        limite=_limite_texto(estado, chave_aceita))
                elif d.acao != EVOLUIR:
                    composta = None
                exibir = list(ofertas)
                if composta is not None:
                    montada = replace(montada, texto=composta.texto)
                    exibir = list(ofertas) + list(composta.retidas)
                    exibidas_msg = list(exibidas_msg) + list(composta.retidas)
                    if d.acao == SINCRONIZAR:
                        d = replace(d, texto_igual=(
                            montada.texto == (estado.get("texto") or "")))
                    log_out.info(
                        f"🧩 [CUPONS_RETIDOS] post:{msg_id_rel} {d.motivo} "
                        f"manteve {list(composta.retidas)} "
                        f"(id={norm.msg_id} chat={norm.chat})")

                # ══ [Frente 8b] VEREDITO ESTRUTURAL — autoridade única ══
                # Toda escrita de CONTEÚDO num post existente (evolução,
                # sincronização, renascimento) passa pelo MESMO veredito,
                # antes de ir ao Telegram. BLOQUEAR = a escrita criaria
                # duplicidade que nenhum conteúdo real resolve: o texto
                # não é aplicado (IGNORAR) e o estado válido anterior
                # fica. A mídia continua sendo decidida pela política —
                # IGNORAR + trocar_midia segue o caminho de upgrade.
                if d.acao in (EVOLUIR, SINCRONIZAR, RENASCER):
                    v = convergencia.avaliar(
                        -1 if d.acao == RENASCER else msg_id_rel,
                        exibir if d.acao != RENASCER else ofertas, score,
                        superar=(msg_id_rel if d.acao == RENASCER else None),
                        chat=norm.chat, msg_id=norm.msg_id)
                    if not v.permitido:
                        d = replace(d, acao=IGNORAR, motivo=v.motivo)
                elif d.motivo == "COMPOSICAO_PERDERIA_IDENTIDADE":
                    # Texto já bloqueado pela composição; a auditoria só
                    # registra se o conteúdo do candidato ficou sem
                    # representação real (mesma autoridade, mesmo registro).
                    convergencia.auditar_composicao(
                        msg_id_rel, ofertas, score,
                        chat=norm.chat, msg_id=norm.msg_id)

                if d.acao != "PUBLICAR":
                    if norm is not None:
                        # Encontro registra (I1): edits futuros desta
                        # origem roteiam direto ao mesmo post lógico.
                        # [Caso 47696] Encontro FRACO registra PROVISÓRIO.
                        origem.registrar(
                            norm.chat, norm.msg_id, msg_id_rel,
                            provisorio=_encontro_fraco(
                                d, ofertas, msg_id_rel,
                                pontes=(via_lancamento or via_destino
                                        or via_codigo or via_numero)))
                    identity = f"post:{msg_id_rel}"
                    _log_decisao(d, montada, norm, estado, score, agora, identity)

                    if d.acao == "IGNORAR" and d.na_janela:
                        # [F6] APRENDER ≠ EVOLUIR. A mensagem já
                        # casou validamente com este post (linha
                        # 110) e o ciclo está vivo; se ela trouxe
                        # âncora nova, a FAMÍLIA aprende — o texto
                        # vencedor não muda. Sem isto a âncora se
                        # perde e o próximo grupo que a use abre um
                        # post duplicado.
                        # A guarda `na_janela` é obrigatória: post
                        # com ciclo encerrado não absorve nada.
                        # [Destino comum] Só quem entrou pelo encontro por
                        # destino com a prova FORTE — página + benefício
                        # provado igual — herda também a âncora de dono
                        # morto. A prova por título (vitrine) relaciona os
                        # anúncios, mas não herda; os outros caminhos, não.
                        familia.absorver(
                            msg_id_rel, ofertas,
                            herdar_de_morto=(prova_destino
                                             == familia.PROVA_BENEFICIO))

                    
                    if d.acao == "IGNORAR" and d.trocar_midia:
                        # [FASE 2] O texto não evolui, mas a mídia
                        # pode. Uma decisão não mata a outra.
                        return await _aplicar_upgrade_midia(
                            montada, norm, d, estado, msg_id_rel,
                            identity)

                    if d.acao == "RENASCER":
                        if _criacao_reservada(montada, norm, ofertas):
                            return True
                        # Reativação em ciclo vivo → post NOVO. Absorve a
                        # UNIÃO (família antiga + candidato) para que o
                        # INSERT OR REPLACE em oferta_index reaponte TODAS
                        # as âncoras ao post novo — o antigo é orfanado do
                        # índice e vira histórico (a mensagem antiga
                        # permanece no canal, por decisão de negócio).
                        ofertas_renasce = familia.unir(msg_id_rel, ofertas)
                        log_out.info(
                            f"🐣 TL | id={montada.msg_id} chat={norm.chat} | "
                            f"{d.motivo} | supersede={msg_id_rel}")
                        # ══ [E5.0] PORTÃO B — RENASCER ══
                        # RENASCER é PUBLICAÇÃO NOVA e NÃO passa por
                        # _com_midia: chega aqui com trocar_midia=False.
                        # Ainda assim precisa dos bytes, porque
                        # _aplicar_novo_envio usa montada.imagem
                        # independentemente da decisão de troca. Se a
                        # materialização falhar, não há redecisão: o
                        # próprio aplicador degrada para envio sem
                        # imagem, como já fazia.
                        # [Foto direto] Publicação nova: a foto da fonte
                        # vai direto (pipeline.foto_da_fonte); baixar é o
                        # plano B da saída.
                        montada = replace(
                            montada, imagem=await materializar_imagem(
                                norm, referencia=True))
                        return await _aplicar_novo_envio(
                            montada, norm, ofertas_renasce, score,
                            identity, exibidas=exibidas_msg,
                            superar=msg_id_rel, pos_escrita=pos)

                    if d.acao == "SINCRONIZAR":
                        # Edição do líder → espelha o conteúdo no post,
                        # SEM incrementar edit_count (não é evolução).
                        # Preserva família (união), líder, janela e o
                        # próprio contador.
                        ofertas_familia = familia.unir(msg_id_rel, ofertas)
                        return await _aplicar_sincronizacao(
                            montada, norm, score, estado, msg_id_rel,
                            ofertas_familia, identity, d,
                            exibidas=exibidas_msg, pos_escrita=pos)

                    if d.acao != "EVOLUIR":
                        log_out.info(
                            f"🧭 TL | id={montada.msg_id} chat={norm.chat} | "
                            f"DESCARTE | motivo={d.motivo} "
                            f"midia={d.motivo_midia}")
                        return True

                    msg_id_dest = estado["msg_id_dest"]
                    edit_count  = estado.get("edit_count", 0) or 0

                    # UNIÃO DA FAMÍLIA — regra de negócio: ao evoluir, as
                    # ofertas registradas passam a ser a UNIÃO das do post
                    # existente com as da mensagem (X + Y). Lê o post ANTES
                    # de remover/regravar; a família só cresce, então a união
                    # é sempre superconjunto do post e nada legítimo se perde.
                    # Vale para os dois caminhos abaixo (edição e
                    # substituição), que partem do mesmo msg_id_dest. Sem
                    # isto, o registro gravaria só as ofertas da mensagem e
                    # descartaria as exclusivas do post — quebrando a
                    # conectividade e duplicando a família.
                    ofertas_familia = familia.unir(msg_id_dest, ofertas)

                    return await _aplicar_evolucao(
                        montada, norm, d, estado, msg_id_dest,
                        edit_count, ofertas_familia, identity,
                        exibidas=exibidas_msg, pos_escrita=pos)
                # d.acao == PUBLICAR: estado sumiu sob o lock (substituído/
                # limpo por outra task) → cai para NOVO ENVIO

    # ═════════════════════════════════════════════════════════════
    # NOVO ENVIO (sem post parente vivo)
    # ═════════════════════════════════════════════════════════════
    # ══ [E5.0] PORTÃO B — PUBLICAÇÃO NOVA ══
    # Sítio ÚNICO onde convergem todas as rotas de publicação nova:
    # msg_id_rel is None, norm ausente / sem ofertas / sem dest_fix, e
    # PUBLICAR com o estado desaparecido sob o lock. Nenhuma delas
    # passou pelo Portão A (todas chegam com trocar_midia=False ou sem
    # decisão nenhuma), então não há dupla materialização. A fachada
    # tolera norm=None e devolve None sem tocar a rede.
    if _criacao_reservada(montada, norm, ofertas):
        return True
    # [Foto direto] A foto da fonte vai direto ao canal, sem baixar e sem
    # reenviar os bytes (pipeline.foto_da_fonte); o download é o plano B da
    # saída, só se o Telegram recusar a referência.
    montada = replace(montada, imagem=await materializar_imagem(
        norm, referencia=True))
    return await _aplicar_novo_envio(
        montada, norm, ofertas, score, identity,
        exibidas=exibidas_msg,
        pos_escrita=(pos if alvo_existente else None))
 
