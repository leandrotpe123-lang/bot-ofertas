"""Camada 2 — Orquestração / Sequência do pipeline.

Responsabilidade ÚNICA: chamar as camadas na ordem correta e propagar
is_edit até a publicação. Não toma decisão de negócio, não conhece
fila, heap, worker nem prioridade.

Lê g._buf e g._w_ativos SOMENTE para compor telemetria (profundidade
de fila e workers ativos nas linhas de log). Não muta esse estado — a
máquina de concorrência é de pipeline.orchestrator_fila.

CONTRATO INTERNO DA CAMADA — LEIA ANTES DE ALTERAR:
  _pipeline tem prefixo `_`, mas NÃO é privado deste arquivo: é
  chamado por _worker_loop em pipeline.orchestrator_fila. O underscore
  foi PRESERVADO na extração para não renomear nada fora de escopo —
  dívida registrada, não descuido. Não é reexportado por
  pipeline.orchestrator.

Extraído de pipeline.orchestrator sem qualquer alteração de
comportamento.
"""
from __future__ import annotations

import globals as g
import transitorio
from logger import log_sys
from pipeline.deduplicacao import deve_enviar_async
from pipeline.enriquecimento import enriquecer_edicao, enriquecer
from pipeline.identidade import checar_e_marcar
from pipeline.ingestao import ingerir
from pipeline.montagem import montar
from pipeline.normalizacao import normalizar
from pipeline import curadoria, fontes, origem_apagada, reinjecao
from pipeline.publicacao import destino_vivo_de_origem, enviar


# ── Pipeline principal ────────────────────────────────────────────
async def _pipeline(event, is_edit: bool = False) -> None:
    """
    Fluxo da pipeline. Chama cada camada na ordem e propaga is_edit
    até a publicação. Não toma decisão de negócio.
    """
    msg_id = event.message.id

    # ── Camada 1: Ingestão (primeiro — fornece o chat canônico) ──
    try:
        bruta = await ingerir(event)
    except Exception as e:
        log_sys.error(f"❌ ingestao: {e}")
        return

    # ── Origem APAGADA na fonte enquanto esperava: nem entra (nova ou
    #    edição). Best-effort sem lock; a autoridade é a publicação.
    if origem_apagada.apagada(bruta.chat, msg_id):
        log_sys.info(
            f"🧭 TL | id={msg_id} chat={bruta.chat} | DESCARTE | "
            f"motivo=ORIGEM_APAGADA")
        return

    # ── Idempotência (somente novas) — chave (chat canônico, msg_id) ──
    #    [Curadoria] A segurada que o aval soltou já foi marcada quando
    #    chegou; a reinjeção dela (prova no banco) não é repetição.
    if (not is_edit and not curadoria.reinjecao(event)
            and await checar_e_marcar(f"{bruta.chat}:{msg_id}")):
        log_sys.info(
            f"🧭 TL | id={msg_id} chat={bruta.chat} | DESCARTE | "
            f"motivo=JA_PROCESSADO")
        return

    # ── Fast-path ORIGEM (Fase 1): NEW de origem já publicada nem entra
    #    no pipeline — evita efeito colateral no cupom_idx, claim e SAT.
    #    Best-effort sem lock; a autoridade (com lock) é a publicação.
    if not is_edit:
        _dv = destino_vivo_de_origem(bruta.chat, msg_id)
        if _dv:
            log_sys.info(
                f"🧭 TL | id={msg_id} chat={bruta.chat} | DESCARTE | "
                f"motivo=ORIGEM_JA_PUBLICADA dest={_dv}")
            return
    log_sys.info(
        f"{'✏️' if is_edit else '📩'} @{bruta.chat} | "
        f"id={msg_id} | q={len(g._buf)} w={g._w_ativos}"
    )

    # ── Camada 2: Normalização ────────────────────────────────────
    # Pedido de conversão TRANSITÓRIA desta mensagem (transitorio): a
    # plataforma o preenche lá no fundo da conversão.
    pedido = transitorio.abrir()
    try:
        norm = await normalizar(bruta)
    except Exception as e:
        log_sys.error(f"❌ normalizar: {e}")
        return
    if norm is None:
        log_sys.info(
            f"🧭 TL | id={msg_id} chat={bruta.chat} | DESCARTE | "
            f"motivo=NORMALIZACAO_VAZIA")
        # Nenhum link convertido e a conversão disse que o motivo passa
        # sozinho (atraso do ML): UMA nova passagem pelo ponto de entrada
        # (pipeline.reinjecao). Sem pedido, o descarte é o de sempre.
        if pedido.motivo:
            reinjecao.agendar(bruta.chat, msg_id, pedido.motivo)
        return
    # PARTE dos links não converteu por um motivo que passa sozinho (a
    # lista do ML ainda não abre — Fada 19515, 14/12/2026): a mensagem segue
    # agora com o que converteu e ganha a MESMA nova passagem, que pode
    # trazer o link que faltou e editar o post (o dono: "se tiver lista, eu
    # preciso do link da lista"). Uma por mensagem (pipeline.reinjecao).
    if pedido.motivo:
        reinjecao.agendar(bruta.chat, msg_id, pedido.motivo)

    # ── Camada 3a: Enriquecimento (derivados prontos p/ consumo) ─
    #   Roda em AMBOS os caminhos. A edição usa a porta PURA (derivar),
    #   preservando que o efeito de memória de cupom não ocorre em
    #   edições — a fronteira é a função, não o if.
    # ── Camada 3: Deduplicação + saturação (somente novas) ───────
    # Um só produtor de derivados (P2/P5): derivar() é puro e roda em
    # ambos os caminhos; enriquecer() adiciona o efeito de memória de
    # cupom, exclusivo da publicação nova (P9).
    enr = enriquecer_edicao(norm) if is_edit else enriquecer(norm)

    # ── [Fontes] Cupom sem código só da Fada dos Cupons (regra do dono) ──
    #    Antes da curadoria e da deduplicação: a barrada não toca em estado
    #    nenhum — nem na reserva de reativação. O log sai de lá.
    if not fontes.portao(norm, enr.ofertas, msg_id):
        return

    # ── Curadoria: hardware só com aval (Fada Promoções / Nerd Ofertas) ──
    #    Antes da deduplicação, para a segurada não gastar a reserva de
    #    reativação. Vale também na edição: a de mensagem nunca publicada
    #    vira post novo; a de mensagem publicada que traz produto vigiado
    #    novo fica pendente (o post segue como está). O log sai de lá.
    if not curadoria.portao(norm, enr, is_edit, event.message,
                            getattr(bruta, "texto", "") or "", getattr(event, "via", None)):
        return
    # [Fontes] Fonte SÓ IMAGEM nunca cria nem renasce post: não gasta a
    # reserva de reativação de quem pode (pipeline.fontes).
    if not is_edit and not fontes.so_imagem(norm.chat):
        try:
            if not await deve_enviar_async(enr):
                log_sys.info(
                    f"🧭 TL | id={msg_id} chat={norm.chat} | DESCARTE | "
                    f"motivo=DEDUP")
                return
        except Exception as e:
            log_sys.error(f"❌ deve_enviar: {e}")
            return


    # ── Camada 4: Montagem ────────────────────────────────────────
    try:
        montada = await montar(norm)
    except Exception as e:
        log_sys.error(f"❌ montar: {e}")
        return

    # ── Camada 5: Publicação ──────────────────────────────────────
    await enviar(montada, norm=norm, enr=enr, is_edit=is_edit)

