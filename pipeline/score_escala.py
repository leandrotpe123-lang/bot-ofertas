"""
Camada — Escala do score e mídia por grupo de origem.

Responsabilidade ÚNICA: dizer em que ESCALA dois scores se comparam e
quanto a mídia de um grupo de origem pesava na escala antiga (v1). Não
calcula o score de conteúdo (pipeline.score), não decide a imagem
(pipeline.midia_politica) nem a evolução (pipeline.decisao).

Superfície pública (estável):
  - midia_ruim(chat) -> bool
  - V_LEGADO, V_CONTEUDO
  - score_na_escala(score_conteudo, chat, tem_midia, versao) -> int

QUEM CONSOME:
  - pipeline.decisao: projeta o score do candidato na escala do post;
  - pipeline.midia_politica: qualidade da mídia por grupo de origem;
  - pipeline.publicacao_aplicadores: grava V_CONTEUDO em post_estado.
  pipeline.score reexporta os quatro nomes (contrato anterior).

O QUE CONSOME:
  config (_GRUPOS_IMG_RUIM, _SCORE_MIDIA_RUIM, _SCORE_MIDIA_NORMAL) e o
  cache id->@username de pipeline.identidade. Nada do cálculo de conteúdo.

NOTAS (histórico de extração):
  Saiu de pipeline/score.py (S3) com o código idêntico; só a docstring de
  midia_ruim corrige a lista de consumidores. O peso de mídia deixou o
  score de conteúdo na FASE 4; o que restou dele — o predicado de mídia
  por origem e a projeção da escala v1 — não compartilha nenhum nome com
  o cálculo de conteúdo.
"""
from __future__ import annotations

import config
from pipeline.identidade import username_de


def midia_ruim(chat: str) -> bool:
    """True se o grupo de origem tem mídia de baixa qualidade
    (config._GRUPOS_IMG_RUIM). Ponto único da regra — consumido por
    midia_politica (troca de imagem) e por _peso_midia (escala v1)."""
    return username_de(chat) in config._GRUPOS_IMG_RUIM


# ── Escala de score — transicao v1 → v2 ───────────────────────────
# v1 (legado): score = conteudo + peso de midia (comportamento antigo)
# v2 (atual):  score = conteudo puro
#
# Posts anteriores ao deploy tem score na escala v1 e NAO sao
# decomponiveis: post_estado nao registra se o post tem midia, e `lider`
# diverge do dono da imagem no caminho "evolucao textual sem imagem".
# Por isso NAO reconstruimos o legado — projetamos o CANDIDATO na escala
# do post. O candidato e o unico lado de que sabemos tudo (chat,
# tem_midia), entao a projecao e exata, sem inferencia.
V_LEGADO = 1
V_CONTEUDO = 2


def _peso_midia(chat: str, tem_midia: bool) -> int:
    """Peso que a escala v1 dava a midia. Codigo de TRANSICAO: some
    quando nao houver mais post v1 vivo (<=_VIDA_OFERTA_S apos o deploy)."""
    if not tem_midia:
        return 0
    return (config._SCORE_MIDIA_RUIM if midia_ruim(chat)
            else config._SCORE_MIDIA_NORMAL)


def score_na_escala(score_conteudo: int, chat: str, tem_midia: bool,
                    versao: int) -> int:
    """Projeta o score do CANDIDATO na escala do POST comparado.

    Nunca decompoe o score do post. Garante que toda comparacao
    acontece dentro de uma unica escala."""
    if versao == V_LEGADO:
        return score_conteudo + _peso_midia(chat, tem_midia)
    return score_conteudo
      
