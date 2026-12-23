"""
Camada 3 — Contrato de saída da normalização: MensagemNormalizada.

Responsabilidade ÚNICA: o formato da mensagem normalizada, isto é, o que as
camadas seguintes (enriquecimento, natureza, score, montagem, deduplicação,
identidade, publicação) podem ler dela. Só dados: sem banco, sem rede, sem
Telegram, sem log, sem nenhum import do projeto.

Quem PRODUZ é pipeline.normalizacao (`normalizar`), o único lugar da
produção que constrói esta classe. A normalização importa e reexporta o
MESMO objeto, então `pipeline.normalizacao.MensagemNormalizada` continua
valendo.

NÃO faz:
  - limpar o texto, resolver e afiliar links, derivar identidade,
    encurtar URLs                              (pipeline.normalizacao)

Origem: seção "CONTRATO DE SAÍDA" de pipeline/normalizacao.py, movida sem
alterar uma linha (tests/test_contrato_normalizada.py guarda o contrato).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Tuple

__all__ = ["MensagemNormalizada"]

# ─────────────────────────────────────────────────────────────────
# CONTRATO DE SAÍDA
# ─────────────────────────────────────────────────────────────────
@dataclass
class MensagemNormalizada:
    msg_id:            int
    chat:              str
    texto_limpo:       str
    mapa:              Dict[str, str]
    preservar:         List[str]
    plat:              str
    sku:               str
    tem_midia:         bool
    media_obj:         object
    # Projeção de ANÁLISE de texto_limpo, sem marcação de
    # apresentação. Os detectores semânticos (natureza, assunto)
    # consomem ESTE campo; a publicação consome texto_limpo.
    # ATENÇÃO: as posições de caractere NÃO são intercambiáveis entre
    # os dois campos — nada deve localizar em um o que achou no outro.
    texto_analise:     str          = "" 
    ids_globais:       List[str]    = field(default_factory=list)
    # Vínculo POR LINK que a plataforma entrega via contrato e que a
    # travessia PRESERVA: (plataforma_do_link, id_produto, tipo_link).
    # ids_globais é projeção de idents — mesma passada de derivação.
    idents: List[Tuple[str, str, str]] = field(default_factory=list)
    # Lista completa de cupons — snapshot derivado UMA vez na normalização
    # (extrair_todos_cupons sobre texto_limpo). Consumida por identidade e
    # score. É o ÚNICO fato de cupom do contrato (Cupom-1).
    cupons:            List[str]    = field(default_factory=list)
    # ── Identidade de campanha derivada — CONTRATO COM A DEDUPLICAÇÃO.
    # Derivados das URLs afiliadas LONGAS, antes do encurtamento.
    # Derivação é responsabilidade EXCLUSIVA da normalização; a
    # deduplicação os consome e não reextrai identidade do mapa.
    chave_campanha:    str          = ""
    chaves_campanha:   List[str]    = field(default_factory=list)
    tem_host_campanha: bool         = False
    tem_sinal_cashback: bool        = False
    # ── Identidades de DESTINO declaradas pelos adaptadores.
    # Canal SEPARADO de chaves_campanha, e a separação é o ponto:
    #   chaves_campanha     = marcador genérico inferido de host+caminho
    #   destinos_declarados = identidade que a plataforma AFIRMA
    # Cada cadeia é OPACA — a normalização transporta e nunca
    # interpreta; a semântica pertence ao adaptador que a emitiu.
    # Lista vazia para toda plataforma que não declara identidade.
    destinos_declarados: List[str]  = field(default_factory=list)
    # Identidade de FALLBACK derivada — chave de URL usada quando o post
    # não tem oferta estruturada. Derivada da URL afiliada LONGA canônica
    # pela normalização; os consumidores apenas a leem, nunca a recalculam.
    ancora_url:        str          = ""
    # [Destino comum] A raiz do domínio, quando é a ÚNICA página que a
    # mensagem exibe (derivar_pagina_raiz). Não é identidade: só o ponto
    # de encontro da ponte, que exige benefício provado igual.
    pagina_raiz:       str          = ""
    # Entidades de código (monospace) capturadas na ingestão — insumo que
    code_entities:     List[str]    = field(default_factory=list)
    # [E4.0] Chave da mídia de ORIGEM, transportada da ingestão sem
    # transformação — mesmo trilho de code_entities. Consumida pela
    # guarda de delta de mídia; "" significa NÃO SEI (legado).
    midia_key:         str          = ""
    # ──────────────────────────────────────────────────────────────
    is_reply:          bool         = False
    reply_to:          int          = 0
    is_override:       bool         = False
    # [Mista] Os itens SEM código de uma mensagem COM código
    # (pipeline.itens_cupom.itens_sem_codigo): (plataforma do link do item,
    # texto do item sem marcação nem URL). Derivados pela normalização —
    # que conhece a plataforma de cada link —, lidos pela identidade, que
    # dá a cada item a âncora que ele teria sozinho. Vazio fora da mista.
    itens_sem_codigo: List[Tuple[str, str]] = field(default_factory=list)
    # [Shopee, 15/12/2026] Link ORIGINAL (a chave do mapa) → o rótulo
    # padrão que a plataforma DECLARA para o link de PRODUTO
    # (rotulo_link_produto). Só link cuja canônica é produto, só de
    # plataforma que declara. Derivado pela normalização — que conhece a
    # plataforma de cada link —, aplicado pela montagem. Vazio = nada muda.
    rotulos_link_produto: Dict[str, str] = field(default_factory=dict)
    # [Caso 47696, 23/12/2026] Quantos links a converter ficaram SEM
    # conversão nesta passagem (o "1/2" do log da normalização: 2 − 1).
    # Derivado pela normalização, lido pela publicação: a identidade que
    # sobrou de uma conversão incompleta não prova o que a mensagem é.
    # 0 = conversão completa (o de sempre).
    links_sem_conversao: int = 0
