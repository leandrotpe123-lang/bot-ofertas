"""
Canal de cupons — a NATUREZA do post (onde ele vive) e a configuração do canal.

[Canais, 15/12/2026] Cada post vive num canal só, pela natureza do que
EXIBE (pipeline.canais; decisão do dono: "no meu canal de promoção só vai
passar produto"): a LINHA DA FADA DOS CUPONS no canal de cupons, o resto no
principal. Este módulo é a AUTORIDADE dessa classificação (`_eh_do_canal`,
`canal_da_natureza`) e liga o canal de cupons (CANAL_CUPONS) no boot.

[Limpeza, 16/12/2026] Saiu o espelho — a cópia do post de cupom no canal de
cupons, o modo anterior (CANAIS_SEPARADOS=0) e a manutenção das cópias dos
posts de antes da separação (edição, exclusão espelhada, resposta e as
intenções de exclusão), por decisão do dono. A volta ao modo anterior é
reverter esse PR.

A LINHA DA FADA (`_eh_do_canal`): cupom com ou sem código, campanha da loja
(PSP e página de evento da Amazon, página /m/ da Shopee), lista, cashback e
texto de anúncio. Produto não entra (nem produto com cupom), e o que a Fada
não solta também não: live, vitrine/busca, site fora de loja (pedidos do
dono, 29 e 30/11/2026).

LIGADO por CANAL_CUPONS (ex.: FullPromotionCupons, @FullPromotionCupons
ou -100…). Ausente/vazia (ou igual ao canal principal): DESLIGADO — todo
post vive no principal.
"""
from __future__ import annotations

import os
from urllib.parse import parse_qs, urlparse

from config import GRUPO_DESTINO
from pipeline import canais, familia
from pipeline.resolucao_identidade import eh_identidade_cupom

__all__ = ["canal_configurado", "iniciar", "canal", "canal_da_natureza",
           "da_linha_de_cupons"]

_VARIAVEL = "CANAL_CUPONS"

_canal = None             # canal de cupons (str/int), ou None: desligado


def canal_configurado():
    """Canal de cupons configurado (username sem @ ou id numérico), ou
    None quando desligado."""
    bruto = (os.environ.get(_VARIAVEL) or "").strip()
    if not bruto:
        return None
    if bruto.lstrip("-").isdigit():
        return int(bruto)
    return bruto.lstrip("@") or None


def canal():
    """O canal de cupons em uso (como em CANAL_CUPONS), ou None quando
    desligado."""
    return _canal


def iniciar() -> None:
    """Liga se CANAL_CUPONS estiver configurada (e não for o próprio canal
    principal — o post da linha da Fada viveria no principal de qualquer
    jeito). Não cria task nem chama o Telegram."""
    global _canal
    canal = canal_configurado()
    if canal is not None and str(canal).lower() == str(GRUPO_DESTINO).lstrip("@").lower():
        canal = None
    _canal = canal
    canais.ligar(canal)                      # onde vive o post da linha da Fada


# ── O que vai ao canal de cupons: a LINHA DA FADA DOS CUPONS ─────────
# O dono (29–30/11/2026): o canal de cupons segue a Fada dos Cupons — "se a
# Fada não solta, não é legal pra grupo de cupom". Medido nela (500 posts
# de 16 a 30/11; 266 mensagens processadas de 23 a 30/11): cupom 243,
# Shopee /m/ 6, PSP 5, Amazon /blackfriday 2, cashback 2, lista ML 1,
# texto 1, produto 6 — e live ZERO.
#
# Listas FECHADAS, conferidas pelo teste contra o núcleo (espécie ou fato
# novo não entra calado):
#   · espécies de âncora (resolucao_identidade): cupom com código (`cup`) e
#     sem código (`cupb`), destino/lista (`dest`), campanha (`camp`),
#     cashback (`cash`, também `<plat>|cash` sem percentual), `url`, `txt`;
#   · fatos que o post EXIBE sem serem âncora (familia): a página do cupom
#     sem código (`link`) e o código escrito sem crase (`cupt`) — descrevem
#     o texto, não decidem nada aqui;
#   · `url` só quando é CAMPANHA DA LOJA (`_url_do_canal`).
# A composição de CUPOM vai como sempre (eh_identidade_cupom, intocada — o
# cupom da live vai: a live é só o container dele); além dela, vai a
# composição sem produto cujas âncoras são TODAS da linha — qualquer outra
# deixa o post só no principal (na dúvida, não publica).
_ESPECIES_DO_CANAL = frozenset({"cup", "cupb", "dest", "camp", "cash", "url", "txt"})
_FATOS_EXIBIDOS = frozenset({"link", "cupt"})

# `url` de campanha da loja — o que a Fada solta:
#   Amazon: /promotion/psp/<id> (PSP) e página de EVENTO — um nome só no
#     caminho e nenhum filtro (/blackfriday, /primeday). Vitrine e busca
#     (/b?node=, /s?i=), produto (/dp) e o resto ficam fora;
#   Shopee: shopee.com.br/m/<campanha>. Live (live.shopee.com.br) fica fora
#     — real, 25–27/11: "R$ 298" e "R$ 1407" eram PRODUTO na live (Fumotom
#     52622, Promotom 115973), com só o link da live; e "Live de Ofertas"
#     (Promotom 115427) a Fada nunca solta;
#   o resto (Mercado Livre /sec/, site fora de loja, outro domínio): fora.
_AMAZON = frozenset({"amazon.com.br", "www.amazon.com.br"})
_SHOPEE = frozenset({"shopee.com.br", "www.shopee.com.br"})
_AMAZON_NAVEGACAO = frozenset({"b", "s", "dp", "gp", "hz", "ap", "stores", "exec"})
_PARAMETROS_NEUTROS = frozenset({"tag", "ref", "ref_", "linkcode", "linkid", "camp",
                                 "creative", "ascsubtag", "smid", "language"})


def _url_do_canal(url: str) -> bool:
    """A URL (canônica, já afiliada) é campanha da loja na linha da Fada?"""
    try:
        p = urlparse(url)
        host = (p.hostname or "").lower()
        partes = [s for s in p.path.split("/") if s]
        if host in _AMAZON:
            if len(partes) >= 3 and partes[0] == "promotion" and partes[1] == "psp":
                return True
            filtros = {k.lower() for k in parse_qs(p.query, keep_blank_values=True)
                       if k.lower() not in _PARAMETROS_NEUTROS
                       and not k.lower().startswith("utm_")}
            return (len(partes) == 1 and partes[0].lower() not in _AMAZON_NAVEGACAO
                    and not filtros)
        if host in _SHOPEE:
            return len(partes) >= 2 and partes[0] == "m"
        return False
    except Exception:                                  # noqa: BLE001
        return False


def _segmento(chave: str):
    """A espécie da chave: `<plat>|<espécie>|<valor>`, ou `<plat>|<espécie>`
    quando a espécie é do núcleo (o cashback sem percentual)."""
    partes = (chave or "").split("|", 2)
    if len(partes) == 3 and partes[2]:
        return partes[1]
    if len(partes) == 2 and partes[1] in _ESPECIES_DO_CANAL:
        return partes[1]
    return None


def _da_linha(chave: str) -> bool:
    segmento = _segmento(chave)
    if segmento == "url":
        return _url_do_canal(chave.split("|", 2)[2])
    return segmento in _ESPECIES_DO_CANAL


def _eh_do_canal(chaves) -> bool:
    """Estas chaves exibidas são de um post do canal de cupons?"""
    chaves = list(chaves or ())
    if eh_identidade_cupom(chaves):
        return True                       # composição de cupom: o de sempre
    ancoras = [k for k in chaves if _segmento(k) not in _FATOS_EXIBIDOS]
    # CONTAINER (a live — familia.eh_chave_container, pelos hosts que as
    # plataformas declaram) é onde se resgata o que o post oferece: junto
    # de outra âncora, não decide (Fada 19000: cashback "resgate na live").
    # SOZINHO, o post É a live — anúncio, ou produto que só tem o link dela
    # (Promotom 115973, "R$ 1407") —: fora.
    proprias = [k for k in ancoras if not familia.eh_chave_container(k)]
    # Produto (`<plat>|<id>`) não tem espécie: nunca está na linha e deixa o
    # post fora, sozinho ou junto de campanha. Sem âncora (só fato): fora.
    return bool(proprias) and all(_da_linha(k) for k in proprias)


def da_linha_de_cupons(chaves) -> bool:
    """[Caso 47696] As chaves EXIBIDAS são de um post da linha de cupons
    (cupom, campanha, página de cupons) — a mesma classificação do canal,
    valendo com ou sem o canal de cupons ligado. Só leitura."""
    return _eh_do_canal(chaves)


# ── [Canais] Onde o post vive ──────────────────────────────────────
def canal_da_natureza(chaves) -> str:
    """Em qual canal vive o post que EXIBE estas âncoras: o de cupons para a
    linha da Fada (com o canal ligado), o principal para o resto — produto,
    produto com cupom, live, vitrine. A mesma classificação de sempre."""
    if canais.separados() and _eh_do_canal(chaves):
        return canais.CUPONS
    return canais.PRINCIPAL
