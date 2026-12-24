"""
Camada 3 — Normalização / Identidade semântica.

Responsabilidade ÚNICA: derivar os FATOS SEMÂNTICOS da oferta —
produto, campanha e sinal de cashback — a partir das URLs afiliadas
LONGAS e da linha-título do texto limpo.

FRONTEIRA: lê texto para EXTRAIR SINAL, nunca para TRANSFORMAR texto.
Toda transformação de forma é exclusiva de pipeline.normalizacao_texto.

NÃO resolve, NÃO afilia, NÃO encurta, NÃO faz rede, NÃO toca cache
nem banco. Não conhece pipeline.normalizacao nem normalizacao_links.

Extraído de pipeline.normalizacao sem qualquer alteração de
comportamento.
"""
from __future__ import annotations

import re
from typing import Dict, List, NamedTuple, Optional, Tuple

from plataformas import registry
from plataformas.contrato import AUSENTE, TipoLink
from urllib.parse import urlparse
from utils.urls import _cache_key, _netloc, host_canonico_campanha, chaves_canonicas_campanha

__all__ = [
    "IdentidadeProduto",
    "IdentidadeCampanha",
    "derivar_produto",
    "remover_cupons_da_entidade",
    "derivar_campanha",
    "derivar_ancora_url",
    "eh_pagina_generica",
    "ancora_da_conversao",
]

# ─────────────────────────────────────────────────────────────────
# DERIVAÇÃO DE IDENTIDADE
#
# INVARIANTE FORMAL DO PIPELINE:
#   A derivação de identidade opera EXCLUSIVAMENTE sobre a URL
#   afiliada LONGA (conv), nunca sobre a URL original do texto
#   (orig) nem sobre URL encurtada. A URL afiliada longa é a única
#   fonte canônica de identidade.
# ─────────────────────────────────────────────────────────────────
def _identidade_de(url: str) -> Optional[Tuple[str, str, str]]:
    """
    Devolve (plataforma, id_produto, tipo_link) de uma URL afiliada
    longa — a estrutura que a plataforma entrega via contrato — ou
    None quando a URL não pertence a uma plataforma ou não
    corresponde a um produto individual.
    """
    plataforma = registry.resolver(url)
    if plataforma is None:
        return None
    ident = plataforma.extrai_identidade(url)
    if ident.id_produto is AUSENTE:
        return None
    return (plataforma.identificador, str(ident.id_produto),
            ident.tipo_link.value)


def derivar_rotulos_link_produto(canonicas: Dict[str, str]) -> Dict[str, str]:
    """
    {link original: rótulo} para cada link cuja canônica é um PRODUTO
    individual (_identidade_de) de uma plataforma que declara
    `rotulo_link_produto`. A apresentação é da plataforma; a normalização
    só diz, por link, o que ela declarou.
    """
    rotulos: Dict[str, str] = {}
    for original, canonica in (canonicas or {}).items():
        trio = _identidade_de(canonica)
        if not trio or trio[2] != TipoLink.PRODUTO.value:
            continue
        plataforma = registry.resolver(canonica)
        rotulo = getattr(plataforma, "rotulo_link_produto", None)
        if rotulo:
            rotulos[original] = rotulo
    return rotulos


def _eh_host_de_campanha(url: str) -> bool:
    """
    Verdadeiro se o host de uma única URL pertence à união de hosts
    de campanha composta a partir das plataformas registradas.
    Predicado unitário, sobre a URL afiliada LONGA, usando _netloc.
    A semântica de casamento (igualdade ou sufixo) é idêntica à do
    conjunto hardcoded anterior, preservando o comportamento.
    """
    host = _netloc(url)
    hosts = registry.compor_capacidade("hosts_campanha").keys()
    for h in hosts:
        if host == h or host.endswith("." + h):
            return True
    return False

def _tem_sinal_cashback(texto: str) -> bool:
    """
    Verdadeiro se a PRIMEIRA linha não-vazia do texto casa algum
    padrão de cashback composto a partir das plataformas registradas
    (união de sinais_cashback). Opera sobre a MESMA linha-título que a
    deduplicação usa em _eh_post_cashback, preservando o escopo e,
    portanto, o comportamento. Cada padrão é regex, casado com
    re.IGNORECASE (equivalente ao re.I do regex anterior).
    """
    linhas = [l for l in texto.strip().split("\n") if l.strip()]
    if not linhas:
        return False
    titulo = linhas[0]
    for padrao in registry.compor_capacidade("sinais_cashback").keys():
        if re.search(padrao, titulo, re.IGNORECASE):
            return True
    return False


# ─────────────────────────────────────────────────────────────────
# CONTRATOS DE SAÍDA DESTE MÓDULO
#
# NamedTuple e não dataclass: contrato tipado explícito que também é
# desempacotável, para que o orquestrador continue usando os mesmos
# nomes locais de hoje e a montagem de MensagemNormalizada permaneça
# intocada.
# ─────────────────────────────────────────────────────────────────
class IdentidadeProduto(NamedTuple):
    ids_globais: List[str]
    idents: List[Tuple[str, str, str]]
    sku: str


class IdentidadeCampanha(NamedTuple):
    tem_host_campanha: bool
    chave_campanha: str
    chaves_campanha: List[str]
    tem_sinal_cashback: bool
    # Identidades de DESTINO declaradas pelos adaptadores. Canal
    # SEPARADO de chaves_campanha por construção — ver derivar_campanha.
    destinos_declarados: List[str] = []


def derivar_produto(urls_longas: List[str]) -> IdentidadeProduto:
    """
    Identidade de PRODUTO a partir das URLs afiliadas LONGAS.
    Preserva a ordem de aparição e a deduplicação por id_produto.
    """
    ids_globais: List[str] = []
    idents: List[Tuple[str, str, str]] = []
    for conv in urls_longas:
        trio = _identidade_de(conv)
        if trio and trio[1] not in ids_globais:
            ids_globais.append(trio[1])
            idents.append(trio)

    sku = ids_globais[0] if ids_globais else ""

    return IdentidadeProduto(ids_globais, idents, sku)


def remover_cupons_da_entidade(
    cupons: List[str], ids_globais: List[str]
) -> List[str]:
    """
    [F-C2 / R3-adendo] CONSOLIDAÇÃO: um identificador da própria
    entidade observada nunca é outra entidade. Código que coincide
    com um id de produto derivado DESTE post é o mesmo produto visto
    por outro ângulo — não entra na identidade nem na memória de
    cupons. Comparação genérica contra ids_globais: esta é a única
    camada onde os dois fatos coexistem, e nenhuma plataforma,
    prefixo ou formato é assumido.

    Sem ids_globais, devolve a MESMA lista recebida (sem cópia),
    idêntico ao comportamento anterior.
    """
    if ids_globais:
        _ids_da_entidade = {i.upper() for i in ids_globais}
        cupons = [c for c in cupons if c.upper() not in _ids_da_entidade]
    return cupons


def derivar_campanha(
    urls_longas: List[str], texto_limpo: str
) -> IdentidadeCampanha:
    """
    Identidade de CAMPANHA. chave_campanha e tem_host_campanha
    DEVEM derivar da mesma população de URLs — as URLs de campanha
    — para que sejam coerentes entre si. A chave_campanha jamais
    pode ser derivada de uma URL de produto ou de landing.

    tem_sinal_cashback deriva da linha-título do texto limpo, não de
    URL: é sinal semântico, e por isso mora aqui e não em
    normalizacao_texto.

    ─────────────────────────────────────────────────────────────
    DOIS SINAIS, NUNCA MISTURADOS

      chaves_campanha      marcador GENÉRICO, inferido de host+caminho
                           pelo mecanismo pré-existente. Amplo: dispara
                           até em URL de PRODUTO de host de campanha.
                           Semântica INTOCADA por esta função.

      destinos_declarados  identidade EXPLÍCITA que o adaptador afirma
                           para aquela URL. Cadeia opaca. Só existe
                           quando a plataforma sabe QUAL destino é.

    Misturar os dois foi medido e reprovado: promoveria o marcador
    fraco a identidade de destino e alteraria Amazon, Shopee e Magalu.
    As duas listas viajam separadas daqui até o resolvedor.
    """
    urls_campanha     = [u for u in urls_longas if _eh_host_de_campanha(u)]

    # ── Identidade DECLARADA (canal novo) ─────────────────────────
    # Pergunta-se à plataforma; não se infere. Plataforma que não
    # declara devolve None e nada entra — é o que mantém Amazon,
    # Shopee, Magalu e Netshoes literalmente inalteradas.
    declarados: List[str] = []
    urls_declarantes: set = set()
    for u in urls_longas:
        plataforma = registry.resolver(u)
        if plataforma is None:
            continue
        try:
            chave = getattr(plataforma.extrai_identidade(u), "id_campanha", None)
        except Exception:
            continue
        if not chave:
            continue
        urls_declarantes.add(u)
        if chave not in declarados:
            declarados.append(chave)

    # ── C.1 — a chave declarada SUBSTITUI a inferida da MESMA URL ──
    # Sem isto, uma URL que declarasse identidade e cujo host também
    # fosse host de campanha emitiria DUAS âncoras: a forte (distinta
    # por campanha) e a fraca (host+caminho, que descarta a query e é
    # IGUAL para campanhas diferentes). A fraca recolaria o que a
    # forte acabou de separar — colapso silencioso.
    #
    # Atua SOMENTE sobre a URL que declarou. Não altera
    # `chaves_canonicas_campanha`, não altera `hosts_campanha`, não
    # remove chave de URL que não declarou nada. Para qualquer
    # plataforma que não declare identidade, `urls_declarantes` é
    # vazio e esta linha é a identidade.
    urls_inferiveis   = [u for u in urls_campanha if u not in urls_declarantes]

    tem_host_campanha = bool(urls_campanha)
    chave_campanha    = host_canonico_campanha(urls_inferiveis)
    chaves_campanha   = chaves_canonicas_campanha(urls_inferiveis)
    tem_sinal_cashback = _tem_sinal_cashback(texto_limpo)

    return IdentidadeCampanha(
        tem_host_campanha, chave_campanha, chaves_campanha,
        tem_sinal_cashback, declarados,
    )

def derivar_itens_sem_codigo(texto_limpo: str, cupons, plat: str) -> List[tuple]:
    """[Mista] (plataforma, texto) de cada item SEM código de uma mensagem
    COM código — os itens que a fazem mista (pipeline.itens_cupom, a mesma
    análise do portão de fontes). Item cujo link não é de plataforma
    conhecida não entra: a plataforma errada daria a chave de OUTRA
    oferta. Vazio sem código ou fora da mista."""
    if not cupons:
        return []
    from pipeline.itens_cupom import itens_sem_codigo
    from pipeline.normalizacao_texto import sem_marcacao
    def plataforma_de(url: str):
        p = registry.resolver(url)
        return p.identificador if p is not None else None

    out = []
    for texto_item, url in itens_sem_codigo(texto_limpo, cupons, {plat},
                                            sem_marcacao, plataforma_de):
        p = plataforma_de(url)
        if p is not None:
            out.append((p, texto_item))
    return out


def derivar_ancora_url(urls_longas: List[str]) -> str:
    """
    Identidade de FALLBACK: a chave de URL que ancora o post quando
    nenhuma oferta estruturada (produto, campanha, cupom, cashback)
    foi reconhecida.

    Deriva da PRIMEIRA URL afiliada LONGA — a mesma população que
    alimenta produto e campanha, e a única que carrega a rota
    semântica. A URL de publicação (possivelmente encurtada) JAMAIS
    participa: era o que fazia dois posts da mesma página nascerem
    com identidades distintas.

    Preserva a seleção posicional histórica (o primeiro link
    convertido) e o formato de chave (_cache_key).

    Cadeia vazia quando não há URL: o consumidor cai no terminal de
    texto, exatamente como antes.
    """
    # [Destino comum] A RAIZ de um domínio (a página inicial) nunca é a
    # página de uma campanha: ela serve todas — é VITRINE. Caso real
    # (13/11): Fada 18591 "Caça ao Tesouro Prime" e Samuel 127770 "Nova
    # Roleta Amazon (procure o banner na página inicial)" — campanhas
    # diferentes — tinham a MESMA âncora `amazon|url|https://www.amazon.com.br?tag=…`
    # e a Roleta sumiu dentro do post da Caça ao Tesouro.
    # A seleção continua POSICIONAL: o primeiro link é o destino da
    # mensagem. Primeiro link na raiz → sem âncora (derivar_pagina_raiz a
    # expõe só como ponto de encontro). Nunca se pula para o link seguinte:
    # em "COMEÇOU! Black Friday Amazon ⏎ <home> ⏎ Ganhe 30 dias de Prime:
    # <prime>" (Fada 18712, 19/11) o segundo link é anúncio, outra vitrine.
    primeira = next(iter(urls_longas), "")
    if not primeira or eh_pagina_raiz(primeira):
        return ""
    return _cache_key(primeira)


def _pagina(url: str) -> str:
    """`host/caminho` de uma URL, sem esquema, "www.", porta, parâmetros
    nem barra final — a forma em que a plataforma declara a página."""
    try:
        p = urlparse(url if "://" in url else f"https://{url}")
        host = (p.hostname or "").lower()
    except ValueError:
        return ""
    if host.startswith("www."):
        host = host[4:]
    return f"{host}{p.path.rstrip('/')}" if host else ""


def eh_pagina_generica(url: str) -> bool:
    """[Caso 47696] A URL é PÁGINA GENÉRICA da loja — a que reúne ofertas
    da loja inteira, declarada pela plataforma em `paginas_genericas`
    (ex.: a página geral de cupons da Shopee)? Decisão única: a
    normalização (âncora) e a família (encontro) consultam esta função."""
    pagina = _pagina(url or "")
    return bool(pagina) and pagina in {
        _pagina(p) for p in registry.compor_capacidade("paginas_genericas")}


def ancora_da_conversao(ancora_url: str, links_sem_conversao: int) -> str:
    """[Caso 47696] A âncora de URL desta passagem, dado quantos links
    ficaram SEM conversão. A página genérica que SOBROU de uma conversão
    incompleta não é âncora: ela vai no texto de quase todo produto, ao
    lado do link dele ("Resgate todos os cupons desta página"), e o que
    sobrou dela não diz o que a mensagem é — a Cadeira Syberflex e a TV LG
    (16104/16105, 23/12/2026) viraram `…/m/cupom-de-desconto` e se juntaram
    ao post de cupom -2189. Sem âncora, a identidade cai no terminal de
    texto (a mensagem é o texto dela), e nenhum post nascido dela guarda a
    página: só a mensagem de conversão COMPLETA que é a página põe a página
    num post. Conversão completa, ou outra página: a âncora de sempre."""
    if links_sem_conversao > 0 and eh_pagina_generica(ancora_url):
        return ""
    return ancora_url


def derivar_pagina_raiz(urls_longas: List[str]) -> str:
    """[Destino comum] A página INICIAL (vitrine) que a mensagem exibe,
    quando o PRIMEIRO link — o destino dela — leva à raiz do domínio
    ("procure o banner na página inicial"). NÃO é identidade
    (derivar_ancora_url a exclui): a raiz serve todas as campanhas. É só
    o ponto de encontro de familia.encontro_por_destino, que exige prova
    além dela: benefício PROVADO igual (cupom × evento) ou o mesmo título
    (evento × evento, a régua do container da live), outra fonte e um
    único candidato. Cadeia vazia quando o destino não é a raiz."""
    primeira = next(iter(urls_longas or ()), "")
    if not primeira or not eh_pagina_raiz(primeira):
        return ""
    return _cache_key(primeira)


def eh_pagina_raiz(url: str) -> bool:
    """A URL é a página inicial do domínio (caminho vazio ou "/") — a
    VITRINE, que serve todas as campanhas? Decisão única: a normalização
    (âncora e página raiz) e a ponte (familia.encontro_por_destino)
    consultam esta função."""
    try:
        return urlparse(url).path in ("", "/")
    except Exception:
        return False


