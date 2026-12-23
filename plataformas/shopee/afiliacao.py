"""
Plataforma Shopee — afiliação.

Domínio único: a integração com o serviço externo de afiliados da
Shopee — chamada GraphQL autenticada por assinatura criptográfica,
política de novas tentativas, expansão de encurtador, cache de links
mediado e repasse direto. É a capacidade de efeito colateral
controlado do contrato (acessa rede).

Fluxo de dependência: depende de `links` (reconhecimento de
encurtador, canonização e identidade da plataforma) e dos recursos
externos do core (cache, resolver, config). Não é importado por
`links` — a direção é única.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import time
from typing import Optional, Tuple
from collections import OrderedDict
from urllib.parse import urljoin, urlsplit

import aiohttp

import config
import medicao_desempenho
import transitorio
from logger import log_nrm
from plataformas.contrato import AUSENTE, Afiliacao
from utils.cache_links import consultar_link, descartar_link, registrar_link
from utils.url_resolver import desencurtar
from utils.urls import _cache_key, _netloc, _sanitizar_url

from .links import (
    _DOMINIOS,
    _ENCURTADORES,
    _IDENTIFICADOR,
    PAGINA_CARRINHO,
    PAGINA_CARTEIRA,
    _bate_dominio,
    _canonica_live,
    _url_produto_canonica,
    limpa_url,
    pagina_da_conta,
)


_SHP_APP_ID = os.environ.get("SHOPEE_APP_ID", "")
_SHP_SECRET = os.environ.get("SHOPEE_SECRET", "")


# ── Endpoint do serviço de afiliados ──────────────────────────────
_ENDPOINT_AFILIADOS = "https://open-api.affiliate.shopee.com.br/graphql"
# TETO de tempo. A API responde em ~0,2 s (média medida em produção,
# 83 chamadas, 0 falha). Antes: 3 tentativas de 12 s + esperas de 1,5 e
# 3 s — uma conexão travada prendia o post por até 40 s, e a tentativa
# seguinte (que costuma responder na hora) só vinha depois de 12 s.
# Agora o prazo CRESCE por tentativa: a travada é abandonada em 3 s e
# refeita numa conexão nova; uma API lenta, mas viva, ainda tem 5 e
# 8 s. Pior caso 3+0,5+5+1+8 = 17,5 s. O prazo vale só para a
# requisição — a espera na fila do semáforo HTTP não conta.
_TIMEOUTS_AFILIACAO = (3, 5, 8)
_TENTATIVAS_AFILIACAO = len(_TIMEOUTS_AFILIACAO)
_ESPERA_ENTRE_TENTATIVAS = 0.5      # 0,5 s, depois 1 s
# ── Instrumentação TEMPORÁRIA de desempenho ───────────────────────
# Ligada só com SHP_PERF=1; desligada, cada gancho é um `if` sobre
# uma constante de módulo — custo nulo. Não grava em disco, não faz
# I/O e não altera nenhum retorno. Remover quando a medição terminar.
#
# Acumula em memória e emite um resumo em DEBUG a cada _PERF_RESUMO
# afiliações, para não inflar o volume de log já existente.
_PERF = os.environ.get("SHP_PERF", "") == "1"
_PERF_RESUMO = 25
_PERF_VISTAS_MAX = 2000
_perf_c: dict = {}
_perf_t: dict = {}
_perf_vistas: OrderedDict = OrderedDict()


def _perf_agora() -> float:
    return time.monotonic() if _PERF else 0.0


def _perf_entrada(url: str) -> None:
    """Conta a chamada e detecta reprocessamento da MESMA URL."""
    if not _PERF:
        return
    _perf_c["n"] = _perf_c.get("n", 0) + 1
    if url in _perf_vistas:
        _perf_c["repetida"] = _perf_c.get("repetida", 0) + 1
    _perf_vistas[url] = 1
    _perf_vistas.move_to_end(url)
    if len(_perf_vistas) > _PERF_VISTAS_MAX:
        _perf_vistas.popitem(last=False)


def _perf_marca(via: str, t0: float = 0.0) -> None:
    """Registra o caminho tomado e, quando t0 vem, o tempo gasto."""
    if not _PERF:
        return
    _perf_c[via] = _perf_c.get(via, 0) + 1
    if t0:
        _perf_t[via] = _perf_t.get(via, 0.0) + (time.monotonic() - t0)
    n = _perf_c.get("n", 0)
    if n and n % _PERF_RESUMO == 0 and n != _perf_c.get("_ult"):
        _perf_c["_ult"] = n
        medias = " ".join(
            f"{k}={_perf_t[k] / max(_perf_c.get(k, 1), 1) * 1000:.0f}ms"
            for k in sorted(_perf_t)
        )
        contas = " ".join(
            f"{k}={v}" for k, v in sorted(_perf_c.items())
            if not k.startswith("_")
        )
        log_nrm.debug(f"📊 SHP perf | {contas} | media {medias}")

# ── Política de repasse direto (sem afiliação) ────────────────────
# Domínio cujas URLs são publicadas como recebidas, sem passar pelo
# serviço de afiliados. É política de afiliação, não classificação.
_REPASSE_DIRETO = frozenset({"flapremios.com.br"})

# ── LINKS FIXOS do operador: carteira de cupons e carrinho ────────
# Mesmo princípio do `/sec/` próprio do Mercado Livre: a página é a
# mesma para todo mundo, então sai sempre o NOSSO link — os que o
# canal publica há semanas (a API devolve exatamente estes para as
# duas páginas; conferido no histórico do canal desde 24/09).
_LINK_FIXO = {
    PAGINA_CARTEIRA: "https://s.shopee.com.br/8pkZllbmly",
    PAGINA_CARRINHO: "https://s.shopee.com.br/1qapQu2VFM",
}

# Encurtadores CONHECIDOS que levam a essas páginas — trocados NA HORA,
# sem expandir e sem chamar a API: o código curto da Shopee é fixo
# (sempre o mesmo destino). Valor = a canônica que a expansão daria (a
# página limpa), usada só quando o cache não tem a gravada — a
# identidade do post fica a mesma. Fonte: URLs expandidas enviadas
# pelo operador em 02/10 e o corpus dos canais (Fada 1qU7Zs67MB e
# 7plKiu5H62; Promotom/fumotom 70GSVaUJxC e 7fW9IpEnZG; os nossos).
# Código fora daqui que leve a essas páginas também sai com o link
# fixo, mas só depois de expandido (regra de destino em `afilia`):
# adivinhar pelo rótulo "Resgate aqui" levaria cupom de página
# própria para a carteira.
_CURTOS_CONHECIDOS = {
    "1qU7Zs67MB": "https://shopee.com.br/user/voucher-wallet",   # Fada · Resgate aqui
    "7plKiu5H62": "https://shopee.com.br/cart/",                 # Fada · Carrinho
    "70GSVaUJxC": "https://shopee.com.br/user/voucher-wallet",   # Promotom · Resgate aqui
    "7fW9IpEnZG": "https://shopee.com.br/cart",                  # Promotom · Carrinho
    "8pkZllbmly": "https://shopee.com.br/user/voucher-wallet",   # nosso · carteira
    "1qapQu2VFM": "https://shopee.com.br/cart",                  # nosso · carrinho
}


def _curto_conhecido(url: str) -> Optional[str]:
    """A canônica de um encurtador conhecido de carteira/carrinho, ou
    None. Compara o código exato (a Shopee diferencia maiúsculas) e só
    em `s.shopee.com.br` — cada encurtador tem os próprios códigos;
    query e fragmento não mudam o destino de um código curto."""
    from urllib.parse import urlparse
    try:
        parsed = urlparse(url)
    except Exception:
        return None
    if (parsed.netloc or "").lower() != "s.shopee.com.br":
        return None
    return _CURTOS_CONHECIDOS.get((parsed.path or "").strip("/"))


def _fixo(canonica: str) -> Optional[Afiliacao]:
    """O nosso link fixo para a página da conta, com a canônica
    recebida (a identidade não muda); None para qualquer outra página."""
    pagina = pagina_da_conta(canonica)
    if pagina is None:
        return None
    return Afiliacao(publicada=_LINK_FIXO[pagina], canonica=canonica)


# ── PRIMEIRO SALTO do encurtador ──────────────────────────────────
# O resolvedor genérico (utils.url_resolver.desencurtar) faz HEAD com
# allow_redirects=True: a biblioteca segue o redirecionamento e requisita
# também a PÁGINA FINAL do produto. Medido no worker (fluxo de rede da
# Railway, 09/11 03:22–03:49, 50 links): cada link abria 1 conexão nova ao
# encurtador (~150 ms) e 1 à página do produto, com UM pedido por host —
# o primeiro Location JÁ É a URL que vira canônica. A página respondia em
# ~158 ms ou ~1 s (o bloco lento de 1,0–1,25 s mora inteiro nela). A
# expansão era 94% do tempo da conversão Shopee.
#
# Caminho rápido: UM HEAD sem seguir, prazo _PRAZO_PRIMEIRO_SALTO; o
# Location vira o destino quando é página final da Shopee (_destino_do_
# salto). A limpeza, a canônica, a identidade, o cache e a API seguem
# exatamente o fluxo de sempre — só a requisição à página some.
#
#   destino      → usa o Location (1 requisição em vez de 2);
#   fallback     → houve RESPOSTA, mas sem destino aproveitável (405, 200,
#                  sem Location, outro encurtador, universal-link, host que
#                  não é página final da Shopee): o resolvedor genérico,
#                  como antes;
#   sem_resposta → timeout ou falha de conexão: AUSENTE, sem repetir a
#                  tentativa pelo resolvedor (que gastaria mais 10 s de HEAD
#                  e 20 s de GET), sem API e sem cache — o destino não é
#                  inventado. O salto observado tem máximo de ~318 ms. A
#                  mensagem pede nova passagem (transitorio "sem_resposta",
#                  caso 47696): a próxima tenta de novo, do zero.
_PRAZO_PRIMEIRO_SALTO = 3.0
_REDIRECIONAMENTOS = frozenset({301, 302, 303, 307, 308})
# Páginas finais aceitas no caminho rápido (comparação exata do host, sem
# "www."). Qualquer outro host — inclusive outro domínio da Shopee, como
# flapremios.com.br ou premios.shopee.com.br — vai pelo resolvedor genérico.
_HOSTS_FINAIS = frozenset({"shopee.com.br", "live.shopee.com.br"})
SALTO_DESTINO, SALTO_FALLBACK, SALTO_SEM_RESPOSTA = "destino", "fallback", "sem_resposta"


def _destino_do_salto(base: str, location: str) -> Optional[str]:
    """O destino absoluto do Location, quando é página final da Shopee que
    o caminho rápido pode usar; None em qualquer outro caso. Pura.

    Recusa: Location vazio, com espaço/controle ou barra invertida;
    esquema que não é http(s); credencial na URL (user@host); porta fora
    do padrão; host fora de _HOSTS_FINAIS (comparação exata de hostname —
    "shopee.com.br.externo.com" e "xshopee.com.br" não passam); encurtador;
    universal-link de shopee.com.br (ainda redireciona)."""
    loc = (location or "").strip()
    if not loc or "\\" in loc or any(c.isspace() or ord(c) < 32 for c in loc):
        return None
    try:
        destino = urljoin(base, loc)
        partes = urlsplit(destino)
        porta = partes.port
    except ValueError:
        return None
    if partes.scheme not in ("http", "https") or not partes.hostname:
        return None
    if partes.username is not None or partes.password is not None:
        return None
    if porta not in (None, 80, 443):
        return None
    host = _netloc(destino)
    if host not in _HOSTS_FINAIS or host in _ENCURTADORES:
        return None
    if host == "shopee.com.br" and (partes.path or "").lower().startswith("/universal-link"):
        return None
    return destino


async def _primeiro_salto(url: str, sessao: aiohttp.ClientSession) -> Tuple[str, str]:
    """UM HEAD ao encurtador, SEM seguir o redirecionamento.

    (SALTO_DESTINO, destino) | (SALTO_FALLBACK, motivo) |
    (SALTO_SEM_RESPOSTA, motivo de medição). Quem chama segura a vaga do
    _SEM_HTTP. Exceção de programação (não de rede) sobe."""
    cabecalhos = {
        "User-Agent":      random.choice(config.USER_AGENTS),
        "Accept":          "text/html,application/xhtml+xml,*/*;q=0.9",
        "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    }
    try:
        async with sessao.head(
            url, headers=cabecalhos, allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=_PRAZO_PRIMEIRO_SALTO),
        ) as resposta:
            status = resposta.status
            location = resposta.headers.get("Location", "")
    except asyncio.CancelledError:
        raise
    except asyncio.TimeoutError:
        return SALTO_SEM_RESPOSTA, "timeout_expansao"
    except (aiohttp.ClientError, OSError):
        return SALTO_SEM_RESPOSTA, "falha_expansao"
    if status not in _REDIRECIONAMENTOS:
        return SALTO_FALLBACK, f"status_{status}"
    destino = _destino_do_salto(url, location)
    if destino is None:
        return SALTO_FALLBACK, "location_inaproveitavel"
    return SALTO_DESTINO, destino


def _rotulo(url: str) -> str:
    """host + caminho, sem query nem fragmento — para log."""
    try:
        partes = urlsplit(url or "")
        return f"{_netloc(url)}{partes.path[:48]}"
    except ValueError:
        return "?"


async def _chamar_servico_afiliados(
    url_produto: str, sessao: aiohttp.ClientSession,
) -> Optional[str]:
    """
    Chama o serviço externo de geração de link afiliado.

    Aplica autenticação por assinatura criptográfica e política de
    novas tentativas com intervalo progressivo. Devolve o link
    afiliado, ou None quando o serviço não o produz.
    """
    for tentativa, prazo in enumerate(_TIMEOUTS_AFILIACAO, start=1):
        try:
            ts = str(int(time.time()))
            payload = json.dumps(
                {"query": (
                    f'mutation {{ generateShortLink(input: '
                    f'{{ originUrl: "{url_produto}" }}) '
                    f'{{ shortLink }} }}'
                )},
                separators=(",", ":"),
            )
            assinatura = hashlib.sha256(
                f"{_SHP_APP_ID}{ts}{payload}{_SHP_SECRET}".encode()
            ).hexdigest()
            headers = {
                "Authorization": (
                    f"SHA256 Credential={_SHP_APP_ID},"
                    f"Timestamp={ts},Signature={assinatura}"
                ),
                "Content-Type": "application/json",
            }
            async with config._SEM_HTTP:
                async with sessao.post(
                    _ENDPOINT_AFILIADOS,
                    data=payload, headers=headers,
                    timeout=aiohttp.ClientTimeout(total=prazo),
                ) as resposta:
                    dados = await resposta.json()
                    link = (
                        dados.get("data", {})
                        .get("generateShortLink", {})
                        .get("shortLink")
                    )
                    if link:
                        log_nrm.info(
                            f"✅ SHP t={tentativa}: {link}"
                        )
                        return link
                    log_nrm.warning(
                        f"⚠️ SHP serviço t={tentativa}: "
                        f"{dados.get('errors') or dados.get('error')}"
                    )
        except Exception as e:
            log_nrm.warning(f"⚠️ SHP t={tentativa}: {e}")
            if isinstance(e, TimeoutError):
                medicao_desempenho.motivo("timeout_afiliado")
        if tentativa < _TENTATIVAS_AFILIACAO:
            await asyncio.sleep(tentativa * _ESPERA_ENTRE_TENTATIVAS)
    return None


def afiliacao_vigente(afiliacao: object) -> bool:
    """
    Capacidade opcional do contrato. Pura, sem I/O.

    Falsa quando a canônica gravada ainda é um ENCURTADOR da Shopee: a
    expansão não aconteceu (desencurtar devolve a própria entrada em
    timeout ou falha de rede) e a identidade derivada seria a URL curta
    — única por link, nunca o produto. Entradas assim, gravadas antes
    desta guarda, deixam de ser servidas: `afilia` refaz a expansão e,
    no sucesso, sobrescreve a entrada.
    """
    publicada = getattr(afiliacao, "publicada", None)
    if publicada is None and isinstance(afiliacao, str):
        publicada = afiliacao
    canonica = getattr(afiliacao, "canonica", None) or publicada or ""
    if _netloc(canonica) in _ENCURTADORES:
        return False
    # Carteira e carrinho saem SEMPRE com o nosso link fixo: entrada que
    # publicaria outro link para essas páginas não é servida — `afilia`
    # a refaz (sem API) e sobrescreve.
    fixo = _fixo(canonica)
    return fixo is None or publicada == fixo.publicada


async def afilia(url: str, sessao: aiohttp.ClientSession) -> object:
    """
    Converte uma URL da Shopee na sua forma afiliada.

    Capacidade com efeito colateral controlado: acessa a rede para
    expandir encurtadores e para chamar o serviço externo de
    afiliados, e consulta o cache de links mediado. Não propaga
    exceções: qualquer falha legítima resulta no sentinela AUSENTE.

    Garante que a URL devolvida pertence à Shopee.
    """
    url = _sanitizar_url(url)
    netloc = _netloc(url)
    _perf_entrada(url)

    # Domínio de repasse direto: devolvido sem afiliação — e sem cache:
    # não é conversão (só convertido é guardado; utils.cache_links).
    if _bate_dominio(netloc, _REPASSE_DIRETO):
        log_nrm.info(f"↩️ SHP repasse direto: {url[:60]}")
        _perf_marca("repasse")
        return url

    # Carteira e carrinho por encurtador CONHECIDO: o nosso link fixo,
    # na hora — sem expandir e sem API. A canônica é a que o cache já
    # tem para essa página (a identidade gravada fica byte a byte); sem
    # ela, a da tabela.
    canonica_conhecida = _curto_conhecido(url)
    if canonica_conhecida:
        gravada = getattr(consultar_link(url), "canonica", None)
        if not gravada or pagina_da_conta(gravada) != pagina_da_conta(canonica_conhecida):
            gravada = canonica_conhecida
        resultado = _fixo(gravada)
        registrar_link(url, resultado, _IDENTIFICADOR)
        _perf_marca("fixo")
        return resultado

    # Consulta ao cache mediado. Entrada cuja canônica ainda é encurtador
    # (gravada antes da guarda de expansão abaixo) não é servida — e é
    # DESCARTADA: a leitura renova o ts e a entrada ruim nunca expiraria.
    cache = consultar_link(url)
    if cache:
        if afiliacao_vigente(cache):
            _perf_marca("cache")
            return cache
        descartar_link(url)

    # Expansão de encurtador próprio, quando aplicável: o PRIMEIRO SALTO
    # (uma requisição); o resolvedor genérico só quando houve resposta sem
    # destino aproveitável. Uma vaga do _SEM_HTTP cobre os dois. Medição:
    # etapa `salto` (caminho rápido) ou `expandir` (resolvedor, como antes).
    url_expandida = url
    if netloc in _ENCURTADORES:
        t_exp = medicao_desempenho.agora()
        etapa = "salto"
        try:
            _t = _perf_agora()
            async with config._SEM_HTTP:
                via, valor = await _primeiro_salto(url, sessao)
                if via == SALTO_FALLBACK:
                    etapa = "expandir"
                    url_expandida = await desencurtar(url, sessao)
                elif via == SALTO_DESTINO:
                    url_expandida = valor
            _perf_marca("expansao", _t)
            _perf_marca(f"salto_{via}")
        except Exception as e:
            log_nrm.warning(f"⚠️ SHP expansão falhou: {e}")
            medicao_desempenho.etapa(_IDENTIFICADOR, etapa, t_exp, False)
            medicao_desempenho.motivo("falha_expansao")
            return AUSENTE
        # Sem resposta do encurtador (timeout, conexão): não há destino
        # confiável — ausência, sem repetir pelo resolvedor, sem API e sem
        # cache.
        if via == SALTO_SEM_RESPOSTA:
            log_nrm.warning(
                f"⚠️ SHP expansão sem resposta ({valor}) — ausente: {_rotulo(url)}")
            medicao_desempenho.etapa(_IDENTIFICADOR, etapa, t_exp, False)
            medicao_desempenho.motivo(valor)
            # Passa sozinho (caso 47696: o mesmo link converteu 2 s depois):
            # a mensagem ganha nova passagem (transitorio → pipeline.reinjecao).
            transitorio.pedir("sem_resposta")
            return AUSENTE
        medicao_desempenho.etapa(_IDENTIFICADOR, etapa, t_exp,
                                 _netloc(url_expandida) not in _ENCURTADORES)
        # desencurtar devolve a PRÓPRIA entrada em timeout/falha de rede.
        # Continuar daria à API a URL curta e gravaria no cache uma
        # canônica curta — identidade única por link, nunca o produto.
        # Mesmo contrato da Amazon: expansão que não saiu do encurtador
        # é ausência, sem API e sem cache.
        if _netloc(url_expandida) in _ENCURTADORES:
            log_nrm.warning(
                f"⚠️ SHP expansão não resolveu o encurtador — ausente: {url[:60]}")
            medicao_desempenho.motivo("falha_expansao")
            return AUSENTE

    # O destino TEM de ser da Shopee — venha do primeiro salto, do
    # resolvedor genérico ou da própria entrada. Encurtador da Shopee que
    # leva a outra loja não vira link Shopee: sem API e sem cache (antes, a
    # URL de fora ia à API de afiliados). Hostname exato ou subdomínio, pelo
    # conjunto de domínios da plataforma (links._DOMINIOS) — nunca por
    # ocorrência de "shopee" no texto. flapremios.com.br segue como antes.
    if not _bate_dominio(_netloc(url_expandida), _DOMINIOS):
        log_nrm.warning(
            f"⚠️ SHP destino rejeitado — fora da Shopee: "
            f"host={_netloc(url_expandida) or '-'} entrada={_rotulo(url)}")
        medicao_desempenho.motivo("expansao_fora_do_dominio")
        return AUSENTE

    url_limpa = limpa_url(url_expandida)
    canonica = url_limpa
    if (_netloc(url_limpa) or "").lower() == "live.shopee.com.br":
        canonica = _canonica_live(url_limpa)

    # Destino é a carteira ou o carrinho: o nosso link fixo, sem API.
    fixo = _fixo(canonica)
    if fixo:
        registrar_link(url, fixo, _IDENTIFICADOR)
        _perf_marca("fixo_destino")
        return fixo

    # Cache por DESTINO: outro link (de outra fonte) já levou a esta
    # mesma URL limpa — a API devolve o mesmo link para a mesma URL de
    # origem, então o que ela deu da outra vez é reusado sem chamá-la.
    # Só entrada feita pela API (link curto da Shopee) é reusada.
    anterior = consultar_link(url_limpa)
    if (isinstance(anterior, Afiliacao)
            and _netloc(anterior.publicada) in _ENCURTADORES
            and afiliacao_vigente(anterior)):
        resultado = Afiliacao(publicada=anterior.publicada, canonica=canonica)
        registrar_link(url, resultado, _IDENTIFICADOR)
        _perf_marca("destino")
        return resultado

    # Chamada ao serviço de afiliados, sobre a URL limpa.
    _t = _perf_agora()
    t_api = medicao_desempenho.agora()
    link = await _chamar_servico_afiliados(url_limpa, sessao)
    medicao_desempenho.etapa(_IDENTIFICADOR, "api", t_api, bool(link))
    _perf_marca("api", _t)
    pela_limpa = bool(link)

    # Mecanismo de recuperação: tenta a URL canônica de produto.
    if not link:
        url_canonica = _url_produto_canonica(url_expandida)
        if url_canonica and url_canonica != url_limpa:
            log_nrm.info(f"🔄 SHP recuperação: {url_canonica[:60]}")
            t_rec = medicao_desempenho.agora()
            link = await _chamar_servico_afiliados(url_canonica, sessao)
            medicao_desempenho.etapa(_IDENTIFICADOR, "api_recuperacao", t_rec, bool(link))

    # Falha legítima: ausência explícita.
    if not link:
        log_nrm.warning(f"⚠️ SHP sem afiliação: {url[:60]}")
        medicao_desempenho.motivo("falha_afiliado")
        return AUSENTE

    # Validação da URL afiliada resultante.
    if "shopee" not in _netloc(link):
        log_nrm.warning(f"⚠️ SHP validação falhou: {link}")
        medicao_desempenho.motivo("afiliado_invalido")
        return AUSENTE

    resultado = Afiliacao(publicada=link, canonica=canonica)
    registrar_link(url, resultado, _IDENTIFICADOR)
    # Grava também pelo destino — só o que a API deu para a PRÓPRIA URL
    # limpa (a recuperação usou outra URL de origem).
    if (pela_limpa and _netloc(link) in _ENCURTADORES
            and _cache_key(url_limpa) != _cache_key(url)):
        registrar_link(url_limpa, resultado, _IDENTIFICADOR)
    return resultado

