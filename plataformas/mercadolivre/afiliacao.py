"""
Caso de uso de afiliação — Mercado Livre.

Dono EXCLUSIVO do fluxo. Único módulo do pacote que conhece ao
mesmo tempo o conhecimento de URL (`links`), a credencial
(`sessao`), o transporte (`cliente`) e o cache do core.

Nada abaixo deste módulo conhece cache, cenário ou publicação.

═══════════════════════════════════════════════════════════════════
FLUXO
═══════════════════════════════════════════════════════════════════
    reconhece
      → cache            (antes de qualquer I/O)
                         entrada de contrato anterior → reparo:
                         expande + descobre, sem createLink,
                         `publicada` preservada
      → expande          (só encurtador próprio, com o core;
                         meli.la → vitrine: expande e descobre numa
                         requisição só — `_busca_unica`, P2-A)
      → descobre         (vitrine → produto ou lista, query intacta)
      → /sec/ próprio    (substituição, sem rede)
      → classifica
      → elegibilidade    (portão anterior à rede)
      → sanitiza
      → reuso pelo destino (a conversão já feita para o MESMO alvo,
                         por outro link: sem credencial e sem API)
      → sessão
      → cliente
      → valida
      → cache            (sob a URL recebida e sob o destino)

═══════════════════════════════════════════════════════════════════
DEGRADAÇÃO
═══════════════════════════════════════════════════════════════════
Falha em qualquer ponto resulta em AUSENTE. Nenhuma exceção
atravessa a fronteira da plataforma — o contrato exige que
`afilia` não propague erro, e o Mercado Livre não pode derrubar
Amazon, Shopee, Magalu ou Netshoes.

Nunca publica link parcial, link de terceiro ou a URL original
como se fosse afiliada.

═══════════════════════════════════════════════════════════════════
SESSÃO EXPIRADA
═══════════════════════════════════════════════════════════════════
Registra, alerta uma vez e devolve AUSENTE. Não repete, não tenta
login, não busca autenticação alternativa. As chamadas seguintes
saem cedo, sem tocar a rede, porque `sessao.disponivel()` passa a
ser falso.
"""
from __future__ import annotations

from collections import OrderedDict
from typing import Optional

import aiohttp

import config
import medicao_desempenho
import transitorio
from logger import log_nrm
from plataformas.contrato import AUSENTE, Afiliacao, IdentidadeProduto, TipoLink
from utils import url_resolver
from utils.cache_links import consultar_link, registrar_link
from utils.url_resolver import desencurtar
from utils.urls import _cache_key, _netloc, _sanitizar_url

from . import afiliado, cliente, descoberta, links, lista_propria, sessao


def _sem_item() -> None:
    """A vitrine caiu na lista GERAL do perfil: o `ref` não resolve AGORA —
    link recém-criado que o Mercado Livre ainda não reflete (produção
    14/12/2026: Fada 19521 às 18:00:05; o mesmo link abria a lista horas
    depois), ou expirado. AUSENTE nesta passagem, sem NADA no cache de
    resolução (gravar a lista geral prendia toda passagem seguinte nela até
    o processo reiniciar) e com pedido TRANSITÓRIO: a mensagem ganha uma
    nova passagem (pipeline.reinjecao), que busca de novo."""
    medicao_desempenho.motivo("vitrine_sem_item")
    transitorio.pedir("vitrine_sem_item")
    log_nrm.info(f"🛒 ML {descoberta.RAZAO_SEM_ITEM}: o link não abre o item agora "
                 f"(recém-criado ou expirado) → ausente nesta passagem, nova passagem")


# Uma tentativa extra apenas para falha transitória de rede ou
# resposta malformada. NÃO se aplica a credencial recusada nem a
# URL recusada, onde repetir só multiplica o dano.
_TENTATIVAS = 2


async def _expandir(
    url: str,
    sessao_http: aiohttp.ClientSession,
) -> Optional[str]:
    """
    Resolve um encurtador próprio usando o desencurtador do core.

    Devolve None quando a expansão sai do domínio do Mercado Livre
    — sinal de link adulterado ou de redirecionamento inesperado.
    """
    try:
        async with config._SEM_HTTP:
            expandida = await desencurtar(url, sessao_http)
    except Exception as exc:
        log_nrm.warning(f"🛒 ML expansão falhou: {type(exc).__name__}")
        return None

    if not links.reconhece(expandida):
        log_nrm.warning("🛒 ML expansão saiu do domínio — descarta")
        return None
    return expandida


# ══════════════════════════════════════════════════════════════════
# BUSCA ÚNICA (P2-A)
# ══════════════════════════════════════════════════════════════════
# Caso real (produção c74f62e, 06–07/11, [CONV_MS]): link novo do ML =
# expandir p50 647 ms + descoberta p50 595 ms — DUAS requisições à MESMA
# vitrine. O expansor segue meli.la → /social/… e sai sem ler o corpo (o
# aiohttp fecha a conexão com corpo pendente); `descobrir` pede a mesma
# página de novo, com conexão nova. A busca única lê o documento da
# resposta que já chegou.
_SEGUIR = object()        # não concluiu: o caminho anterior decide


async def _busca_unica(
    url: str,
    sessao_http: aiohttp.ClientSession,
) -> object:
    """
    meli.la → vitrine → destino numa requisição só (`descoberta.buscar`).

    Só ENCURTA o caminho feliz. Em todo outro desfecho o caminho anterior
    decide, sem nenhuma requisição a mais do que ele fazia:

      expansão já no cache de resolução → caminho anterior, intocado;
      vitrine lida e destino reconhecido → o alvo (1 requisição, eram 2);
      redirecionamento aceito sem destino (não é vitrine; vitrine com
        HTTP ≠ 200, acima do teto ou de estrutura não reconhecida) → grava
        a expansão no cache de resolução — o MESMO registro do expansor —
        e o caminho anterior segue: expande pelo cache, sem rede, e, se
        for vitrine, `descobrir` pede a página como sempre pediu;
      sem redirecionamento, ou destino que o expansor seguiria adiante
        (outro encurtador) → caminho anterior inteiro, cache intocado;
      erro de rede ANTES da resposta da vitrine → o desfecho do expansor
        com a mesma falha (a própria URL), SEM nova tentativa;
      erro de rede LENDO o documento → o caminho anterior, que lia o
        documento num GET independente: grava a expansão e `descobrir`
        pede a página, como sempre pediu (mesmo número de pedidos);
      defeito (exceção que não é de rede) → caminho anterior, intocado: a
        otimização nunca tira uma conversão por defeito dela mesma.

    Cache e critério de parada são os do expansor, pelo módulo dele.
    Devolve o alvo (str), None ou _SEGUIR. Nunca levanta.
    """
    chave = _sanitizar_url(url)
    em_cache = url_resolver._get_raw(chave)
    if em_cache and not links.eh_lista_geral_do_perfil(em_cache):
        return _SEGUIR
    # (a lista geral do perfil no cache não é expansão: busca de novo e se cura)
    t_busca = medicao_desempenho.agora()
    busca = await descoberta.buscar(chave, sessao_http)
    final = busca.final
    if busca.erro is None and not final:
        return _SEGUIR
    medicao_desempenho.etapa(afiliado.IDENTIFICADOR, "busca_unica", t_busca, busca.erro is None)

    if busca.erro is not None:
        log_nrm.warning(f"🛒 ML busca única falhou: {type(busca.erro).__name__}")
        if not final:
            estourou = isinstance(busca.erro, TimeoutError)
            medicao_desempenho.motivo("timeout_expansao" if estourou else "falha_expansao")
            return chave
        # Falhou LENDO o documento: a vitrine já respondeu e a expansão está
        # feita. O caminho anterior lia o documento num GET INDEPENDENTE, que
        # não herda a falha desta leitura; segue para ele, como qualquer
        # vitrine sem destino (abaixo: grava a expansão e devolve _SEGUIR).

    if final == chave or url_resolver._eh_intermediario(final):
        return _SEGUIR
    if links.eh_lista_geral_do_perfil(final):
        _sem_item()                       # nada no cache: a próxima passagem busca de novo
        return None
    url_resolver._set_raw(chave, final)
    if busca.destino is None:
        if busca.razao:
            log_nrm.info(f"🛒 ML busca única sem destino ({busca.razao}) → descoberta de antes")
        return _SEGUIR
    log_nrm.info(f"🛒 ML descoberta | tipo={busca.destino.tipo} | origem=social")
    return busca.destino.url


async def _resolver_alvo(
    url: str,
    sessao_http: aiohttp.ClientSession,
) -> Optional[str]:
    """
    Do link recebido ao DESTINO: expansão do encurtador próprio e
    descoberta da vitrine. Devolve o alvo ainda NÃO sanitizado, ou
    None quando o destino não pôde ser determinado.

    Único dono destes dois passos — usado pela afiliação nova e pelo
    reparo de entrada antiga, para que as duas cheguem ao MESMO alvo
    pelo MESMO caminho. Nunca levanta exceção.
    """
    # ── Expansão, só quando é encurtador próprio ──────────────────
    alvo = url
    if links.precisa_expandir(url):
        rapido = await _busca_unica(url, sessao_http)
        if rapido is not _SEGUIR:
            return rapido
        t_exp = medicao_desempenho.agora()
        expandida = await _expandir(url, sessao_http)
        medicao_desempenho.etapa(afiliado.IDENTIFICADOR, "expandir", t_exp, expandida is not None)
        if expandida is None:
            medicao_desempenho.motivo("falha_expansao")
            return None
        if links.eh_lista_geral_do_perfil(expandida):
            _sem_item()
            return None
        alvo = expandida

    # ── Descoberta da vitrine ─────────────────────────────────────
    # A vitrine é porta de entrada, não destino. O documento servido
    # diz, em estrutura nomeada, se ela representa um produto ou uma
    # lista — e qual.
    #
    # A posição no fluxo não é arbitrária:
    #
    #   antes da ELEGIBILIDADE — a vitrine não é elegível por si só,
    #   e com razão: ela carrega a identidade de um afiliado de
    #   terceiro. O portão a barraria antes de qualquer descoberta.
    #   É a descoberta que produz o alvo elegível.
    #
    #   antes da SANITIZAÇÃO — `sanitizar` prepara a URL que vai ao
    #   createLink, não uma URL que vamos BUSCAR. A busca usa a URL
    #   como chegou: o `ref` é condição comprovada para o servidor
    #   entregar a vitrine do item compartilhado (sem ele, 302 para
    #   `/social/<afiliado>/lists`), e sobre os `matt_*` não há
    #   prova de que sejam ignorados na escolha. Quem é sanitizado é
    #   o DESTINO descoberto, logo abaixo — e é só ele que viaja.
    if links.precisa_descobrir(alvo):
        t_desc = medicao_desempenho.agora()
        destino = await descoberta.descobrir(alvo, sessao_http)
        medicao_desempenho.etapa(afiliado.IDENTIFICADOR, "descoberta", t_desc, destino is not None)
        if destino is None:
            medicao_desempenho.motivo("falha_descoberta")
            log_nrm.info("🛒 ML vitrine sem destino reconhecível → ausente")
            return None
        log_nrm.info(
            f"🛒 ML descoberta | tipo={destino.tipo} | origem=social"
        )
        alvo = destino.url

    return alvo


# ══════════════════════════════════════════════════════════════════
# VIGÊNCIA DO CACHE
# ══════════════════════════════════════════════════════════════════
# O cache de links é PERSISTENTE (sobrevive a deploys) e a leitura
# renova o carimbo de tempo: entrada muito usada nunca expira.
#
# Antes da correção da canônica, este adaptador gravava como
# `canonica` a `long_url` devolvida pelo createLink — medido: é SEMPRE
# a nossa vitrine `/social/<tag>?…&ref=<aleatório>`, qualquer que seja
# o destino. Em formato ainda mais antigo, gravava só uma string, e a
# camada de cache devolve `canonica = publicada` (o nosso `meli.la`).
# Nos dois formatos o produto e a lista estão PERDIDOS, e toda
# mensagem que reusa um link já visto sai sem identidade: produto com
# cupom ancora no cupom; produto sem cupom ancora na vitrine com um
# `ref` diferente a cada link — o mesmo produto duplica.
#
# O contrato VIGENTE grava exatamente dois formatos — é tudo o que
# `afilia` registra:
#
#   createLink   canonica = alvo SANITIZADO e ELEGÍVEL (produto ou
#                listagem) — o destino real;
#   /sec/        publicada = o nosso `/sec/`, canonica = a URL
#                recebida (distinta por oferta, de propósito).
#
# Qualquer outra forma é de contrato anterior. O teste é estrutural,
# sobre a própria entrada: nada de heurística, nada de data.
def afiliacao_vigente(afiliacao: object) -> bool:
    """
    Capacidade opcional do contrato. Pura, sem I/O.

    Verdadeiro se a entrada de cache obedece ao contrato vigente —
    e então pode ser servida sem rede.
    """
    publicada = getattr(afiliacao, "publicada", None)
    if publicada is None and isinstance(afiliacao, str):
        publicada = afiliacao
    canonica = getattr(afiliacao, "canonica", None) or publicada or ""

    if links.eh_elegivel(canonica):
        return True

    nosso_sec = afiliado.sec_proprio()
    return bool(nosso_sec) and publicada == nosso_sec


# URLs cujo reparo já falhou NESTE processo. Sem isto, uma entrada
# irreparável (vitrine cujo `ref` expirou, por exemplo) buscaria a
# rede a cada mensagem que a reusa. Limitado, para não crescer sem
# fim; o reinício do processo concede uma nova tentativa.
_REPARO_FALHOU: "OrderedDict[str, None]" = OrderedDict()
_REPARO_FALHOU_LIMITE = 2048


def _memorizar_falha(url: str) -> None:
    _REPARO_FALHOU[url] = None
    _REPARO_FALHOU.move_to_end(url)
    while len(_REPARO_FALHOU) > _REPARO_FALHOU_LIMITE:
        _REPARO_FALHOU.popitem(last=False)


async def _reparar(
    url: str,
    em_cache: object,
    sessao_http: aiohttp.ClientSession,
) -> object:
    """
    Recalcula a canônica de uma entrada de contrato anterior.

    Refaz SÓ o que determina o destino — expansão e descoberta, pelo
    mesmo `_resolver_alvo` da afiliação nova — e aplica o mesmo portão
    de elegibilidade e a mesma sanitização. Resultado: a canônica é
    idêntica à que uma afiliação nova da mesma URL produziria.

    O que NÃO muda:
      · `publicada` — o link que já está no ar continua o mesmo; o
        reparo não gera link novo;
      · o createLink não é chamado, e a credencial não é tocada
        (a descoberta é anônima — INV-ML-9);
      · em qualquer falha, devolve a entrada antiga intacta: o
        comportamento é o de antes do reparo, nunca pior.

    Nunca levanta exceção.
    """
    if url in _REPARO_FALHOU:
        return em_cache

    try:
        alvo = await _resolver_alvo(url, sessao_http)
        if alvo is not None and links.eh_elegivel(alvo):
            alvo = links.sanitizar(alvo)
            if not links.tem_identidade_externa(alvo):
                publicada = getattr(em_cache, "publicada", None) or str(em_cache)
                reparada = Afiliacao(publicada=publicada, canonica=alvo)
                registrar_link(url, reparada, afiliado.IDENTIFICADOR)
                log_nrm.info(
                    f"🛒 ML canônica reparada | "
                    f"cenario={links.cenario_de(alvo)}"
                )
                return reparada
    except Exception as exc:
        log_nrm.warning(f"🛒 ML reparo falhou: {type(exc).__name__}")

    _memorizar_falha(url)
    log_nrm.info("🛒 ML canônica não reparável — mantém a entrada anterior")
    return em_cache


# ══════════════════════════════════════════════════════════════════
# REUSO PELO DESTINO
# ══════════════════════════════════════════════════════════════════
# Caso real (produção, 12–13/12/2026): o createLink foi chamado TRÊS
# vezes para o mesmo destino, vindo por links diferentes, e devolveu as
# três vezes o MESMO link (`🛒 ML afiliado | https://meli.la/1xRJ3jb` às
# 23:40, 03:00 e 22:28). O cache só guardava pela URL RECEBIDA; o mesmo
# destino por outro link (outra vitrine, outro meli.la) ia de novo à API.
#
# A conversão do createLink passa a ser guardada também sob o DESTINO —
# o `alvo` sanitizado, exatamente o que vai à API e o que fica como
# canônica — e procurada por ele antes da credencial e da API, como a
# Shopee (destino) e a Amazon (identidade).
#
# A chave é o alvo INTEIRO, não o número do produto: variação
# (`searchVariation`), item e listagem fazem parte da oferta. Destino
# diferente → chave diferente → createLink, como antes. O pior caso é o
# de antes; nunca o link de outro destino.
def _por_destino(url: str, alvo: str) -> Optional[Afiliacao]:
    """
    A conversão já feita pelo createLink para este MESMO alvo, ou None.

    Só serve a entrada que (a) tem a canônica igual ao alvo, (b) é
    vigente e (c) tem como publicada um link curto do createLink
    (`meli.la`). Qualquer outra — gravada para outro destino, o nosso
    `/sec/`, a própria URL do produto, formato antigo — não serve, e a
    afiliação segue para a API, como antes.

    Servida, fica gravada também sob a URL recebida: a próxima vez desse
    link é atendida no topo de `afilia`, sem resolver o destino.
    Sem rede, sem credencial. Nunca levanta exceção.
    """
    try:
        anterior = consultar_link(alvo)
        if (not isinstance(anterior, Afiliacao)
                or _cache_key(anterior.canonica or "") != _cache_key(alvo)
                or _netloc(anterior.publicada or "") not in links.ENCURTADORES
                or not afiliacao_vigente(anterior)):
            return None
        reusada = Afiliacao(publicada=anterior.publicada, canonica=alvo)
        registrar_link(url, reusada, afiliado.IDENTIFICADOR)
        log_nrm.info(f"🛒 ML reaproveitado pelo destino | {reusada.publicada}")
        return reusada
    except Exception as exc:                            # noqa: BLE001
        log_nrm.warning(f"🛒 ML reuso pelo destino falhou: {type(exc).__name__}")
        return None


async def identifica(url: str, sessao_http: aiohttp.ClientSession) -> IdentidadeProduto:
    """Identidade do produto SEM afiliar (contrato: `identifica`).

    O MESMO `_resolver_alvo` da afiliação — expansão do `meli.la` e
    descoberta da vitrine `/social/` de terceiro, anônima — e a identidade
    do destino. A afiliação grava como canônica esse mesmo destino, então
    as duas chegam ao mesmo MLB. NÃO chama o createLink, NÃO usa tag nem
    credencial, NÃO lê nem grava o cache de links. Destino não
    determinado: identidade INVALIDO (sem produto). Nunca levanta."""
    try:
        url = _sanitizar_url(url)
        if not url or not links.reconhece(url):
            return IdentidadeProduto(tipo_link=TipoLink.INVALIDO, id_produto=AUSENTE)
        alvo = await _resolver_alvo(url, sessao_http)
        if alvo is None:
            return IdentidadeProduto(tipo_link=TipoLink.INVALIDO, id_produto=AUSENTE)
        return links.extrai_identidade(alvo)
    except Exception as exc:                            # noqa: BLE001
        log_nrm.warning(f"🛒 ML identifica falhou: {type(exc).__name__}")
        return IdentidadeProduto(tipo_link=TipoLink.INVALIDO, id_produto=AUSENTE)


async def _produto_da_lista(url: str, sessao_http: aiohttp.ClientSession) -> object:
    """O ÚNICO produto de uma lista de terceiro, convertido como qualquer
    link de produto (lista de 1 produto não pode ser pública no Mercado
    Livre — lista_propria). Só endereço que NÃO é lista: nunca volta ao
    ramo da lista."""
    if links.lista_de(url) is not None:
        return AUSENTE
    return await afilia(url, sessao_http)


async def afilia(url: str, sessao_http: aiohttp.ClientSession,
                 texto: str = "") -> object:
    """
    Converte uma URL do Mercado Livre em afiliação própria.

    Devolve Afiliacao quando gera link validado, ou AUSENTE em
    qualquer outro caso. Nunca levanta exceção.

    `texto` (capacidade `afilia_com_texto`) só é lido no ramo da lista
    de afiliado: diz QUAL produto da lista a mensagem anuncia, e com
    isso a identidade do post. Todo o resto ignora o texto.
    """
    url = _sanitizar_url(url)
    if not url or not links.reconhece(url):
        medicao_desempenho.motivo("link_invalido")
        return AUSENTE

    # ── Cache antes de qualquer I/O ───────────────────────────────
    # Entrada vigente: servida sem rede (INV-ML-3). Entrada gravada
    # sob o contrato anterior: reparada uma única vez, sem createLink.
    #
    # Vem ANTES da checagem da tag de propósito: o core sempre serviu
    # entradas de cache sem consultar a tag, e o reparo não usa a tag
    # (não chama createLink). Uma entrada antiga nunca pode virar
    # AUSENTE só porque passou a ser encaminhada para cá.
    em_cache = consultar_link(url)
    if em_cache:
        if afiliacao_vigente(em_cache):
            return em_cache
        return await _reparar(url, em_cache, sessao_http)

    if not afiliado.configurado():
        log_nrm.error("🛒 ML sem ML_TAG configurada → ausente")
        medicao_desempenho.motivo("sem_configuracao")
        return AUSENTE

    # ── Expansão e descoberta ─────────────────────────────────────
    alvo = await _resolver_alvo(url, sessao_http)
    if alvo is None:
        return AUSENTE

    # ── Lista de afiliado de terceiro: lista PRÓPRIA ──────────────
    # O createLink a recusa (error_code 111). Com a chave ligada, a
    # lista vira uma lista NOSSA com os mesmos itens (lista_propria).
    # Desligada, segue para a elegibilidade e termina em AUSENTE, como
    # sempre. Não passa pelo cache de links: a lista de origem cresce
    # e cada passagem acrescenta os itens novos à nossa.
    if (links.cenario_de(alvo) == links.CENARIO_LISTA_AFILIADO
            and lista_propria.ativo()):
        return await lista_propria.converter(
            alvo, texto, sessao_http,
            produto=lambda endereco: _produto_da_lista(endereco, sessao_http))

    # ── `/sec/` de terceiro: substituição pelo nosso ──────────────
    # O `/sec/` alheio não converte — medido contra o gerador
    # oficial e registrado em testes_ml/FORMATOS.md. E a sonda da
    # Frente 7 mostrou que ele expande para
    # `/social/<slug>/lists/<uuid>`, que também não é afiliável.
    # Não há rota de conversão.
    #
    # Sem substituição o core descarta o BLOCO inteiro
    # (`filtros_bloco`: "link DE PLATAFORMA que não converteu —
    # sai"), e o cupom vai junto. Publicar o nosso `/sec/` preserva
    # a oferta e credita a nós.
    #
    # IDENTIDADE: a `publicada` é CONSTANTE — é sempre o mesmo
    # link. Se ela fosse também a canônica, todas as ofertas
    # `/sec/` colapsariam numa identidade só e a deduplicação
    # descartaria as seguintes como repetidas. Por isso a canônica
    # é a URL RECEBIDA, que é distinta por oferta.
    #
    # Sem `ML_SEC_PROPRIO` configurado, nada muda: segue para a
    # elegibilidade e termina em AUSENTE, como hoje.
    if links.cenario_de(alvo) == links.CENARIO_SEC:
        nosso = afiliado.sec_proprio()
        if nosso:
            afiliacao_sec = Afiliacao(publicada=nosso, canonica=url)
            registrar_link(url, afiliacao_sec, afiliado.IDENTIFICADOR)
            log_nrm.info("🛒 ML /sec/ de terceiro → /sec/ próprio")
            return afiliacao_sec

    # ── Elegibilidade: portão anterior à rede ─────────────────────
    cenario = links.cenario_de(alvo)
    if not links.eh_elegivel(alvo):
        log_nrm.info(
            f"🛒 ML não elegível nesta frente | cenario={cenario or '?'}"
        )
        medicao_desempenho.motivo("nao_elegivel")
        return AUSENTE

    # ── Sanitização e última barreira de identidade ───────────────
    alvo = links.sanitizar(alvo)
    if links.tem_identidade_externa(alvo):
        log_nrm.error("🛒 ML identidade externa sobreviveu → descarta")
        medicao_desempenho.motivo("identidade_externa")
        return AUSENTE

    # ── Reuso pelo destino: antes da credencial e da API ──────────
    reusada = _por_destino(url, alvo)
    if reusada is not None:
        return reusada

    # ── Credencial ────────────────────────────────────────────────
    if not sessao.disponivel():
        if sessao.expirada():
            log_nrm.info("🛒 ML sessão expirada — aguardando renovação")
            medicao_desempenho.motivo("sessao_expirada")
        else:
            medicao_desempenho.motivo("sem_credencial")
            log_nrm.error(
                "🛒 ML sem credencial provisionada "
                "(ML_SESSION_COOKIE / ML_CSRF_TOKEN) → ausente"
            )
        return AUSENTE

    try:
        credencial = sessao.carregar()
    except sessao.SessaoExpirada:
        medicao_desempenho.motivo("sessao_expirada")
        return AUSENTE
    except sessao.SessaoAusente as exc:
        log_nrm.error(f"🛒 ML credencial ausente: {exc}")
        medicao_desempenho.motivo("sem_credencial")
        return AUSENTE

    # ── Chamada ───────────────────────────────────────────────────
    # A sessão do core NÃO é usada aqui: o cliente tem jar próprio,
    # para que os cookies de afiliado não vazem para a sessão
    # compartilhada por todas as plataformas. A geração permite ao
    # cliente descartar o jar quando a credencial muda.
    geracao = sessao.geracao()

    resultado = None
    for tentativa in range(1, _TENTATIVAS + 1):
        try:
            with medicao_desempenho.cronometro(afiliado.IDENTIFICADOR, "createlink"):
                resultado = await cliente.criar_link(alvo, credencial, geracao)
            break

        except cliente.CredencialRecusada as exc:
            # Sem retry: outra tentativa com a mesma credencial
            # morta só produz o mesmo erro.
            medicao_desempenho.motivo("credencial_recusada")
            await sessao.marcar_expirada(str(exc))
            return AUSENTE

        except cliente.UrlRecusada as exc:
            # Sessão continua válida; esta URL é que não serve.
            log_nrm.info(f"🛒 ML URL recusada pelo programa: {exc}")
            medicao_desempenho.motivo("url_recusada")
            return AUSENTE

        except cliente.DisjuntorAberto as exc:
            # Proteção da conta, não falha desta oferta. Repetir
            # derrotaria o propósito do disjuntor.
            log_nrm.info(f"🛒 ML chamadas suspensas: {exc}")
            medicao_desempenho.motivo("disjuntor")
            return AUSENTE

        except cliente.ErroCliente as exc:
            log_nrm.warning(f"🛒 ML tentativa {tentativa} falhou: {exc}")
            if tentativa >= _TENTATIVAS:
                medicao_desempenho.motivo(
                    "timeout_afiliado" if "Timeout" in str(exc) else "falha_afiliado")
                return AUSENTE

        except Exception as exc:
            log_nrm.error(f"🛒 ML erro inesperado: {type(exc).__name__}")
            medicao_desempenho.motivo("erro")
            return AUSENTE

    if resultado is None:
        medicao_desempenho.motivo("falha_afiliado")
        return AUSENTE

    # ── CANÔNICA = O ALVO ENVIADO ────────────────────────────────
    # Medido na sonda: o createLink devolve SEMPRE a nossa própria
    # vitrine social como `long_url`, qualquer que seja a URL
    # enviada. Usar essa resposta como canônica destrói a identidade
    # do destino — todo post de ML passava a ter a mesma canônica.
    #
    # As duas coisas são distintas e continuam distintas:
    #   canônica / destino    = `alvo`, o que a oferta APONTA
    #   atribuição própria    = validada pela resposta do servidor,
    #                           que segue sendo lida em `resultado`
    #                           e NÃO é substituída por esta linha.
    #
    # `resultado.publicada` — o que de fato vai ao ar — permanece
    # exatamente o que o servidor devolveu. Nada no cliente HTTP
    # nem na sessão é tocado.
    afiliacao = Afiliacao(
        publicada=resultado.publicada,
        canonica=alvo,
    )
    registrar_link(url, afiliacao, afiliado.IDENTIFICADOR)
    # E sob o DESTINO: o mesmo alvo por outro link reaproveita (_por_destino).
    registrar_link(alvo, afiliacao, afiliado.IDENTIFICADOR)
    log_nrm.info(f"🛒 ML afiliado | {resultado.publicada}")
    return afiliacao
