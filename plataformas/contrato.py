"""
Contrato de Plataforma.

Camada neutra entre o core e as plataformas. O core depende deste
contrato; cada plataforma depende deste contrato; nenhum depende do
outro diretamente.

Define a estrutura que uma plataforma deve cumprir, o conjunto
fechado de tipos de link, o sentinela de ausência e a versão.
Não contém plataforma concreta nem lógica de pipeline. Permanece
declarativo: lógica, helpers e validações comportamentais não
pertencem a este módulo.

Detalhamento das capacidades, garantias e invariantes: ver os
documentos de especificação do contrato e do registry.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Awaitable, Callable, Optional


# ── Versão do contrato ────────────────────────────────────────────
# Inteiro simples. Incrementado apenas em mudança não aditiva.
# Capacidades opcionais novas são aditivas e não exigem incremento.
CONTRACT_VERSION = 1


# ── Tipo de link: conjunto fechado ────────────────────────────────
# Conjunto fechado: o tipo de link influencia deduplicação, filtros
# e score. Uma categoria nova é alteração de contrato e exige
# decisão arquitetural formal.
class TipoLink(Enum):
    PRODUTO   = "produto"     # item individual identificável
    BUSCA     = "busca"       # listagem ou pesquisa
    CAMPANHA  = "campanha"    # campanha ou página institucional
    EVENTO    = "evento"      # evento interativo (missão, roleta)
    ENCURTADO = "encurtado"   # URL não expandida, natureza desconhecida
    INVALIDO  = "invalido"    # pertence ao domínio mas não é aproveitável


# ── Sentinela de ausência explícita ───────────────────────────────
# Resultado legítimo cujo valor é a inexistência de um dado.
# Distinto de falha. Usado por toda capacidade que pode não ter um
# dado a devolver, e reconhecido de forma uniforme pelo core.
class _Ausente:
    """Tipo do sentinela de ausência explícita. Uso interno."""
    _instancia: Optional["_Ausente"] = None

    def __new__(cls) -> "_Ausente":
        if cls._instancia is None:
            cls._instancia = super().__new__(cls)
        return cls._instancia

    def __repr__(self) -> str:
        return "AUSENTE"

    def __bool__(self) -> bool:
        return False


# Valor único de ausência explícita, compartilhado por todo o sistema.
AUSENTE = _Ausente()


# ── Resultado da extração de identidade ───────────────────────────
@dataclass(frozen=True)
class IdentidadeProduto:
    """
    Resultado da capacidade de extração de identidade.

      - tipo_link  : obrigatório; valor do conjunto TipoLink.
      - id_produto : obrigatório como campo; valor é string não
                     vazia, ou AUSENTE quando não há produto único.
      - id_global  : opcional; chave de sistema (plataforma+produto),
                     presente apenas quando id_produto está presente.
      - id_campanha: opcional; identidade OPACA de um DESTINO que não
                     é produto (uma lista, uma campanha). Ver abaixo.

    ─────────────────────────────────────────────────────────────
    id_campanha — POR QUE UM CAMPO NOVO

    Nada no contrato anterior conseguia carregar "identidade
    declarada de um destino que NÃO é produto":

      · `idents`/`ids_globais` não servem — a travessia
        (normalizacao_identidade._identidade_de) descarta toda URL
        cujo id_produto é AUSENTE. Forçar a entrada colocaria a
        lista em ids_globais, e lista NÃO é produto.
      · `TipoLink` não serve — é classificação de FORMA, não
        identidade. Duas campanhas distintas têm o mesmo
        TipoLink.CAMPANHA.
      · `id_global` não serve — é chave de sistema do PRODUTO, e é
        lida apenas pelo adaptador que a emite.
      · `chave_campanha` (normalização) não serve — é o host
        canônico, derivado de host+caminho, e é marcador genérico,
        não identidade declarada.

    CONTRATO DO CAMPO
      · ADITIVO e RETROCOMPATÍVEL: default None. Plataforma que não
        o define continua válida e não precisa implementar nada.
      · OPACO: o núcleo NUNCA interpreta esta cadeia — apenas
        compara igualdade. A semântica pertence ao adaptador.
      · DECLARADO: preenchido somente quando a própria plataforma
        sabe QUAL destino é. Jamais inferido de texto, host,
        caminho, query genérica, score ou resposta de servidor.
      · NÃO é produto: convive com id_produto=AUSENTE e nunca
        alimenta ids_globais.

    CONTRACT_VERSION permanece 1: a mudança é puramente aditiva com
    default, logo nenhum adaptador existente se torna inválido.
    """
    tipo_link:   TipoLink
    id_produto:  object                      # str | _Ausente
    id_global:   Optional[str] = None
    id_campanha: Optional[str] = None


# ── Resultado da afiliação ────────────────────────────────────────
@dataclass(frozen=True)
class Afiliacao:
    """
    Resultado da capacidade de afiliação.

      - publicada : URL afiliada na forma de PUBLICAÇÃO (o que vai ao
                    destino). String não vazia.
      - canonica  : URL afiliada na forma CANÔNICA, que carrega a
                    identidade na rota e alimenta a extração de
                    identidade. String não vazia.

    Plataforma cuja forma publicada já é identificável devolve str
    diretamente (o core trata canonica = publicada). Plataforma cuja
    forma publicada é opaca (ex.: encurtador próprio) devolve esta
    estrutura, separando o que se publica do que se identifica.
    """
    publicada: str
    canonica:  str


# ── Definição da plataforma ───────────────────────────────────────
@dataclass(frozen=True)
class Plataforma:
    """
    Definição formal de uma plataforma. Cada módulo de plataforma
    constrói e expõe uma instância desta estrutura.

    Identidade:
      - identificador   : string estável, minúscula, única.
      - versao_contrato : inteiro; verificado no cadastro.

    Capacidades obrigatórias:
      - reconhece         : (url) -> bool. Pura, sem I/O.
      - extrai_identidade : (url) -> IdentidadeProduto. Pura, sem I/O.
      - afilia            : async (url, sessao) -> Afiliacao | str | AUSENTE.
                            Efeito colateral controlado; não propaga
                            exceção (falha resulta em AUSENTE). Devolver
                            str equivale a Afiliacao(publicada=str,
                            canonica=str). Devolver Afiliacao separa a
                            forma de publicação da forma de identidade.

    Capacidades opcionais:
      - requer_encurtamento  : bool, padrão False. Declaração de
                               intenção: indica que os links desta
                               plataforma devem ser submetidos ao
                               encurtador do core. Não contém lógica
                               de encurtamento.
      - encurtadores_forca_get : frozenset[str] | None. Conjunto
                                 de hosts cujos servidores não
                                 respondem corretamente a HEAD,
                                 exigindo GET direto na resolução
                                 de redirecionamento. Conhecimento
                                 de quirk HTTP, não de identidade
                                 de plataforma. None equivale a
                                 não declarar; o core ignora.

      - encurtadores : frozenset[str] | None. Conjunto de hosts que
                       são ETAPA INTERMEDIÁRIA de resolução desta
                       plataforma — encurtadores próprios, cujo
                       destino ainda precisa ser resolvido. O core
                       compõe a UNIÃO das contribuições e a utiliza
                       para decidir se a resolução continua depois de
                       um redirecionamento. Distinto de
                       encurtadores_forca_get, que é quirk de
                       TRANSPORTE (o host não responde a HEAD); este
                       é conhecimento de RESOLUÇÃO (o host não é o
                       alvo). Os dois conjuntos coincidem com
                       frequência, mas a relação é factual, não
                       definicional — e por isso NÃO devem ser
                       unidos pelo core. None equivale a não
                       declarar; o core ignora.

      - hosts_campanha : frozenset[str] | None. Conjunto de hosts
                         cujas URLs afiliadas LONGAS caracterizam uma
                         página de campanha desta plataforma (ex.: a
                         landing de uma roleta, uma campanha sazonal).
                         Conhecimento de host de campanha, declarado
                         localmente. O core compõe a UNIÃO das
                         contribuições de todas as plataformas
                         registradas e a utiliza para derivar
                         tem_host_campanha e chave_campanha. Não
                         contém lógica de campanha. None equivale a
                         não declarar; o core ignora.

      - sinais_cashback : frozenset[str] | None. Conjunto de padrões
                          (regex) que, no texto desta plataforma,
                          sinalizam um post de cashback (ex.: a moeda
                          de fidelidade própria da plataforma). O core
                          compõe a UNIÃO das contribuições de todas as
                          plataformas e a utiliza para derivar
                          tem_sinal_cashback. Não contém lógica. None
                          equivale a não declarar; o core ignora.

      - hosts_container : frozenset[str] | None. Hosts cujas URLs
                          afiliadas LONGAS são CONTAINERS de vários
                          produtos (ex.: uma transmissão ao vivo com a
                          sacola de produtos). A URL identifica o
                          container, NUNCA o produto: o core não deixa
                          que ela, sozinha, junte ofertas de produtos
                          diferentes. Não contém lógica. None equivale
                          a não declarar; o core ignora.

      - paginas_genericas : frozenset[str] | None. Páginas da loja que
                          reúnem ofertas da loja INTEIRA (ex.: a página
                          geral de cupons), como `host/caminho`, sem
                          esquema, sem "www." e sem parâmetros. Vão no
                          texto de toda oferta, como link auxiliar
                          ("resgate todos os cupons desta página"): a
                          página não identifica a oferta. O core só
                          deixa que ela, SOZINHA, junte uma mensagem a
                          um post quando os dois são SÓ a página
                          (caso real 47696, 23/12/2026). Página de
                          campanha específica fica fora. Não contém
                          lógica. None equivale a não declarar; o core
                          ignora.

      - afiliacao_vigente : (Afiliacao) -> bool | None. Pura, sem I/O.
                            Diz se uma afiliação guardada no cache de
                            links ainda obedece ao contrato VIGENTE
                            desta plataforma. Existe porque o cache é
                            persistente e sobrevive a deploys: quando
                            a plataforma muda o que grava (por
                            exemplo, qual URL é a canônica), as
                            entradas antigas continuariam sendo
                            servidas para sempre. False faz o core NÃO
                            reutilizar a entrada e entregar a URL à
                            capacidade `afilia`, que decide como
                            atualizá-la. O core não sabe por que a
                            entrada deixou de valer — só pergunta.
                            None equivale a não declarar: toda entrada
                            em cache é reutilizada, como sempre.

      - identifica : async (url, sessao) -> IdentidadeProduto | None.
                     Identidade do produto SEM afiliar: só o que a
                     plataforma precisa ler para saber QUAL produto a URL
                     aponta (expandir o encurtador próprio, ler a página
                     intermediária), sem gerar link, sem credencial e sem
                     gravar o cache de links. Consumida pela curadoria
                     (aval de um canal que não publica). Deve chegar à
                     MESMA identidade que a afiliação usaria. None
                     equivale a não declarar: o core expande o encurtador
                     e aplica extrai_identidade, como sempre.

      - afilia_com_texto : async (url, sessao, texto) -> o mesmo que
                           `afilia`. A afiliação de uma URL cujo DESTINO
                           serve várias ofertas (ex.: a lista de um
                           afiliado, usada em mensagens de produtos
                           diferentes) e cuja canônica depende de QUAL
                           delas a mensagem anuncia. `texto` é o texto
                           limpo da mensagem; a plataforma decide o que
                           fazer com ele. Mesmas obrigações de `afilia`
                           (não propaga exceção; falha = AUSENTE). None
                           equivale a não declarar: o core chama
                           `afilia`, como sempre.

      - rotulo_link_produto : str | None. O rótulo PADRÃO do link de
                              PRODUTO desta plataforma no post (a linha
                              logo acima do link), qualquer que seja o
                              rótulo da fonte. Só para o link cuja
                              canônica é TipoLink.PRODUTO. Apresentação
                              declarada, sem lógica: a normalização o
                              entrega por link e a montagem decide onde
                              ele cabe. None equivale a não declarar: o
                              rótulo da fonte fica, como sempre.

    """
    # Identidade
    identificador:   str
    versao_contrato: int

    # Capacidades obrigatórias
    reconhece:         Callable[[str], bool]
    extrai_identidade: Callable[[str], IdentidadeProduto]
    afilia:            Callable[..., Awaitable[object]]   # -> Afiliacao | str | _Ausente

    # Capacidades opcionais
    requer_encurtamento:  bool = False
    encurtadores_forca_get: Optional[frozenset[str]] = None
    encurtadores: Optional[frozenset[str]] = None
    hosts_campanha:       Optional[frozenset[str]] = None
    sinais_cashback:      Optional[frozenset[str]] = None
    hosts_container:      Optional[frozenset[str]] = None
    paginas_genericas:    Optional[frozenset[str]] = None
    afiliacao_vigente:    Optional[Callable[["Afiliacao"], bool]] = None
    identifica:           Optional[Callable[..., Awaitable["IdentidadeProduto"]]] = None
    afilia_com_texto:     Optional[Callable[..., Awaitable[object]]] = None
    rotulo_link_produto:  Optional[str] = None
