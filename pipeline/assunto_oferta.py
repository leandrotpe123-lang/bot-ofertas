# pipeline/assunto_oferta.py — DESCRIÇÃO DA OFERTA DECLARADA NO POST
#
# Responsabilidade ÚNICA: dado o cabeçalho do post (janela de
# _ESCOPO_BENEFICIO chars), descrever a OFERTA — seu benefício, seu
# tema de campanha, se há preço de item e se o benefício é de loja.
#
# A janela de análise é parâmetro INTERNO deste módulo: as três
# funções que a usam moram todas aqui. Ela não atravessa fronteira
# e não é reexportada.
#
# NÃO classifica espécie de assunto (cupom/cashback/evento): isso é
# pipeline.assunto_especie. Não importa aquele módulo, nem é
# importado por ele. Não conhece _KW_CUPOM nem _KW_EVENTO. CONSOME de
# utils.cupom a evidência ESTRUTURAL de item de cupom
# (linha_e_item_de_cupom) — recorte de linha, não vocabulário.
#
# Camada PURA: zero I/O. As regex NÃO saem daqui; o contrato público
# da camada é reexportado por pipeline.assunto.
#
# Extraído de pipeline.assunto sem qualquer alteração de comportamento.
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import Optional
from pipeline.assunto_especie import eh_agenda_de_cupons
from pipeline.estado_evento import _RE_RETORNO
from utils.cupom import linha_declara_cupom, linha_e_item_de_cupom

# ── C3.1: DESCRITOR DE BENEFÍCIO — identidade do cupom SEM CÓDIGO ──
# Cupom com código usa o código. Cupom sem código precisa de uma
# identidade ESTÁVEL — nunca o hash do texto, que erra nos dois sentidos:
# colapsa distintos ("20% OFF" e "15% OFF" viram a mesma alma, pois _alma
# normaliza percentuais) e separa iguais (reordenação muda o hash).
#
# O descritor é COMPOSTO e CANÔNICO: todos os sinais presentes, sempre na
# mesma ordem (pct → vlr → frete → 1acompra). A mesma oferta descrita de
# formas diferentes produz a MESMA chave.
#
# Vocabulário UNIVERSAL de e-commerce — zero conhecimento de marketplace.
# Um marketplace novo funciona automaticamente.
# \b impede casar SUBSTRING de número maior: sem ele, "1050%" casaria
# "050" (=50) e passaria na guarda de intervalo — lixo disfarçado de válido.
_RE_BEN_PCT = re.compile(r'\b(\d{1,3})\s?%')
_RE_BEN_VLR = re.compile(r'R\$\s?(\d[\d.]*)', re.I)
_RE_BEN_FRETE = re.compile(r'\bfrete\b', re.I)
_RE_BEN_1A_COMPRA = re.compile(
    r'\bprimeir[ao]\s+compra\b|\b1[ªa]\s+compra\b|'
    r'\bnovos?\s+usu[aá]rios?\b|\bnovas?\s+contas?\b',
    re.I,
)
# Valor precedido de condição de MÍNIMO não é benefício — é restrição.
# "Cupom R$30 OFF acima de R$150" → o benefício é R$30; R$150 é condição.
_RE_BEN_CONDICAO = re.compile(
    r'(?:acima\s+de|a\s+partir\s+de|em\s+compras\s+(?:de|acima)|'
    r'min(?:imo)?\.?\s+(?:de)?|nas?\s+compras?\s+de|para\s+compras\s+de)'
    r'\s*R?\$?\s?\d',
    re.I,
)

_ESCOPO_BENEFICIO = 300
_PCT_MIN, _PCT_MAX = 1, 100


def _pct_do_beneficio(texto: str) -> Optional[int]:
    """Primeiro percentual VÁLIDO (1..100). A regex aceita até 3 dígitos
    para cobrir "100% OFF"; a guarda de intervalo descarta lixo ("999%")
    sem invalidar um percentual legítimo que venha depois no texto."""
    for m in _RE_BEN_PCT.finditer(texto):
        valor = int(m.group(1))
        if _PCT_MIN <= valor <= _PCT_MAX:
            return valor
    return None


def _vlr_do_beneficio(texto: str, tem_pct: bool) -> Optional[str]:
    """Valor em R$ que seja BENEFÍCIO (não condição de mínimo).
    Se já há percentual, qualquer R$ no texto é condição, não benefício."""
    if tem_pct:
        return None
    for m in _RE_BEN_VLR.finditer(texto):
        antes = texto[max(0, m.start() - 30):m.start()]
        if _RE_BEN_CONDICAO.search(antes + m.group(0)):
            continue
        return m.group(1).replace(".", "")
    return None

def beneficio_do_cupom(texto: str) -> str:
    """[F-C4 / INV-E2] REBAIXADA a extratora de ESTADO: benefício é
    atributo evolutivo da campanha, nunca identidade. A identidade da
    campanha sem código é o TEMA (tema_da_campanha). Mantida para
    exibição/score e para o futuro INV-E4 fino (F-C5).
    Descritor CANÔNICO e ESTÁVEL do benefício de um cupom SEM código.

    É a IDENTIDADE do cupom quando não há código extraível — nunca o hash
    do texto. Composto (todos os sinais) e em ordem fixa, para que a mesma
    oferta descrita de formas diferentes produza a MESMA chave.

    Retornos: 'pct:20' | 'vlr:30' | 'frete' | '1acompra' |
              'pct:15+frete' | 'vlr:30+1acompra' | 'geral'

    'geral' é o bucket CONSERVADOR e consciente: cupom sem benefício
    identificável ("Novo Cupom Shopee"). Cupons genéricos da mesma
    plataforma convergem nele dentro da janela. Se em produção ele passar
    a unificar ofertas distintas com frequência, deve ser refinado com
    sinais adicionais — mantendo a natureza genérica, sem regra de
    marketplace.
    """
    t = texto[:_ESCOPO_BENEFICIO]
    partes: list[str] = []

    pct = _pct_do_beneficio(t)
    if pct is not None:
        partes.append(f"pct:{pct}")

    vlr = _vlr_do_beneficio(t, tem_pct=pct is not None)
    if vlr:
        partes.append(f"vlr:{vlr}")

    if _RE_BEN_FRETE.search(t):
        partes.append("frete")
    if _RE_BEN_1A_COMPRA.search(t):
        partes.append("1acompra")

    return "+".join(partes) if partes else "geral"

_RE_ESCOPO_LOJA = re.compile(
    r"\b(em\s+tudo|todo\s+o\s+site|site\s+(?:todo|inteiro)|no\s+app|"
    r"acima\s+de\s+r?\$|para\s+compras\s+de|"
    r"sem\s+(?:valor\s+)?m[ií]nimo|primeira\s+compra)\b", re.I)

# Preço DE ITEM: "por R$249" / "R$1.799" — um valor que NÃO é desconto
# (sem OFF/desconto grudado). É o sinal de que o post vende o item (R1).
_RE_PRECO_ITEM = re.compile(
    r"(?:\bpor\s+)?r\$\s*\d{1,3}(?:[.,]\d{3})*(?:[.,]\d{2})?"
    r"(?!\s*(?:de\s+)?(?:off|desc))", re.I)
_RE_DESC_VAL = re.compile(
    r"r\$\s*\d+[.,]?\d*\s*(?:de\s+)?(?:off|desc)", re.I)
# O VALOR DO CUPOM sem a palavra OFF: "Cupom R$ 20 em R$ 60 Amazon"
# (Promotom 114324/114412, 13–14/11). O R$ 20 é o que o cupom vale, não o
# preço de um item; com o link-veículo de um produto, contado como preço,
# o cupom virava post do PRODUTO (mesma classe do BLACKPRIME15, 17/11).
# O grupo 1 é o valor: é a posição que tem_preco_de_item descarta. Só na
# MESMA linha: "use o cupom⏎⏎R$ 38" (Promotom 109503, o azeite) é o preço
# do produto, não o valor do cupom.
_RE_CUPOM_VAL = re.compile(
    r"\bcupo(?:m|ns)[^\S\n]+(?:de[^\S\n]+)?(r\$[^\S\n]*\d+[.,]?\d*)", re.I)


# ══════════ CONDIÇÃO DO BENEFÍCIO — PONTO ÚNICO DE EVOLUÇÃO ══════════
# [F-C6] Hipótese de implementação.
# Derivada do corpus observado em produção.
# Se validada, poderá originar uma regra oficial do MB.
#   "Valor monetário usado como CONDIÇÃO para o benefício (compra
#    mínima ou limite do desconto) não deve ser interpretado como
#    preço do produto."
# O CONCEITO é o que importa; as formas abaixo são apenas como os
# grupos o escrevem hoje. Toda evolução de vocabulário acontece AQUI —
# em nenhum outro ponto do código.
#
# Cada forma implementada tem evidência em mensagem real de produção:
_COND_PISO = (          # piso: compra mínima para o cupom valer
    "em",               # Shopee/Amazon: "R$129 OFF em R$599: AQU3C808AF"
    "acima de",         # Mercado Livre: "R$100 OFF acima de R$899"
    # [18/11] Cupom com link-veículo virava post do PRODUTO porque a
    # condição não era reconhecida e contava como preço de item:
    "em compras de",    # Fada 2482: "R$ 200 OFF em compras de R$1.100"
    "em compras +",     # Samuel 120658: "5% OFF a mais em compras + R$ 80.00"
    "a partir de",      # Promotom 105426: "15% OFF em compras a partir de …"
    "a partir",         # Samuel 110022: "10% OFF em compras a partir R$ 800.00"
    "compra mínima",    # Fada 2789: "20% OFF compra mínima R$30, limitado a R$300"
    "compra minima",    #   idem, sem acento
    "mínimo",           # Fada 679: "R$8 OFF mínimo R$50"
    "minimo",           #   idem, sem acento
)
_COND_TETO = (          # teto: desconto máximo concedido
    "limite",           # ML/Shopee: "15% OFF acima de R$79, limite R$60"
    "até",              # Magalu/Pelando: "20% OFF até R$ 500: PELANDO20"
    "ate",              #   idem, sem acento
    "limite de",        # Samuel 110930: "15% OFF acima de R$ 79, limite de R$ 80"
    "limitado a",       # Promotom 114525 (17/11): "15% OFF adicional em compras,
                        #   limitado a R$ 300.00: BLACKPRIME15"; Samuel 126058
    "limitada a",       #   idem, feminino
)
_RE_COND_BENEFICIO = re.compile(
    r"\b(?:" + "|".join(re.escape(f).replace(r"\ ", r"\s+")
                        for f in _COND_PISO + _COND_TETO)
    + r")\s*(r?\$)", re.I)


def _condicoes_do_beneficio(t: str) -> set:
    """Posições dos valores que são CONDIÇÃO de um benefício.
    O marcador (piso/teto) só qualifica quando há benefício ANTES dele
    na mesma linha — a condição é *do benefício*. Sem benefício, "em
    R$899" é preço ("sai em R$899"), não compra mínima. Fidelidade ao
    conceito, sem ampliar vocabulário."""
    pos = set()
    base = 0
    for linha in t.splitlines(keepends=True):
        for m in _RE_COND_BENEFICIO.finditer(linha):
            antes = linha[:m.start()]
            if (_RE_BEN_PCT.search(antes) or _RE_DESC_VAL.search(antes)
                    or _RE_CUPOM_VAL.search(antes)
                    or _RE_BEN_FRETE.search(antes)):
                pos.add(base + m.start(1))
        base += len(linha)
    return pos


def _faixas_de_item_cupom(t: str, codigos=()) -> list:
    """Intervalos [inicio, fim) das linhas que são ITEM DE CUPOM.

    [F-C6] Terceira forma do mesmo conceito. Numa linha cuja ESTRUTURA
    é a de um item de cupom, todo valor monetário pertence ao cupom —
    um é o benefício, o outro é a sua condição. Nenhum descreve o preço
    de um produto. Vale mesmo sem o literal OFF, que é o que as duas
    formas anteriores (_RE_DESC_VAL e _COND_PISO/_COND_TETO) exigiam.

    A evidência estrutural é SOBERANIA de utils.cupom
    (linha_e_item_de_cupom). Este módulo CONSOME o predicado; não redefine o
    padrão nem passa a conhecer vocabulário de palavra-chave.

    Exclusão POR LINHA: preço de produto em qualquer outra linha
    continua contando normalmente.

    `codigos` (os T0 da mensagem): a linha que declara um deles com
    marcador de desconto também é item de cupom, qualquer que seja o
    separador (utils.cupom.linha_declara_cupom). Vazio: só a forma
    "…: COD", exatamente como antes.
    """
    faixas = []
    base = 0
    for linha in t.splitlines(keepends=True):
        if linha_e_item_de_cupom(linha) or linha_declara_cupom(linha, codigos):
            faixas.append((base, base + len(linha)))
        base += len(linha)
    # LISTA, não linha solta. "Fone R$ 199: JBL10" é ambíguo — pode ser
    # produto com cupom. Duas ou mais linhas com a mesma forma são uma
    # tabela de cupons. Abaixo de dois, nada é excluído e a leitura
    # anterior prevalece.
    return faixas if len(faixas) >= 2 else []


def tem_preco_de_item(t: str, codigos=()) -> bool:
    """Existe valor R$ que seja preço do PRODUTO — isto é, que não seja
    desconto (OFF), condição do benefício (piso/teto), nem valor de uma
    linha estruturalmente reconhecida como item de cupom? `codigos`:
    ver _faixas_de_item_cupom."""
    descontos = ({m.start() for m in _RE_DESC_VAL.finditer(t)}
                 | {m.start(1) for m in _RE_CUPOM_VAL.finditer(t)})
    condicoes = _condicoes_do_beneficio(t)
    itens_cupom = _faixas_de_item_cupom(t, codigos)
    for m in _RE_PRECO_ITEM.finditer(t):
        if any(ini <= m.start() < fim for ini, fim in itens_cupom):
            continue
        if any(abs(m.start() - d) <= 4 for d in descontos):
            continue
        if any(abs(m.start() - c) <= 2 for c in condicoes):
            continue
        return True
    return False


def beneficio_e_de_loja(texto: str, codigos=()) -> bool:
    """
    Discriminador R1×R2 — executa a TABELA do MB ratificado:
      · escopo-loja explícito ("em tudo", "no app", "acima de R$",
        "sem mínimo", "1ª compra") + benefício (%, R$-OFF, frete) → LOJA
      · benefício de desconto SEM preço de item no post → LOJA
        (o MB: "X% OFF ... sem preço de item → R2"; nada vende o item)
      · qualquer preço de item presente e sem escopo → dúvida → ITEM
        (zona cinzenta ratificada: prevalece o produto)
    O dono desta regra é o MB — este código apenas a executa.
    `codigos`: ver _faixas_de_item_cupom.
    """
    t = texto[:_ESCOPO_BENEFICIO]
    beneficio = bool(_RE_BEN_PCT.search(t) or _RE_BEN_VLR.search(t)
                     or _RE_BEN_FRETE.search(t))
    if not beneficio:
        return False
    if _RE_ESCOPO_LOJA.search(t):
        return True
    return not tem_preco_de_item(t, codigos)


_TEMAS_CAMPANHA = {
    # forma escrita → chave canônica. Vocabulário é DETALHE DE
    # IMPLEMENTAÇÃO (MB INV-E3): evolui por observação de produção sem
    # alterar o princípio "elemento textual mais estável da campanha".
    "vip": "vip",
    "moeda": "moeda", "moedas": "moeda",
    "frete gratis": "frete", "frete grátis": "frete",
    "aniversario": "aniversario", "aniversário": "aniversario",
    "relampago": "relampago", "relâmpago": "relampago",
    "primeira compra": "primeira_compra",
    "assinante": "assinante", "assinantes": "assinante",
}
_RE_TEMA_CAMPANHA = re.compile(
    r"\b(vip|moedas?|frete\s+gr[aá]tis|anivers[aá]rio|rel[aâ]mpago|"
    r"primeira\s+compra|assinantes?)\b", re.I)


def tema_da_campanha(texto: str, plat: str = "") -> str:
    """
    [F-C4] Identidade da campanha SEM código (INV-E3): o elemento
    textual mais estável — o nome que as fontes repetem ao falar da
    mesma campanha. Sem tema reconhecível → "geral" (bucket temporal
    da plataforma; tolerância conservadora ratificada, R5).
    Números NUNCA entram (INV-E2: limites/percentuais são estado).

    [Cupom sem código] Dois níveis, nesta ordem:
      1. NOME DECLARADO no título (`nome_declarado`) — só com `plat`;
      2. vocabulário legado sobre o escopo do benefício (intocado).
    Sem `plat`, só o nível 2: exatamente o comportamento anterior.

    [Agenda] Antes dos dois: a AGENDA de cupons por horário
    (assunto_especie.eh_agenda_de_cupons) é "hora-hora", o nome que as
    próprias fontes dão a ela ("Cupons Shopee de hora em hora"), qualquer
    que seja o título. Caso real (12/12/2026): a mesma agenda na Fada dos
    Cupons 19395 e no Samuel 132851 (título "…de hora em hora" →
    `hora-hora`) e na Promotom 117435 (título "Evento 12.12 Shopee, começa
    meia-noite" → `evento`): a mesma oferta tem de ter a mesma identidade.
    Para a Fada e o Samuel nada muda — o título já dava `hora-hora`.
    """
    if eh_agenda_de_cupons(texto):
        return "hora-hora"
    if plat:
        nome = nome_declarado(texto, plat)
        if nome:
            return nome
    m = _RE_TEMA_CAMPANHA.search(texto[:_ESCOPO_BENEFICIO])
    if not m:
        return "geral"
    bruto = re.sub(r"\s+", " ", m.group(1).lower())
    return _TEMAS_CAMPANHA.get(bruto, "geral")


# ══════════ CUPOM SEM CÓDIGO — NOME DECLARADO DA CAMPANHA ══════════
# Incidente 01/10 00:00: Fidelidade, Tech e "R$30/R$90" — campanhas
# distintas, sem código — caíram todas em `cupb|geral` porque o nome
# delas não está no vocabulário fechado acima. As fontes DECLARAM o nome
# no título ("Novos Cupons Shopee Fidelidade (APP)", "Novo Cupom Shopee
# Tech"); o que falta é reconhecer a declaração.
#
# A pergunta é estrutural — "este título DECLAROU um nome?" — e só
# depois vem a chave. Cada palavra do título é de UMA classe; nome é o
# que SOBRA quando todas as outras saem:
#   plataforma ........ o próprio `plat` (pode vir separado: "mercado livre")
#   substantivo cupom . cupom, cupons, cupão, cuponzão
#   moldura ........... novidade, estado, urgência, chamada, horário
#   reativação ........ vocabulário CANÔNICO (estado_evento._RE_RETORNO)
#                       + a família de "renovar"
#   benefício/valor ... R$, %, OFF, número, limite, mínimo, desconto
#   qualificador ...... entre parênteses: "(APP)", "(Site)"
#   conectivo ......... de, em, para, nos, ...
# Declarou nome ⇔ sobram de 1 a 3 palavras de ≥ 3 letras. Nada sobrou →
# genérico. Mais de 3 → prosa ou título de produto, não nome.
# A chave é a sobra INTEIRA (nunca "a primeira palavra"): Black Friday ≠
# Black Week, Clube Fidelidade ≠ Fidelidade. Na dúvida, não funde.
#
# Vocabulário é DETALHE DE IMPLEMENTAÇÃO (mesma doutrina de
# _TEMAS_CAMPANHA): cada entrada tem evidência no corpus Shopee de
# 31/08–01/10 (Fada, Samuel, Promotom, Fumotom).
_NOME_CUPOM = frozenset({"cupom", "cupons", "cupao", "cuponzao", "cupoes"})
_NOME_MOLDURA = frozenset({
    # novidade / estado
    "novo", "nova", "novos", "novas", "liberado", "liberada", "liberados",
    "liberadas", "ativo", "ativa", "ativos", "ativas", "exclusivo",
    "exclusiva", "exclusivos", "confirmado", "confirmados", "disponivel",
    "disponiveis", "geral",
    # urgência / chamada
    "esgotando", "ultima", "ultimo", "chance", "vai", "sair", "comecou",
    "comeca", "lembrando", "lembrete", "alerta", "atencao", "corre",
    "urgente", "imperdivel", "resgate", "resgata", "aqui",
    # horário
    "hoje", "agora", "amanha", "meia", "noite", "partir", "horas",
    # canal de resgate / autorreferência do grupo
    "app", "site", "link", "links", "nosso", "nossa", "nossos", "nossas",
    # família de "renovar" (fora do vocabulário canônico de retorno)
    "renovado", "renovada", "renovados", "renovadas", "renova", "renovar",
    "renovou",
    # [Chamada não é nome] Verbo de soltura, quantidade, continuidade e
    # convite a testar: dizem COMO a fonte anuncia, nunca QUAL é a
    # campanha. Como nome, erram nos dois sentidos — medido em produção:
    #   · duplica: 21/11 10:25, "Liberou mais cupons! Cupom R$ 20 em R$ 60
    #     Amazon" (Promotom 115073) → `liberou-mais`, post 40026; 34 s
    #     depois, o MESMO cupom, "🔥 mais cupons! …" (Samuel 128846) →
    #     `mais`, post 40027, com os mesmos dois links publicados;
    #   · funde: dois cupons Amazon diferentes com a mesma chamada ("mais
    #     cupons! R$ 20 em R$ 60" × "Mais cupons! R$ 50 em R$ 250"; "Ainda
    #     ativo! R$ 15/100" × "… R$ 40/300") casam pela âncora `mais`/`ainda`
    #     e o segundo cupom some do canal — a Amazon não tem a Frente M.
    # Sem a chamada, sobra o que a fonte declarou: o nome de verdade, a
    # assinatura do benefício (`v:20-60`) ou o genérico.
    # Corpus (31/08–10/11): "Liberou mais cupons!" (Promotom 115073),
    # "LIBEROU! CUPOM DE FRETE GRÁTIS SHOPEE" (Fada 846); "Mais cupons
    # Amazon" (Promotom 113100), "Mais Cupons Mercado Livre" (Promotom
    # 110799); "Ainda ativo! Cupom Amazon APP" (Fada 13002), "Cupom Shopee
    # ainda Ativo" (Samuel 121620), 54 títulos — o mesmo "ainda" que a
    # Frente M já tira da comparação; "SAIU CUPOM SHOPEE" (Fada 2586, 54
    # títulos); "Ativou! Cupom Amazon APP" (Fada 13450, 17 títulos);
    # "Tentem agora! Cupom Amazon" (Promotom 105092), "testem Cupom Amazon"
    # (Promotom 105418).
    # Fora, de propósito: aviso de cupom que AINDA vai sair ("próximo",
    # "possível", "provável", "tem", "libera 17h") — a regra do teaser é
    # decisão pendente do dono.
    "liberou", "mais", "ainda", "saiu", "ativou", "tentem", "testem",
})
_NOME_CONECTIVO = frozenset({
    "de", "do", "da", "dos", "das", "em", "no", "na", "nos", "nas", "para",
    "pra", "com", "por", "ate", "e", "o", "a", "os", "as", "um", "uma",
    "seu", "sua",
})
# Benefício, percentual e valor/limite NUNCA viram nome (INV-E2).
_RE_NOME_VALOR = re.compile(
    r"r\$\s*\d[\d.,]*|\d+\s*%|\b\d+(?:[.,/]\d+)*\b|"
    r"\b(?:off|limite|limitad[oa]|acima|minimo|desconto|descontos|"
    r"cashback)\b")
# Data de EVENTO ("9.9", "10.10"): é o nome quando nada mais sobra
# ("CUPONS RENOVADOS! 9.9 SHOPEE"). Não é valor: não tem R$ nem %.
_RE_NOME_EVENTO = re.compile(r"(?<![\d$])\b(\d{1,2}\.\d{1,2})\b(?![.,]?\d|\s*%)")
_NOME_MIN_LETRAS = 3
_NOME_MAX_PALAVRAS = 3


def _sem_acento(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", s)
                   if unicodedata.category(c) != "Mn")


def _linha_titulo(texto: str) -> str:
    """1ª linha não vazia. Espaço duplo também encerra o título: há
    fonte que cola o corpo no título sem quebra de linha."""
    for linha in (texto or "").split("\n"):
        if linha.strip():
            return re.split(r"\s{2,}", linha.strip())[0]
    return ""


def nome_declarado(texto: str, plat: str) -> str:
    """Nome de campanha DECLARADO no título, ou "" se não houver.

    Responde primeiro "o título declarou um nome?" — e só então gera a
    chave. Portão: o título é cabeçalho de campanha da PRÓPRIA
    plataforma (cita `plat`); sem isso não há declaração."""
    plat = _sem_acento((plat or "").lower())
    if not plat:
        return ""
    t = _sem_acento(_linha_titulo(texto).lower())
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"\([^)]*\)", " ", t)
    # a plataforma pode vir com separação ("mercado livre")
    re_plat = re.compile(r"\b" + r"[\s\-_.]*".join(map(re.escape, plat)) + r"\b")
    if not re_plat.search(t):
        return ""
    t = re_plat.sub(" ", t)
    # [Destino comum] CONDIÇÃO do benefício não é nome: "Cupom Amazon R$40
    # OFF em compras acima de R$199" (Fada 18660, Samuel 128150, 16/11)
    # dava o nome `compras` e separava o cupom BLACK40 do evento "Ganhe
    # R$ 40 off em compras acima de R$ 199" da MESMA página. Sai com as
    # formas que a leitura de condições reconhece, antes dos valores.
    t = _sem_condicoes(t)
    # valor monetário sai ANTES da busca de evento: "R$ 9.90" não é 9.9
    t = re.sub(r"r\$\s*\d[\d.,]*", " ", t)
    eventos = _RE_NOME_EVENTO.findall(t)
    t = _RE_RETORNO.sub(" ", t)
    t = _RE_NOME_VALOR.sub(" ", t)
    sobra = [w for w in re.findall(r"[a-z]+", t)
             if len(w) >= _NOME_MIN_LETRAS
             and w not in _NOME_CUPOM
             and w not in _NOME_MOLDURA
             and w not in _NOME_CONECTIVO]
    if not sobra:
        return eventos[0] if eventos else ""
    if len(sobra) > _NOME_MAX_PALAVRAS:
        return ""
    # o nome que JÁ era tema legado mantém a chave de sempre
    return _TEMAS_CAMPANHA.get(" ".join(sobra), "-".join(sobra))


# ══════════ CUPOM SEM CÓDIGO E SEM NOME — ASSINATURA DO BENEFÍCIO ══════════
# Sem código e sem nome declarado, o que a fonte declara da campanha é o
# BENEFÍCIO: "R$30 OFF em R$299", "20% OFF limitado a R$20". No corpus,
# a mesma campanha traz os MESMOS valores em todos os grupos (FADA =
# SAMUEL = PROMOTOM em 100% dos pares); campanhas simultâneas diferem
# justamente neles (30/299 × 10/119 × 20%-lim-20 na mesma madrugada).
#
# Cada cupom declarado vira UMA assinatura, como cada código vira uma
# chave. É ÂNCORA FRACA (cupb), com a semântica de sempre: encontra a
# família por overlap; nunca é identidade estrutural (Frente 8).
# Refina INV-E2 no molde do cashback (`cash|<pct>`): o valor segue
# sendo ESTADO onde há nome ou código; aqui é o único discriminante.
_RE_ASS_PAR = re.compile(
    r"r\$\s*(\d[\d.,]*)\s*off\s*(?:em\s+compras\s+acima\s+de|acima\s+de|em)"
    r"\s*r\$\s*(\d[\d.,]*)")
_RE_ASS_PCT = re.compile(
    r"\b(\d{1,3})\s*%\s*off"
    r"(?:\s*,?\s*(?:limite|limitad[oa]\s+a)\s*(?:de\s+)?r\$\s*(\d[\d.,]*))?")
_RE_ASS_VLR = re.compile(r"r\$\s*(\d[\d.,]*)\s*off")
# [Destino comum] O benefício escrito como a página da campanha o escreve,
# sem "OFF": "Ganhe R$ 100 em compras acima de R$ 999" (Promotom 114559,
# PSP da Amazon, 18/11), "Exclusivo Prime: Ganhe R$ 25 em compras a partir
# de R$ 80" (Fada 15571), "Ganhe R$ 20 na próxima compra" (Fumotom 42490).
_GANHE = r"\b(?:ganhe|economize)\s+r\$\s*(\d[\d.,]*)"
# "Cupom R$ 20 em R$ 60 Amazon" (Promotom 114324 e 114412, Samuel 127764 —
# 13 e 14/11): o valor do cupom e o mínimo, sem "OFF". Só na MESMA linha
# ([^\S\n] = espaço que não é quebra): "Cupom R$ 20 ⏎ em R$ 60" não é par —
# a leitura das condições (_ler_beneficios) é por linha e as duas camadas
# têm de concordar.
_RE_ASS_CUPOM_PAR = re.compile(
    r"\bcupom[^\S\n]+(?:de[^\S\n]+)?r\$[^\S\n]*(\d[\d.,]*)[^\S\n]+"
    r"(?:em|acima[^\S\n]+de)[^\S\n]+r\$[^\S\n]*(\d[\d.,]*)")
_RE_ASS_GANHE = re.compile(
    _GANHE + r"\s+(?:em|na|nas|no)\s+(?:sua\s+)?(?:compras?|proxima)"
    r"(?:\s+(?:acima|a\s*partir)\s+de\s*r\$\s*(\d[\d.,]*))?")
# "Cupom Shopee 20/69" no título: R$20 OFF em R$69. O mínimo maior que
# o dobro do desconto separa da data ("30/09").
_RE_ASS_ABREV = re.compile(r"(?<![\d/.,])(\d{1,4})/(\d{2,5})(?![\d/])")


def _valor(bruto: str) -> str:
    """Valor canônico: "R$ 1.299" = "R$1299"; "69,90" = "69.9"."""
    v = bruto.strip(".,")
    if re.fullmatch(r"\d{1,3}(?:\.\d{3})+", v):
        v = v.replace(".", "")
    v = v.replace(",", ".")
    try:
        n = float(v)
    except ValueError:
        return v
    return str(int(n)) if n == int(n) else f"{n:g}"


def assinatura_do_beneficio(texto: str) -> tuple:
    """Assinaturas dos cupons declarados no escopo do benefício, em
    ordem canônica: `v:<desconto>-<mínimo>`, `p:<pct>[-<limite>]` e,
    só sem nenhuma das duas, `v:<desconto>`. Vazio = nada declarado.

    [E4] O `<limite>` do percentual vem da leitura de condições
    (beneficios_declarados) quando o padrão curto não o pegou: "20% OFF
    acima de R$199, limite R$50" passa a ser `p:20-50`, a mesma chave de
    "20% OFF, Limite de R$ 50 OFF". O portão do percentual é o de sempre
    ("% OFF"); só o teto DECLARADO entra no `<limite>`.

    [E4, revisão de segurança] O que a leitura NÃO resolveu — resíduo não
    lido ("limie R$ 300", inclusive na linha colada) ou papel ambíguo — vai
    como sufixo `?…` (_marca_de_incerteza): "20% OFF ⏎ limie R$ 300" é
    `p:20?r$300`, nunca o `p:20` do "20% OFF" seco de outra fonte. Texto
    lido por inteiro não muda de chave."""
    t = _sem_acento(texto[:_ESCOPO_BENEFICIO].lower())
    lidos = {b.posicao: b for b in _ler_beneficios(_sem_linha_cortada(t, texto))}
    ass = {f"v:{_valor(m.group(1))}-{_valor(m.group(2))}"
           + _marca_de_incerteza(lidos.get(m.start()))
           for m in _RE_ASS_PAR.finditer(t)}
    for m in _RE_ASS_CUPOM_PAR.finditer(t):
        ass.add(f"v:{_valor(m.group(1))}-{_valor(m.group(2))}"
                + _marca_de_incerteza(lidos.get(m.start(1) - _recuo_moeda(t, m.start(1)))))
    for m in _RE_ASS_GANHE.finditer(t):
        ass.add((f"v:{_valor(m.group(1))}-{_valor(m.group(2))}" if m.group(2)
                 else f"v:{_valor(m.group(1))}")
                + _marca_de_incerteza(lidos.get(m.start(1) - _recuo_moeda(t, m.start(1)))))
    for a, b in _RE_ASS_ABREV.findall(_sem_acento(_linha_titulo(texto))):
        if int(a) >= 5 and int(b) > 2 * int(a):
            ass.add(f"v:{a}-{b}")
    for m in _RE_ASS_PCT.finditer(t):
        p, lim = m.group(1), m.group(2)
        if not _PCT_MIN <= int(p) <= _PCT_MAX:
            continue
        b = lidos.get(m.start(1))
        if lim:
            chave = f"p:{p}-{_valor(lim)}"
        elif b is not None and b.teto.estado == DECLARADA:
            chave = f"p:{p}-{b.teto.valor}"
        else:
            chave = f"p:{p}"
        ass.add(chave + _marca_de_incerteza(b))
    if not ass:
        ass = {f"v:{_valor(m.group(1))}" + _marca_de_incerteza(lidos.get(m.start()))
               for m in _RE_ASS_VLR.finditer(t)}
    return tuple(sorted(ass))


def _marca_de_incerteza(b) -> str:
    """[E4] O que a leitura do benefício NÃO resolveu, como sufixo estável da
    assinatura: `?` + o resíduo não lido e os papéis ambíguos.

    A assinatura é âncora fraca: duas mensagens com a mesma chave caem na
    mesma família por sobreposição, ANTES de a régua de lançamento julgar.
    "20% OFF" e "20% OFF limie R$ 300" davam as duas `p:20`; a família as
    unia e a dúvida da régua não tinha mais como separar. Com a marca, a
    dúvida não sobrepõe nada — e o MESMO texto ilegível dos dois lados
    continua com a mesma chave."""
    if b is None:
        return ""
    partes = list(b.residuo)
    for papel in ("piso", "teto", "compra_max"):
        c = getattr(b, papel)
        if c.estado == AMBIGUA:
            partes.append(f"{papel}:{c.valor.replace('|', ',')}")
    return "?" + "+".join(sorted(partes)) if partes else ""


# ══════════ CONDIÇÕES DO BENEFÍCIO DECLARADO — piso, teto, compra máxima ══════════
# [E4] Auditoria de identidade (replay de 03–09/11/2026): a assinatura
# perdia o teto, e ninguém lia o mínimo, nos formatos reais de Fada e
# Samuel:
#   "20% OFF acima de R$199, limite R$50"   → `p:20`    (Fada, Samuel)
#   "20% OFF, Limite de R$ 50 OFF"          → `p:20-50` (Promotom)
#   "30% OFF em R$ 1, Limite de R$ 500 OFF" → `p:30`    (Promotom)
# Em 108 códigos percentuais publicados por 2+ fontes naquela semana, 49
# divergiam só por isso. E quem compara tratava a condição PERDIDA como
# AUSENTE, e ausente é compatível.
#
# Cada benefício declarado vira um registro com as suas condições e o
# ESTADO de cada uma:
#   AUSENTE    o texto não fala dela;
#   DECLARADA  falou, com um valor só;
#   AMBIGUA    falou dois valores diferentes para o mesmo papel.
# E o `residuo`: o que a cláusula tem de valor em R$, ou de palavra de
# condição com número, que a leitura não soube atribuir ("limie R$ 300",
# "limite 150", "limitado a 25,00"). Com resíduo, o benefício é
# `nao_reconhecido`: falha de leitura NUNCA vira ausência. O resíduo vai
# normalizado — o MESMO resíduo dos dois lados (o mesmo texto) não separa.
#
# Papéis — o mesmo conceito de _COND_PISO/_COND_TETO, com as formas que
# aparecem no corpus das 5 fontes (10.504 percentuais, ago/2024–nov/2026):
#   piso        compra mínima: "acima de R$79", "acima R$279", "em R$ 149",
#               "a partir (de) R$ 800", "em compras + R$ 250", "compra
#               mínima R$ 20", "comprando mais de R$ 49", "sem mínimo" (0)
#   teto        desconto máximo: "limite (de) R$ 50 (OFF)", "(limitado a
#               R$20)", "máx de R$ 50 OFF", "MÁXIMO DE R$10", "até R$ 500"
#   compra_max  teto da COMPRA, não do desconto: "em compras até R$ 800",
#               "em produtos de até R$800" (Magalu); "entre R$599 e
#               R$2.000" declara piso e compra_max
# A condição pertence ao benefício anterior na mesma linha (ou ao seguinte,
# se vier antes de todos). Numa linha só dela, só quando a linha COMEÇA por
# ela ("(limitado a R$20)" logo abaixo do benefício): "Frete grátis acima
# de R$19" numa linha própria é outro benefício, e "Assine Meli+, a partir
# de R$ 9,90" não é condição de cupom nenhum.
AUSENTE, DECLARADA, AMBIGUA = "ausente", "declarada", "ambigua"
PERCENTUAL, CASHBACK, VALOR = "p", "c", "v"


@dataclass(frozen=True)
class Condicao:
    estado: str = AUSENTE
    valor: str = ""          # canônico (_valor); AMBIGUA: "a|b"


@dataclass(frozen=True)
class BeneficioDeclarado:
    tipo: str                # PERCENTUAL | CASHBACK | VALOR (em R$)
    valor: str               # "20" (%) ou "30" (R$), canônico
    piso: Condicao = Condicao()
    teto: Condicao = Condicao()
    compra_max: Condicao = Condicao()
    residuo: tuple = ()      # o que a leitura não interpretou, normalizado
    # onde o número do benefício começa no escopo normalizado; só liga a
    # leitura ao padrão curto da assinatura, não descreve a oferta
    posicao: int = field(default=0, compare=False)

    @property
    def nao_reconhecido(self) -> bool:
        return bool(self.residuo)


_NUM_COND = r"(\d{1,3}(?:\.\d{3})+(?:,\d{1,2})?|\d+(?:[.,]\d{1,2})?)"
_MOEDA_COND = r"r\$\s*" + _NUM_COND
_OFF_COND = r"(?:\s*(?:de\s+)?(?:off|desconto)\b)?"
# Ordem = prioridade: a forma mais específica consome o trecho primeiro.
_FORMAS_CONDICAO = tuple((papel, re.compile(rx)) for papel, rx in (
    ("compra_max", r"\b(?:em|nas?|para)\s+(?:compras?|produtos?)\s+"
                   r"(?:de\s+)?ate\s*" + _MOEDA_COND),
    ("entre", r"\bentre\s*" + _MOEDA_COND + r"\s*e\s*" + _MOEDA_COND),
    ("piso", r"\b(?:acima\s+(?:de\s+)?|a\s*partir\s+(?:de\s+)?|"
             r"(?:em|nas?|para)\s+compras?\s+(?:acima\s+)?de|"
             r"(?:comprando|compras?)\s+(?:de\s+)?mais\s+de|"
             r"em\s+compras\s*\+\s*|"
             r"(?:valor\s+|compra\s+|pedidos?\s+)?min(?:imo|ima)?\b\.?\s*(?:de\s+)?|"
             r"pedidos?\s+(?:acima\s+)?de)\s*" + _MOEDA_COND),
    ("teto", r"\b(?:limite|limitad[oa]s?|max(?:imo)?|teto|desconto\s+maximo)"
             r"\b\.?\s*(?:(?:a|de|em|com)\s+)?(?:ate\s*)?(?:de\s+)?"
             + _MOEDA_COND + _OFF_COND),
    # "até R$ N": teto do benefício a que pertence — ou, com OFF e sem
    # benefício a que pertencer, o próprio benefício (_ler_beneficios)
    ("ate", r"\bate\s*" + _MOEDA_COND + _OFF_COND),
    ("piso", r"\bem\s*" + _MOEDA_COND),
))
_RE_SEM_MINIMO = re.compile(r"\bsem\s+(?:valor\s+)?minimo\b")
_RE_ANCORA_PCT = re.compile(r"(?<![\d.,])(\d{1,3})\s*%")
_RE_ANCORA_VLR = re.compile(_MOEDA_COND + r"\s*(?:de\s+)?(?:off|desconto)\b")
_RE_MOEDA_SOLTA = re.compile(_MOEDA_COND)
# "ganhe R$ N em compras" e "cupom R$ N em R$ M", sem OFF (ver
# _RE_ASS_GANHE e _RE_ASS_CUPOM_PAR): o valor é benefício
_RE_ANCORA_GANHE = re.compile(
    r"\b(?:ganhe|economize)\s+r\$\s*" + _NUM_COND
    + r"(?=\s+(?:em|na|nas|no)\s+(?:sua\s+)?(?:compras?|proxima))")
_RE_ANCORA_CUPOM_VALOR = re.compile(          # a mesma linha que _RE_ASS_CUPOM_PAR
    r"\bcupom[^\S\n]+(?:de[^\S\n]+)?r\$[^\S\n]*" + _NUM_COND
    + r"(?=[^\S\n]+(?:em|acima[^\S\n]+de)[^\S\n]+r\$)")
# moeda que não é "R$" ("RF$ 500", "US$ 50", "$ 50"): a leitura não a
# entende — é resíduo, nunca condição e nunca ausência
_RE_MOEDA_ESTRANHA = re.compile(r"(?<![a-z0-9$])(?!r\$)[a-z]{0,3}\$\s*\d[\d.,]*")
_RE_CONDICAO_NUA = re.compile(
    r"\b(?:limite|limitad[oa]|acima\s+de|minimo|max(?:imo)?)\b\.?\s*"
    r"(?:(?:de|a)\s+)?\d+(?:[.,]\d+)*")   # o número INTEIRO: "a 1000" ≠ "a 1500"
_RE_OFF = re.compile(r"\b(?:off|desconto)\b")
_RE_INICIO = re.compile(r"[a-z0-9]")
_RE_LINHA_CONDICAO = re.compile(
    r"^[^a-z0-9]*(?:limite|limitad[oa]|max(?:imo)?|minimo|valido|acima)\b")
_RE_CASHBACK_APOS = re.compile(r"^\s*(?:de\s+)?(?:cashback|de\s+volta)")
_PAPEIS = ("piso", "teto", "compra_max")


def _condicao(valores: list) -> Condicao:
    distintos = sorted(set(valores))
    if not distintos:
        return Condicao()
    if len(distintos) == 1:
        return Condicao(DECLARADA, distintos[0])
    return Condicao(AMBIGUA, "|".join(distintos))


def _fragmento(bruto: str) -> str:
    """Resíduo normalizado: "R$ 1.299" = "r$1299"; o resto sem espaços."""
    m = re.fullmatch(_MOEDA_COND, bruto)
    return "r$" + _valor(m.group(1)) if m else re.sub(r"\s+", "", bruto)


def _sem_linha_cortada(t: str, texto: str) -> str:
    """O escopo sem a última linha quando o corte de _ESCOPO_BENEFICIO cai
    no MEIO dela: "🎟 R$ 70 O" (o "FF" ficou fora) não é benefício nem
    resíduo — é a janela que cortou. Medido no corpus: as linhas ilegíveis
    coladas a um benefício eram, quase todas, esse corte."""
    if (len(texto or "") > _ESCOPO_BENEFICIO and texto[_ESCOPO_BENEFICIO] != "\n"
            and "\n" in t):
        return t[:t.rfind("\n")]
    return t


def _ler_beneficios(t: str) -> tuple:
    """Leitura sobre o escopo JÁ normalizado (minúsculo, sem acento).

    Linha SEM benefício próprio: a condição reconhecida só gruda no
    benefício anterior quando a linha começa por ela (_RE_LINHA_CONDICAO).
    Valor que a leitura não reconhece ("limie R$ 300") numa linha COLADA ao
    bloco do benefício — sem linha em branco entre eles — é resíduo desse
    benefício: nunca condição, nunca ausência. Depois de uma linha em
    branco começa outro bloco, e nada gruda por proximidade."""
    lidos, ultimo, base = [], None, 0
    linha_do_bloco = None          # índice da última linha do bloco de `ultimo`
    for i, linha in enumerate(t.split("\n")):
        ocupado, conds, ancoras, ates = [], [], [], []

        def livre(ini, fim):
            return all(fim <= a or ini >= b for a, b in ocupado)

        for papel, rx in _FORMAS_CONDICAO:
            for m in rx.finditer(linha):
                if not livre(m.start(), m.end()):
                    continue
                ocupado.append((m.start(), m.end()))
                if papel == "entre":
                    conds.append((m.start(), "piso", _valor(m.group(1))))
                    conds.append((m.start(), "compra_max", _valor(m.group(2))))
                elif papel == "ate":
                    conds.append((m.start(), "teto", _valor(m.group(1))))
                    if _RE_OFF.search(m.group(0)):
                        ates.append((m.start(), linha.index("r$", m.start()),
                                     m.end(), _valor(m.group(1))))
                else:
                    conds.append((m.start(), papel, _valor(m.group(1))))
        for m in _RE_SEM_MINIMO.finditer(linha):
            if livre(m.start(), m.end()):
                ocupado.append((m.start(), m.end()))
                conds.append((m.start(), "piso", "0"))
        for m in _RE_ANCORA_VLR.finditer(linha):
            if livre(m.start(), m.end()):
                ancoras.append([m.start(), m.end(), VALOR, _valor(m.group(1))])
        for m in (*_RE_ANCORA_GANHE.finditer(linha),
                  *_RE_ANCORA_CUPOM_VALOR.finditer(linha)):
            ini = m.start(1) - _recuo_moeda(linha, m.start(1))
            if livre(ini, m.end(1)):
                ancoras.append([ini, m.end(1), VALOR, _valor(m.group(1))])
        for m in _RE_ANCORA_PCT.finditer(linha):
            if _PCT_MIN <= int(m.group(1)) <= _PCT_MAX and livre(m.start(), m.end()):
                tipo = (CASHBACK if _RE_CASHBACK_APOS.match(linha[m.end():])
                        else PERCENTUAL)
                ancoras.append([m.start(), m.end(), tipo, m.group(1)])
        # Linha DE CONDIÇÃO: começa por ela ("acima de R$ 99", "até R$ 50
        # OFF", "pedido mínimo R$ 99", "sem mínimo"…) — a condição é do
        # benefício anterior. Condição no MEIO de uma linha com assunto
        # próprio ("Assine Meli+ a partir de R$ 9,90", "🚚 Frete grátis
        # acima de R$ 79") não é do cupom.
        inicio = _RE_INICIO.search(linha)
        de_condicao = bool(_RE_LINHA_CONDICAO.match(linha)) or bool(
            conds and inicio and min(c[0] for c in conds) == inicio.start())
        if not ancoras and ates and not (de_condicao and ultimo is not None):
            # "Shopee Figurinhas, ganhe cupons de até R$ 100 OFF": nenhum
            # benefício na linha nem bloco a que o "até" pertença — o "até
            # R$ N OFF" É o benefício (valor N), e não some
            for ini, moeda, fim, valor in ates:
                conds.remove((ini, "teto", valor))
                ancoras.append([moeda, fim, VALOR, valor])
        ancoras.sort()
        ocupado.extend((a[0], a[1]) for a in ancoras)
        achados = [dict(pos=base + a[0], tipo=a[2], valor=a[3], piso=[],
                        teto=[], compra_max=[], residuo=[]) for a in ancoras]

        def dono(pos):
            antes = [b for a, b in zip(ancoras, achados) if a[0] <= pos]
            if antes:
                return antes[-1]
            if achados:
                return achados[0]
            return ultimo if de_condicao else None

        colada = ultimo is not None and linha_do_bloco == i - 1
        grudou = False
        for pos, papel, valor in conds:
            d = dono(pos)
            if d is not None:
                d[papel].append(valor)
                grudou = grudou or not achados
        if achados or conds:
            for rx in (_RE_MOEDA_SOLTA, _RE_CONDICAO_NUA, _RE_MOEDA_ESTRANHA):
                for m in rx.finditer(linha):
                    if livre(m.start(), m.end()):
                        d = dono(m.start())
                        if d is not None:
                            d["residuo"].append(_fragmento(m.group(0)))
                            grudou = grudou or not achados
        elif colada:
            # linha colada ao benefício, sem benefício e sem condição lida:
            # o valor que ela traz é do bloco, e a leitura não o entendeu
            for rx in (_RE_MOEDA_SOLTA, _RE_CONDICAO_NUA, _RE_MOEDA_ESTRANHA):
                for m in rx.finditer(linha):
                    ultimo["residuo"].append(_fragmento(m.group(0)))
                    grudou = True
        lidos.extend(achados)
        if achados:
            ultimo, linha_do_bloco = achados[-1], i
        elif grudou:
            linha_do_bloco = i
        base += len(linha) + 1
    return tuple(BeneficioDeclarado(
        tipo=d["tipo"], valor=d["valor"], piso=_condicao(d["piso"]),
        teto=_condicao(d["teto"]), compra_max=_condicao(d["compra_max"]),
        residuo=tuple(sorted(set(d["residuo"]))), posicao=d["pos"])
        for d in lidos)


def _recuo_moeda(t: str, pos: int) -> int:
    """Quantos caracteres antes de `pos` (o número) começa o "r$"."""
    i = t.rfind("r$", 0, pos)
    return pos - i if i >= 0 else 0


def _sem_condicoes(t: str) -> str:
    """O título (normalizado) sem os trechos que são CONDIÇÃO de benefício:
    as formas de _FORMAS_CONDICAO e o "sem mínimo"."""
    for _papel, rx in _FORMAS_CONDICAO:
        t = rx.sub(" ", t)
    return _RE_SEM_MINIMO.sub(" ", t)


def beneficios_declarados(texto: str) -> tuple:
    """Benefícios declarados no escopo do benefício, cada um com piso, teto
    e compra máxima e o estado de cada condição (AUSENTE | DECLARADA |
    AMBIGUA), mais o `residuo` não interpretado. Pura. Ver o bloco acima."""
    t = _sem_acento((texto or "")[:_ESCOPO_BENEFICIO].lower())
    return _ler_beneficios(_sem_linha_cortada(t, texto))


# ══════════ [Identidade numérica] ESCOPO DECLARADO DE CADA BENEFÍCIO ══════════
# O número sozinho não separa categorias: "Cupons Amazon ⏎ 30% OFF em Beleza
# ⏎ 30% OFF em Itens Automotivos" (Promotom 110729, Samuel 119230, Fada
# 17561 — 05/10, a mesma lista da Mega Oferta Prime) são DOIS cupons de 30%.
# Sem nome declarado (o título não cita a plataforma), os dois liam o mesmo
# benefício — piso, teto e compra máxima ausentes — e a régua os dava iguais.
#
# O ESCOPO é a categoria que a própria linha do benefício declara DEPOIS
# dele, pela preposição: "30% OFF em Beleza", "R$ 30 OFF em R$ 150 em Moda",
# "50% OFF no mais barato levando 2". Só o trecho do benefício até o
# próximo benefício da mesma linha; sem link, sem parêntese, sem as
# condições já lidas (piso, teto, compra máxima), sem valores. Sobra o
# conjunto de palavras (radical: plural e gênero não separam). Conjunto
# vazio = AUSENTE — nunca "sem categoria": a fonte só não escreveu.
#
# Fora, de propósito: o título ("Shopee Figurinhas, ganhe cupons de até
# R$ 100 OFF" — o nome é da régua de nome) e a chamada antes do benefício
# ("Liberou mais cupons! R$ 20 em R$ 60"). Palavras genéricas de escopo
# (produtos, itens, selecionados, compras, lojas…) não declaram categoria.
_RE_ESCOPO_PREP = re.compile(r"\b(?:em|no|na|nos|nas)\s+(.*)$")
_RE_ESCOPO_LIXO = re.compile(
    r"https?://\S+|\([^)]*\)|r\$\s*\d[\d.,]*|\d+\s*%|\d+")
_ESCOPO_GENERICO = frozenset({
    "off", "desconto", "descontos", "cashback", "volta", "reais", "real",
    "valor", "valores", "minimo", "limite", "limitado", "limitada", "acima",
    "produto", "produtos", "item", "itens", "selecionado", "selecionada",
    "selecionados", "selecionadas", "compra", "compras", "pedido", "pedidos",
    "loja", "lojas", "site", "todo", "toda", "todos", "todas", "tudo",
    "varios", "diversos", "categoria", "categorias", "pagina", "carrinho",
    "frete", "gratis", "primeira", "usar", "use", "aplicar", "resgatar",
})


def _radical_escopo(w: str) -> str:
    w = re.sub(r"s$", "", w)
    return re.sub(r"[ao]$", "", w)


def _palavras_de_escopo(trecho: str, fora: frozenset) -> frozenset:
    t = _RE_ESCOPO_LIXO.sub(" ", _sem_condicoes(trecho))
    m = _RE_ESCOPO_PREP.search(t)
    if not m:
        return frozenset()
    return frozenset(
        _radical_escopo(w) for w in re.findall(r"[a-z]+", m.group(1))
        if len(w) >= _NOME_MIN_LETRAS and w not in fora)


def leitura_completa(texto: str) -> bool:
    """[Identidade numérica] A janela do cabeçalho (as primeiras
    _ESCOPO_BENEFICIO letras, de onde saem as chaves de valor) cobriu TODOS
    os benefícios do texto? False quando o resto do texto — a partir da
    primeira linha não lida — ainda declara benefício. Casos reais: a lista
    "Cupons Amazon" do Promotom 114898 (19/11) tem o "Ganhe R$ 100 em
    compras acima de R$ 999" depois da janela; a Mega Oferta Prime (Promotom
    110729) PUBLICADA, com os links convertidos, deixa "30% OFF em Itens
    Automotivos" fora dela. Chave que não nasceu da lista inteira não prova
    que um cupom NÃO está na lista. Linhas de produto com preço ("= R$ 7")
    não são benefício e não contam."""
    texto = texto or ""
    if len(texto) <= _ESCOPO_BENEFICIO:
        return True
    t = _sem_linha_cortada(
        _sem_acento(texto[:_ESCOPO_BENEFICIO].lower()), texto)
    if "\n" in t:
        resto = "\n".join(texto.split("\n")[t.count("\n") + 1:])
    else:
        resto = texto[_ESCOPO_BENEFICIO:]
    return not _ler_beneficios(_sem_acento(resto.lower()))


def escopos_declarados(texto: str, plataformas: frozenset = frozenset(),
                       texto_inteiro: bool = False) -> tuple:
    """((BeneficioDeclarado, escopo), …) na ordem de beneficios_declarados;
    `escopo` é o frozenset de radicais da categoria declarada na linha do
    benefício, vazio quando AUSENTE. `plataformas`: nomes de plataforma a
    tirar ("amazon", "mercado"…). Pura. Ver o bloco acima.

    `texto_inteiro`: lê o texto TODO, não só a janela do cabeçalho
    (_ESCOPO_BENEFICIO) — a comparação de identidade numérica precisa de
    todos os cupons de uma lista longa; as chaves continuam da janela."""
    if texto_inteiro:
        t = _sem_acento((texto or "").lower())
    else:
        t = _sem_linha_cortada(
            _sem_acento((texto or "")[:_ESCOPO_BENEFICIO].lower()), texto)
    bs = _ler_beneficios(t)
    fora = (_NOME_CUPOM | _NOME_MOLDURA | _NOME_CONECTIVO | _ESCOPO_GENERICO
            | frozenset(plataformas))
    posicoes = sorted({b.posicao for b in bs})
    out = []
    for b in bs:
        ini = b.posicao
        fim_linha = t.find("\n", ini)
        fim = len(t) if fim_linha < 0 else fim_linha
        prox = [p for p in posicoes if ini < p < fim]
        if prox:
            fim = prox[0]
        out.append((b, _palavras_de_escopo(t[ini:fim], fora)))
    return tuple(out)
