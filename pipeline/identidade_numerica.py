"""
IDENTIDADE NUMÉRICA DO CUPOM SEM CÓDIGO — o benefício decide, o nome ajuda.

Responsabilidade ÚNICA: comparar os benefícios declarados de dois textos
(candidato × post) e dizer se eles se CONTRADIZEM, se são só COMPATÍVEIS ou
se a igualdade está PROVADA pelos números. Pura: sem banco, sem log, sem
relógio, sem rede. Quem decide a família é pipeline.familia.

A assinatura numérica de cada cupom é o `BeneficioDeclarado` do E4
(assunto_oferta.beneficios_declarados) mais o ESCOPO declarado na linha
dele (assunto_oferta.escopos_declarados): plataforma (de quem chama), tipo
(percentual, valor em R$, cashback), valor, piso, teto, compra máxima e
categoria — cada condição com o seu ESTADO (ausente | declarada | ambígua)
e o resíduo do que não foi lido. A comparação de cada par é a régua da
Frente M (cupom_lancamento._par), a mesma autoridade de sempre, com o
escopo por cima:

  · condição declarada dos dois lados e igual ........ compatível;
  · declarada de um lado só ........................... não separa;
  · declarada dos dois lados e diferente .............. CONFLITO;
  · ambígua ou resíduo diferente ...................... nunca "igual"
                                                       (nem ausência);
  · escopo dos dois lados sem palavra em comum ........ CONFLITO ("30% OFF
    em Beleza" × "30% OFF em Itens Automotivos"), salvo quando o valor
    completo declarado dos dois lados é igual (aí, dúvida — ver _par);
    com palavra em comum mas diferente ................ dúvida.

O NÚCLEO do cupom é (tipo, valor): "50% OFF", "R$ 20 OFF", "50% de
cashback". Núcleos sem nenhum em comum também são conflito — o próprio
valor é um campo declarado ("R$ 20 OFF" × "R$ 50 OFF em R$ 300").

COMPATÍVEL NÃO É PROVA. Medido nas 5 fontes (01/10–21/11, destinos reais
dos links): o mesmo número aparece na mesma hora em campanhas diferentes —
"Novo Cupom Shopee Tech, R$100 OFF em R$999" × "Shopee Figurinhas, ganhe
cupons de até R$ 100 OFF"; "Roleta + Cupom 50% OFF" (Nubank) × "Cupom 50%
Shopee VIP". `provado_pelos_numeros` só é verdade quando, além do núcleo
igual e de nenhum conflito, ao menos uma condição está DECLARADA dos dois
lados com o mesmo valor ("R$ 20 em R$ 60" × "R$ 20 em R$ 60"; "40% OFF,
limite R$ 300" × "40% OFF, limite R$ 300"; "30% OFF em Beleza" × "30% OFF
em Beleza"). A outra prova (página de campanha) é da família.
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Iterable, Tuple

from pipeline import cupom_lancamento
from pipeline.assunto_oferta import AMBIGUA, DECLARADA, escopos_declarados

CONFLITO, INCERTO, COMPATIVEL, SEM_DADOS = "conflito", "incerto", "compativel", "sem_dados"
_PAPEIS = ("piso", "teto", "compra_max")
_IGUAL, _DIFERENTE, _INCERTA = "igual", "diferente", "condicao_incerta"

# Nome de plataforma nunca é categoria ("Cupom R$ 20 em R$ 60 Amazon").
_PLATAFORMAS = frozenset().union(*cupom_lancamento._PALAVRAS_PLATAFORMA.values())


@dataclass(frozen=True)
class Cupom:
    """Um benefício declarado e o escopo (categoria) da linha dele."""
    b: object                 # assunto_oferta.BeneficioDeclarado
    escopo: frozenset         # radicais; vazio = AUSENTE

    @property
    def nucleo(self) -> tuple:
        return (self.b.tipo, self.b.valor)


@lru_cache(maxsize=1024)
def beneficios(texto: str, plat: str = "") -> tuple:
    """Os cupons que dizem algo do texto. Como cupom_lancamento._essenciais:
    a MENÇÃO sem condição e sem escopo de um núcleo que o mesmo texto
    detalha em outra linha sai ("Possível cupom 50% OFF Amazon ⏎ 50% OFF
    acima de R$80, limite R$50" é um cupom); o mesmo cupom escrito duas
    vezes conta uma vez. Diferente de lá, o escopo distingue: "30% OFF em
    Beleza" e "30% OFF em Itens Automotivos" são dois. Memoizado (o texto
    de um post vivo não muda entre uma mensagem e outra).

    Lê o TEXTO INTEIRO, não só a janela do cabeçalho de onde saem as chaves:
    a ausência de um cupom só prova alguma coisa quando o texto todo foi
    lido. Caso real: a lista "Cupons Amazon" do Promotom 114898 (19/11) traz
    o "Ganhe R$ 100 em compras acima de R$ 999" depois das 300 primeiras
    letras — pela janela, o avulso R$ 100/999 de outra fonte parecia outro
    cupom."""
    pares = [Cupom(b, e) for b, e in
             escopos_declarados(texto or "", _PLATAFORMAS, texto_inteiro=True)]

    def mencao(c):
        return cupom_lancamento._so_mencao(c.b) and not c.escopo

    detalhados = {c.nucleo for c in pares if not mencao(c)}
    fora = []
    for c in pares:
        if mencao(c) and c.nucleo in detalhados:
            continue
        if c not in fora:
            fora.append(c)
    return tuple(fora)


def nucleos(cs: Iterable) -> frozenset:
    """(tipo, valor) de cada cupom: "p"/"c" percentual/cashback, "v" R$."""
    return frozenset(c.nucleo for c in cs)


def _escopo(ex: frozenset, ey: frozenset) -> str:
    if not ex or not ey or ex == ey:
        return _IGUAL
    return _INCERTA if ex & ey else _DIFERENTE


def _condicao_igual_declarada(x: Cupom, y: Cupom) -> bool:
    """Piso, teto ou compra máxima DECLARADO dos dois lados com o mesmo valor."""
    for papel in _PAPEIS:
        cx, cy = getattr(x.b, papel), getattr(y.b, papel)
        if cx.estado == DECLARADA == cy.estado and cx.valor == cy.valor:
            return True
    return False


def _par(x: Cupom, y: Cupom) -> str:
    """igual | diferente | condicao_incerta — a régua da Frente M para piso,
    teto, compra máxima e resíduo, e o escopo por cima (conflito vence).

    Escopo sem palavra em comum é conflito SÓ quando nenhuma condição
    numérica declarada dos dois lados confirma o cupom: "30% OFF em Beleza"
    × "30% OFF em Itens Automotivos" (nada além do núcleo) são dois. Com o
    valor completo igual dos dois lados, a categoria escrita diferente é
    descrição, não prova — caso real (28/10 18:56, Mercado Livre): Promotom
    112084 "Cupom 35% OFF, Limite de R$ 200 em Hiigiene" × Fada 14128 e
    Samuel 123766 "Cupom 35% OFF, limite R$200 em Colgate" (a lista da
    Colgate é de higiene; a mesma régua do valor completo da V3). Aí fica
    dúvida: não separa o que já juntou, não junta o que não juntou."""
    r = cupom_lancamento._par(x.b, y.b)
    if r == _DIFERENTE:
        return r
    e = _escopo(x.escopo, y.escopo)
    if e == _DIFERENTE:
        if r == _IGUAL and _condicao_igual_declarada(x, y):
            return _INCERTA
        return e
    return _INCERTA if _INCERTA in (r, e) else _IGUAL


def _grupo(xs, ys) -> str:
    """O pareamento da Frente M (cupom_lancamento._grupo) com este _par:
    cada cupom do lado menor precisa de EXATAMENTE UM par igual do outro
    lado, cada par serve uma vez; qualquer cupom sem par possível →
    diferente; qualquer dúvida → incerta. Simétrica."""
    menor, maior = (xs, ys) if len(xs) <= len(ys) else (ys, xs)
    usados, incerto = set(), False
    for s in menor:
        rels = [_par(s, l) for l in maior]
        iguais = [j for j, r in enumerate(rels) if r == _IGUAL]
        if len(iguais) == 1 and iguais[0] not in usados:
            usados.add(iguais[0])
        elif iguais or _INCERTA in rels:
            incerto = True
        else:
            return _DIFERENTE
    return _INCERTA if incerto else _IGUAL


def _grupos(xs, ys) -> Tuple[set, set, dict]:
    nx, ny = nucleos(xs), nucleos(ys)
    rels = {}
    for n in nx & ny:
        gx = [c for c in xs if c.nucleo == n]
        gy = [c for c in ys if c.nucleo == n]
        rels[n] = (_grupo(gx, gy), gx, gy)
    return nx, ny, rels


def relacao(xs, ys) -> str:
    """conflito | incerto | compativel | sem_dados — os cupons de dois
    textos, cupom a cupom (lista × avulso, lista × lista).

      sem_dados  um dos lados não declarou benefício legível;
      conflito   nenhum núcleo em comum, ou um núcleo em comum com condição
                 ou escopo declarado diferente dos dois lados (um par igual
                 não esconde o conflito de outro cupom da lista);
      incerto    condição ambígua/resíduo, pareamento ambíguo, ou cupons a
                 mais dos DOIS lados (composições diferentes);
      compativel nada os separa — o que NÃO prova que são o mesmo cupom."""
    xs, ys = tuple(xs or ()), tuple(ys or ())
    if not xs or not ys:
        return SEM_DADOS
    nx, ny, rels = _grupos(xs, ys)
    if not rels or any(r == _DIFERENTE for r, _gx, _gy in rels.values()):
        return CONFLITO
    if (nx - ny) and (ny - nx):
        return INCERTO
    if any(r == _INCERTA for r, _gx, _gy in rels.values()):
        return INCERTO
    return COMPATIVEL


def provado_pelos_numeros(xs, ys) -> bool:
    """Compatível E algum cupom em comum com uma condição DECLARADA dos dois
    lados e igual (piso, teto, compra máxima ou o mesmo escopo). Sem isso,
    só o núcleo igual não prova nada (ver o cabeçalho)."""
    xs, ys = tuple(xs or ()), tuple(ys or ())
    if relacao(xs, ys) != COMPATIVEL:
        return False
    _nx, _ny, rels = _grupos(xs, ys)
    for _r, gx, gy in rels.values():
        for x in gx:
            for y in gy:
                if _par(x, y) != _IGUAL:
                    continue
                if (x.escopo and x.escopo == y.escopo) or _condicao_igual_declarada(x, y):
                    return True
    return False


def cupom_completo(cs) -> bool:
    """O texto declara UM cupom só, lido sem dúvida (sem resíduo, nenhuma
    condição ambígua) e com ao menos uma condição numérica DECLARADA (piso,
    teto ou compra máxima). "50% OFF" seco não é completo: o mesmo núcleo
    serve campanhas diferentes na mesma hora."""
    cs = tuple(cs or ())
    if len(cs) != 1 or cs[0].b.residuo:
        return False
    estados = [getattr(cs[0].b, p).estado for p in _PAPEIS]
    return AMBIGUA not in estados and DECLARADA in estados


def mesmo_cupom_completo(xs, ys) -> bool:
    """Prova AFIRMATIVA de que dois textos declaram o MESMO cupom: cada um é
    UM cupom completo (cupom_completo), com o mesmo núcleo, o mesmo escopo e
    cada condição no MESMO estado com o MESMO valor — declarada dos dois
    lados e igual, ou ausente dos dois. Pareamento único por construção (um
    cupom de cada lado).

    Mais estrita que as outras réguas, de propósito:
      relacao == COMPATIVEL   só diz que nada se contradiz ("40% OFF,
                              limite R$ 300" × "40% OFF" é compatível);
      provado_pelos_numeros   aceita condição declarada de UM lado só
                              ("50% acima de R$ 80" × "… limite R$ 50") —
                              prova da ponte, que ainda exige nomes, fonte,
                              páginas e candidato único;
      mesmo_cupom_completo    nenhuma condição a mais de um lado, nenhuma
                              leitura em dúvida, nenhuma lista. É a régua da
                              EVIDÊNCIA de página (familia.classe_da_pagina),
                              nunca uma prova de fusão sozinha."""
    xs, ys = tuple(xs or ()), tuple(ys or ())
    if not (cupom_completo(xs) and cupom_completo(ys)):
        return False
    x, y = xs[0], ys[0]
    if x.nucleo != y.nucleo or x.escopo != y.escopo:
        return False
    for papel in _PAPEIS:
        cx, cy = getattr(x.b, papel), getattr(y.b, papel)
        if cx.estado != cy.estado or (cx.estado == DECLARADA and cx.valor != cy.valor):
            return False
    return True


def resumo(cs) -> str:
    """Para o log: "p30[belez],v20/60" — sem texto, sem URL."""
    partes = []
    for c in cs or ():
        s = f"{c.b.tipo}{c.b.valor}"
        if c.b.piso.estado == DECLARADA:
            s += f"/{c.b.piso.valor}"
        if c.b.teto.estado == DECLARADA:
            s += f"^{c.b.teto.valor}"
        if c.b.compra_max.estado == DECLARADA:
            s += f"<{c.b.compra_max.valor}"
        if any(getattr(c.b, p).estado == AMBIGUA for p in _PAPEIS) or c.b.residuo:
            s += "?"
        if c.escopo:
            s += f"[{'+'.join(sorted(c.escopo))}]"
        partes.append(s)
    return ",".join(partes) or "-"
