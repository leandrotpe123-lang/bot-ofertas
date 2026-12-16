"""
Canais — em qual canal cada post VIVE (decisão do dono, 15/12/2026).

"No meu canal de promoção, só vai passar produto … os cupons sem código,
com código, as campanhas lá da Amazon … vai sair tudo no de cupom … e o de
cupom não passa produto." Antes, o post da linha da Fada saía nos DOIS
canais (o principal era o dono e o de cupons, uma cópia —
pipeline.espelho_cupons): o mesmo cupom aparecia duas vezes.

O QUE MUDA: só ONDE o post vive. Família, identidade, decisão, score,
montagem e afiliação continuam iguais — o post é o mesmo post lógico de
sempre. Ele vive num canal só, escolhido pela NATUREZA do que exibe (a
mesma classificação do canal de cupons: espelho_cupons._eh_do_canal):
  · a linha da Fada (cupom com e sem código, campanha da loja, lista,
    cashback, texto) → canal de cupons;
  · o resto (produto, produto com cupom, live, vitrine…) → principal.
O post que muda de natureza muda de canal (pipeline.publicacao_aplicadores).

A CHAVE DO POST: todo o sistema identifica o post pelo id da mensagem
(post_estado.msg_id_dest e quem aponta para ele). O id do canal de cupons
é de OUTRA numeração e colidiria com posts antigos do principal. Por isso
o post do canal de cupons tem a chave NEGATIVA (-id da mensagem de lá); o
do principal, a positiva (o id de sempre). A chave é opaca para o banco,
os locks (ordem crescente continua total) e a família; só a fronteira com
o Telegram a traduz (pipeline.saida, pipeline.post_apagado).

A chave -1 (a mensagem 1 do canal de cupons) nunca é post: a mensagem 1
de um canal é a de serviço da criação dele. A convergência usa -1 como o
post HIPOTÉTICO da auditoria (convergencia.auditar_composicao).

Sem CANAL_CUPONS (ou igual ao principal), tudo vive no principal — como
antes, sem o espelho.

DESLIGAR A SEPARAÇÃO (CANAIS_SEPARADOS=0, lida em espelho_cupons.iniciar):
volta o modo anterior — o post novo nasce no principal e o da linha da Fada
ganha a cópia no canal de cupons (pipeline.espelho_cupons). É a volta
atrás SEM código. A ROTA continua: o post que já vive no canal de cupons
(chave negativa) segue editado e apagado lá; só a regra de ONDE NASCE o
post novo e a mudança de canal (`separados`) desligam.

MUDANÇA DE CANAL PENDENTE (pipeline.transferencia): o post cuja mensagem
antiga JÁ saiu do Telegram (exclusão provada) mas cujo banco ainda não
trocou de chave segue com a chave antiga no banco; o DESVIO (`desviar`)
leva toda a fronteira com o Telegram (`canal`, `real`, `de_cupons`,
`entidade`) para a mensagem que EXISTE, até a transferência fechar. Sem
desvio, `canal_da_chave`/`id_da_chave` (o lugar escrito na chave) e
`canal`/`real` coincidem.

Folha do grafo de imports (só config): pipeline.saida, espelho_cupons e
post_apagado importam daqui sem ciclo. O canal de cupons é LIGADO por
espelho_cupons.iniciar (`ligar`) e não se desliga no encerramento: o
post do canal de cupons continua editável e apagável até o fim.
"""
from __future__ import annotations

from typing import Optional

import config

__all__ = ["PRINCIPAL", "CUPONS", "ligar", "cupons_ligado", "separados", "de_cupons",
           "canal", "chave", "real", "entidade", "nome", "canal_da_chave",
           "id_da_chave", "desviar", "desfazer_desvio", "efetiva", "desviado"]

PRINCIPAL = "principal"
CUPONS = "cupons"

_CUPONS = {"entidade": None, "separar": False}
# chave antiga → chave nova: transferência com o antigo já apagado e o
# banco ainda sem a troca (pipeline.transferencia). Só memória do processo;
# no boot, transferencia.carregar refaz a partir do banco.
_DESVIO: dict = {}


def ligar(entidade_cupons, separar: bool = True) -> None:
    """O canal de cupons em uso (como em CANAL_CUPONS), ou None: desligado.
    `separar` False: o modo anterior (cópia), com a rota mantida."""
    _CUPONS["entidade"] = entidade_cupons
    _CUPONS["separar"] = bool(separar)


def cupons_ligado() -> bool:
    """Há canal de cupons para onde ROTEAR o post de chave negativa."""
    return _CUPONS["entidade"] is not None


def separados() -> bool:
    """A REGRA do lugar está valendo: o post novo nasce no canal da natureza
    dele e muda de canal quando ela muda."""
    return _CUPONS["entidade"] is not None and _CUPONS["separar"]


def desviar(antiga, nova) -> None:
    """A mensagem da chave `antiga` já saiu; o post está na de `nova`."""
    _DESVIO[int(antiga)] = int(nova)


def desfazer_desvio(antiga) -> None:
    try:
        _DESVIO.pop(int(antiga), None)
    except (TypeError, ValueError):
        return


def desviado(chave_post) -> bool:
    try:
        return int(chave_post) in _DESVIO
    except (TypeError, ValueError):
        return False


def efetiva(chave_post):
    """A chave cuja mensagem EXISTE: a nova, durante uma transferência
    pendente; senão, a própria."""
    try:
        return _DESVIO.get(int(chave_post), chave_post)
    except (TypeError, ValueError):
        return chave_post


def _negativa(chave_post) -> bool:
    try:
        return int(chave_post) < 0
    except (TypeError, ValueError):
        return False


def canal_da_chave(chave_post) -> str:
    """O canal escrito na chave (sem o desvio)."""
    return CUPONS if _negativa(chave_post) else PRINCIPAL


def id_da_chave(chave_post) -> int:
    """O id da mensagem escrito na chave (sem o desvio)."""
    return abs(int(chave_post))


def de_cupons(chave_post) -> bool:
    """O post desta chave vive no canal de cupons?"""
    return _negativa(efetiva(chave_post))


def canal(chave_post) -> str:
    """O canal onde o post vive (com o desvio)."""
    return canal_da_chave(efetiva(chave_post))


def chave(canal_post: str, msg_id) -> int:
    """A chave do post cuja mensagem é `msg_id` no `canal_post`."""
    mid = int(msg_id)
    return -mid if canal_post == CUPONS else mid


def real(chave_post) -> int:
    """O id da mensagem no canal onde o post vive (com o desvio)."""
    return id_da_chave(efetiva(chave_post))


def entidade(canal_ou_chave):
    """O destino do Telegram de um canal (PRINCIPAL/CUPONS) ou de uma chave
    de post. None: o canal de cupons não está ligado."""
    c = canal_ou_chave if canal_ou_chave in (PRINCIPAL, CUPONS) else canal(canal_ou_chave)
    return _CUPONS["entidade"] if c == CUPONS else config.GRUPO_DESTINO


def nome(canal_ou_chave) -> str:
    """Para o log: o nome do canal (sem @)."""
    e: Optional[object] = entidade(canal_ou_chave)
    return str(e).lstrip("@") if e is not None else "cupons(desligado)"
