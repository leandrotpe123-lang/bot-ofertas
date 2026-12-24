from __future__ import annotations
from pipeline.score_escala import midia_ruim
DESCONHECIDA = None
SEM_MIDIA = ""
PRESERVA_SEM_IMAGEM   = "PRESERVA/sem_imagem_nova"
PRESERVA_DESCONHECIDA = "PRESERVA/midia_desconhecida"
PRESERVA_NAO_REBAIXA  = "PRESERVA/nao_rebaixa"
PRESERVA_MESMA_CLASSE = "PRESERVA/mesma_classe"
TROCA_POST_SEM_MIDIA  = "TROCA/post_sem_midia"
TROCA_UPGRADE         = "TROCA/upgrade"
TROCA_FONTE_EDITOU = "TROCA/fonte_editou"
# [E4.0] Único motivo novo. Não substitui nenhum dos acima: eles
# continuam decidindo a POLÍTICA; este só reporta que a política
# autorizou uma troca que não tem delta e por isso não vira I/O.
PRESERVA_MIDIA_IGUAL  = "PRESERVA/midia_igual"
# [24423] Motivo da DECISÃO, não da política: o candidato REDUZ/PARCIAL
# não representa o que o post exibe, então não troca a imagem dele
# (decisao.decidir rebaixa a troca; a política acima fica intocada).
PRESERVA_COMPOSICAO   = "PRESERVA/composicao"
# [Caso 47696, 23/12/2026] A escrita transforma um post de CUPOM em produto
# (fato muda_natureza, entregue pela publicação): a imagem tem de ser a do
# produto. Sem ele, a TV LG foi ao principal com a imagem dos cards de cupom
# (post 47696). Só existe com o fato; sem ele, as seis saídas de sempre.
TROCA_NATUREZA        = "TROCA/natureza"
# [Caso 47696] Motivo da DECISÃO, como PRESERVA_COMPOSICAO: o texto do
# produto NÃO entra (descarte), então a imagem dele também não — o post de
# cupom nunca fica com a imagem de um produto.
PRESERVA_NATUREZA     = "PRESERVA/natureza"


def _regra_de_midia(imagem_nova, chat_novo, estado, is_edit=False,
                    msg_novo=None, muda_natureza=False):
    """A POLÍTICA. Nenhuma das seis saídas mudou de ordem ou de motivo.

    [Mídia/líder] TROCA/fonte_editou é a edição do LÍDER — a MENSAGEM
    cujo texto está no ar (`estado["lider_msg"]`, a mesma autoridade da
    Frente LIVE em decisao), não o canal. Outra mensagem do mesmo canal
    editada (01/10: a 17526 "Tech" trocou a imagem do post 24393 dos
    cupons 30/90) segue as regras de classe abaixo. `lider_msg` None =
    post legado: regra antiga, por canal.

    [Caso 47696] `muda_natureza` (a escrita faz do post de cupom um
    produto): o post COM imagem troca pela do produto — TROCA/natureza,
    antes das regras de líder e de classe: a imagem do cupom não fica num
    produto. Dono desconhecido e post sem imagem seguem as saídas de
    sempre (não há imagem de cupom conhecida para tirar). False (o padrão)
    = as seis saídas de sempre, na mesma ordem."""
    if not imagem_nova: return (False, PRESERVA_SEM_IMAGEM)
    dono = estado.get("midia_chat", DESCONHECIDA)
    if dono is DESCONHECIDA: return (False, PRESERVA_DESCONHECIDA)
    if dono == SEM_MIDIA: return (True, TROCA_POST_SEM_MIDIA)
    if muda_natureza: return (True, TROCA_NATUREZA)
    lider_msg = estado.get("lider_msg")
    if (is_edit and chat_novo == dono
            and (lider_msg is None or msg_novo == lider_msg)):
        return (True, TROCA_FONTE_EDITOU)
    nr, ar = midia_ruim(chat_novo), midia_ruim(dono)
    if nr and not ar: return (False, PRESERVA_NAO_REBAIXA)
    if not nr and ar: return (True, TROCA_UPGRADE)
    return (False, PRESERVA_MESMA_CLASSE)


def politica_midia(imagem_nova, chat_novo, estado, is_edit=False,
                   chave_nova="", chave_aceita="", msg_novo=None,
                   muda_natureza=False):
    """AUTORIDADE ÚNICA de mídia. Continua sendo esta função.

    [E4.0] GUARDA DE DELTA — não é política nova. A política roda
    primeiro, intacta; a guarda só responde à pergunta seguinte:
    "a troca autorizada mudaria alguma coisa?". Quando a mídia
    candidata JÁ É a mídia aceita naquele post, não há delta e a
    troca não vira escrita no Telegram.

    Fica AQUI, e não no chamador, porque decisao._com_midia rebaixa
    permite_substituir e exigir_imagem a partir deste retorno: uma
    guarda aplicada depois deixaria o fallback delete+repost
    reintroduzir a mídia pela porta dos fundos.

    Qualquer chave ausente ("") ⇒ NÃO SEI ⇒ resultado da política,
    sem alteração. A guarda nunca inventa igualdade.
    """
    troca, motivo = _regra_de_midia(
        imagem_nova, chat_novo, estado, is_edit, msg_novo, muda_natureza)
    if troca and chave_nova and chave_aceita and chave_nova == chave_aceita:
        return (False, PRESERVA_MIDIA_IGUAL)
    return (troca, motivo)
