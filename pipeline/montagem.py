"""Camada 5 — Montagem: texto formatado, imagem e dataclass MensagemMontada."""
#
# Implementação: pipeline.montagem_texto (renderização do texto) e
# pipeline.montagem_imagem (obtenção da imagem). Este arquivo retém o
# ORQUESTRADOR, e reexporta montar_texto e preparar_imagem_tg para
# preservar a acessibilidade que já existia. O CONTRATO de saída
# (MensagemMontada) mora em pipeline.mensagem_montada (S4) e segue
# acessível por aqui: é o mesmo objeto.
from __future__ import annotations

from pipeline.mensagem_normalizada import MensagemNormalizada
from pipeline.mensagem_montada import MensagemMontada
from pipeline.montagem_imagem import _resolver_imagem, preparar_imagem_tg
from pipeline.montagem_texto import montar_texto


# ─────────────────────────────────────────────────────────────────
# ENTRYPOINT
# ─────────────────────────────────────────────────────────────────

async def montar(
    norm: MensagemNormalizada,
) -> MensagemMontada:
    """[E5.0] Monta o TEXTO. NÃO materializa a imagem.

    `imagem` nasce None e só deixa de ser None no ponto único de
    materialização (`materializar_imagem`), invocado pela publicação
    DEPOIS da decisão. Antes desta frente o download acontecia aqui,
    antes de existir qualquer decisão — e era pago inteiro por todo
    evento que terminava em PRESERVA.

    Continua async: o contrato com o orquestrador não muda."""

    texto = montar_texto(norm)

    return MensagemMontada(
        msg_id=norm.msg_id,
        chat=norm.chat,
        plat=norm.plat,
        sku=norm.sku,
        texto=texto,
        imagem=None,
        mapa=norm.mapa,
        msg_id_origem=norm.msg_id,
    )


# ─────────────────────────────────────────────────────────────────
# [E5.0] PONTO ÚNICO DE MATERIALIZAÇÃO
# ─────────────────────────────────────────────────────────────────

async def materializar_imagem(norm: MensagemNormalizada,
                              referencia: bool = False) -> object:
    """FACHADA ÚNICA de materialização dos bytes da imagem.

    [Foto direto, 17–21/12/2026] `referencia=True` SÓ na publicação nova
    (Portão B): NADA é baixado aqui — volta uma
    pipeline.foto_da_fonte.FotoDaFonte; a foto comum vai direto da fonte e
    o download vira o plano B da saída, chamado só quando a legenda cabe
    (texto que não cabe sai só texto, sem baixar). O Portão A (troca de
    imagem de post publicado) não passa `referencia` e segue com os bytes
    — a REDECISÃO abaixo continua valendo só para ele.

    É a única função do sistema autorizada a chamar o resolvedor
    (`montagem_imagem._resolver_imagem`), que permanece inalterado —
    esta frente NÃO cria um segundo resolver.

    Recusa a materialização quando não há mídia candidata, e devolve
    None nesse caso. None também é o resultado de qualquer falha do
    resolvedor (timeout, retorno vazio, buffer inválido): a distinção
    entre `norm.tem_midia` (o Telegram TEM mídia) e `montada.imagem`
    (os bytes EXISTEM) é preservada, e quem chama é obrigado a tratar
    o None — na TROCA, redecidindo com `midia_candidata=False`.

    Tolera `norm is None` porque o caminho de publicação nova é
    alcançável sem normalizada."""
    if norm is None or not norm.tem_midia:
        return None
    return await _resolver_imagem(norm, referencia=referencia)
    
