"""
Contrato — MensagemMontada: a saída da montagem.

Só dados: o post pronto para ir ao canal (texto renderizado, imagem e
mapa de links), com os ids da mensagem de origem. Não renderiza texto,
não baixa imagem, não fala com o Telegram.

Quem produz: pipeline.montagem.montar (a imagem nasce None; só
pipeline.montagem.materializar_imagem a preenche, chamada pela
publicação depois da decisão, via dataclasses.replace).
Quem consome: pipeline.publicacao (decide e aplica) e pipeline.saida (o
I/O do canal, que só precisa do formato).

Folha do grafo de imports: só a biblioteca padrão. pipeline.montagem
continua expondo o MESMO objeto (reexportação).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict


@dataclass
class MensagemMontada:
    msg_id:        int
    chat:          str
    plat:          str
    sku:           str
    texto:         str
    imagem:        object
    mapa:          Dict[str, str]
    msg_id_origem: int
