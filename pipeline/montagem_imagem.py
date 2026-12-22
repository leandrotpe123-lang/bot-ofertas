"""Camada 5 — Montagem / Obtenção da IMAGEM publicável.

Responsabilidade ÚNICA: obter a imagem publicável a partir da mídia
de origem — download com timeout, validação de tamanho mínimo e
buffer nomeado. Toda falha degrada para None: imagem é opcional e
nunca derruba a publicação.

[Foto direto, 17–21/12/2026] Na PUBLICAÇÃO NOVA nada é baixado na
materialização: a foto comum vai direto ao canal por referência
(foto_referenciavel → pipeline.foto_da_fonte.FotoDaFonte) e o download
daqui vira o plano B, que a saída só chama quando a legenda cabe e a foto
direto foi recusada ou não existe (mídia que não é foto, protegida,
pequena). Troca de imagem (Portão A): os bytes, como sempre.

NÃO renderiza texto, NÃO conhece emoji, papel, cupom nem marcação:
isso é pipeline.montagem_texto. Não importa aquele módulo, nem é
importado por ele.

IMPORTS DIFERIDOS: `client` e `config` são importados DENTRO de
preparar_imagem_tg, exatamente como no módulo de origem. Não promova
esses imports para o topo — a posição é deliberada.

Extraído de pipeline.montagem sem qualquer alteração de comportamento.
"""
from __future__ import annotations

import asyncio
import io

from typing import Optional

import medicao_desempenho
from logger import log_enr
from pipeline.foto_da_fonte import FotoDaFonte
from pipeline.mensagem_normalizada import MensagemNormalizada

# Abaixo disso a imagem não é publicada (o download devolve "pequeno"). A
# foto direto da fonte segue a MESMA regra, pelo tamanho que o Telegram
# declara (foto_referenciavel).
_MINIMO_BYTES = 500

# ─────────────────────────────────────────────────────────────────
# IMAGENS
# ─────────────────────────────────────────────────────────────────

async def preparar_imagem_tg(media_obj) -> Optional[object]:

    from client import client
    import config

    t0 = medicao_desempenho.agora()

    try:

        buf = io.BytesIO()

        try:

            res = await asyncio.wait_for(
                client.download_media(
                    media_obj,
                    file=buf,
                ),
                timeout=config._TIMEOUT_DOWNLOAD_MIDIA,
            )

        except asyncio.TimeoutError:

            log_enr.warning(
                f"⏱ download_media timeout após "
                f"{config._TIMEOUT_DOWNLOAD_MIDIA}s"
            )
            medicao_desempenho.midia(t0, 0, "timeout", media_obj)

            return None

        if res is None:
            medicao_desempenho.midia(t0, 0, "vazio", media_obj)
            return None

        buf.seek(0)

        if buf.getbuffer().nbytes < _MINIMO_BYTES:
            medicao_desempenho.midia(t0, buf.getbuffer().nbytes, "pequeno", media_obj)
            return None

        buf.name = "imagem.jpg"
        medicao_desempenho.midia(t0, buf.getbuffer().nbytes, "ok", media_obj)

        return buf

    except Exception as e:

        log_enr.warning(f"⚠️ download_media: {e}")
        medicao_desempenho.midia(t0, 0, "erro", media_obj)

        return None


def _maior_tamanho(foto) -> Optional[int]:
    """O tamanho, em bytes, da maior versão da foto que o Telegram declara
    — a que o download traria. None quando ele não declara (aí a foto vai
    direto: o tamanho não é motivo para baixar)."""
    def inteiro(n) -> bool:
        return isinstance(n, int) and not isinstance(n, bool)

    tamanhos = []
    for tam in getattr(foto, "sizes", None) or []:
        n = getattr(tam, "size", None)                            # PhotoSize
        if inteiro(n):
            tamanhos.append(n)
        tamanhos += [n for n in (getattr(tam, "sizes", None) or [])  # Progressive
                     if inteiro(n)]
    return max(tamanhos) if tamanhos else None


def foto_referenciavel(media_obj):
    """O Photo da mensagem de origem que pode ir DIRETO para o canal, ou
    None — e aí a imagem segue o caminho de sempre (baixar e reenviar).

    Vai direto só a FOTO comum (MessageMediaPhoto com um Photo): é o que
    a versão de 04/2026 mandava (`event.message.photo`). Ficam no caminho
    de sempre, sem mudança nenhuma:
      · documento, vídeo, imagem enviada como arquivo;
      · foto vazia (PhotoEmpty) ou temporária (ttl_seconds);
      · mensagem PROTEGIDA (noforwards): o Telegram recusa reaproveitar a
        mídia de conteúdo protegido — baixar e reenviar é o que funciona;
      · foto menor que _MINIMO_BYTES pelo tamanho declarado (a mesma regra
        do download, que a devolvia como "pequeno").
    Pura: só lê atributos do objeto que o Telethon já entregou. O Photo é
    reconhecido pelo NOME do tipo, como em medicao_desempenho e em
    pipeline.saida (sem importar o Telethon)."""
    try:
        midia = getattr(media_obj, "media", None)
        if type(midia).__name__ != "MessageMediaPhoto":
            return None
        if getattr(midia, "ttl_seconds", None):
            return None
        foto = getattr(midia, "photo", None)
        if type(foto).__name__ != "Photo":
            return None
        if getattr(media_obj, "noforwards", False):
            return None
        tamanho = _maior_tamanho(foto)
        if tamanho is not None and tamanho < _MINIMO_BYTES:
            return None
        return foto
    except Exception:                                   # noqa: BLE001
        return None


async def _resolver_imagem(
    norm: MensagemNormalizada,
    referencia: bool = False,
) -> object:
    """A imagem publicável da mensagem. `referencia=True` (só a publicação
    nova — Portão B de pipeline.publicacao): uma FotoDaFonte, SEM baixar
    nada — a foto comum vai direto da fonte; a mídia que não pode ir direto
    (foto None) e a recusa ficam com o plano B, que a saída só chama quando
    a legenda cabe (texto que não cabe sai só texto: baixar seria à toa).
    Sem `referencia` (Portão A, troca de imagem): os bytes, como sempre."""

    if norm.tem_midia:

        if referencia:
            media_obj = norm.media_obj
            return FotoDaFonte(foto_referenciavel(media_obj),
                               lambda: preparar_imagem_tg(media_obj))

        img = await preparar_imagem_tg(norm.media_obj)

        if img:
            return img

    return None

