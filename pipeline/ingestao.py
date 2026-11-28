"""Camada 1 — Ingestão. Extrai dados crus da mensagem. Zero lógica de negócio."""
from __future__ import annotations
import re
from dataclasses import dataclass, field
from typing import List

from telethon.tl.types import (MessageMediaWebPage, MessageMediaPhoto,
                               MessageMediaDocument, MessageEntityCode,
                               MessageEntityPre, DocumentAttributeVideo,
                               DocumentAttributeAudio, DocumentAttributeSticker)

from logger import log_ing
from pipeline.identidade import chat_canonico, username_para_log
from utils import marcacao

_RE_URL = re.compile(r'https?://[^\s\)\]>,"\'<\u200b\u200c\u200d\u2060]+')


@dataclass
class MensagemBruta:
    msg_id:    int
    chat:      str
    texto:     str
    links:     List[str]
    tem_midia: bool
    media_obj: object
    is_reply:  bool = False
    reply_to:  int  = 0
    # Trechos do texto que vieram entre crases simples (`code`) ou
    # crases triplas (```pre```). São CANDIDATOS DE ALTA CONFIANÇA
    # para cupom-code, porque divulgadores profissionais sempre formatam
    # códigos de cupom assim no Telegram pra ficarem clicáveis/copiáveis.
    code_entities: List[str] = field(default_factory=list)
    # [E4.0] Identidade ESTÁVEL da mídia desta mensagem, no ESPAÇO DE
    # CHAVES DA ORIGEM. Derivada do objeto que o Telegram já entregou
    # no update — pura, sem rede, sem download, sem hash de bytes.
    # Cadeia vazia significa NÃO SEI, nunca "igual".
    midia_key: str = ""
    # [#43] Tipo VISUAL da mídia — "foto", "video" ou "imagem" — ou ""
    # (sem mídia, prévia de link, PDF, áudio, voz, figurinha, outros).
    # Só a viabilidade do texto lê (institucional.tem_contexto). NÃO muda
    # tem_midia, que segue valendo para todo o resto (envio, mídia).
    midia_visual: str = ""


def chave_midia(message) -> str:
    """[E4.0] Identidade estável da mídia de uma mensagem do Telegram.

    Pura: só lê atributos de um objeto JÁ desserializado pelo Telethon.
    Nenhuma chamada de rede, nenhum download, nenhum hash de bytes.

    Usa `photo.id` / `document.id` — identificadores de armazenamento
    do Telegram. `access_hash` e `file_reference` são deliberadamente
    ignorados: o primeiro é por sessão e o segundo é volátil, então
    nenhum dos dois identifica a mídia.

    Devolve "" quando não há identidade derivável: sem mídia, preview
    de link (MessageMediaWebPage) ou tipo desconhecido. Cadeia vazia é
    "NÃO SEI" — jamais é lida como "mídia igual" por quem consome.

    Serve a dois usos, ambos no mesmo espaço de chaves:
      - na INGESTÃO, para carimbar a mídia da mensagem de origem;
      - na PUBLICAÇÃO, como EVIDÊNCIA booleana de que um Message
        devolvido pelo Telegram realmente saiu com mídia.
    """
    try:
        media = getattr(message, "media", None)
        if isinstance(media, MessageMediaPhoto):
            ident = getattr(getattr(media, "photo", None), "id", None)
            return f"photo:{ident}" if ident is not None else ""
        if isinstance(media, MessageMediaDocument):
            ident = getattr(getattr(media, "document", None), "id", None)
            return f"doc:{ident}" if ident is not None else ""
        return ""
    except Exception:
        return ""


def tipo_midia_visual(message) -> str:
    """[#43] O tipo VISUAL da mídia da mensagem: "foto", "video" ou
    "imagem" (imagem enviada como arquivo); "" quando a mídia não é visual
    ou não existe — PDF e outros arquivos, áudio, voz, figurinha, enquete,
    prévia de link, tipo desconhecido.

    Pura: só lê atributos de um objeto JÁ desserializado pelo Telethon.
    Vídeo é reconhecido pelo atributo (DocumentAttributeVideo — inclui GIF
    e vídeo redondo) ou, sem ele, pelo MIME video/*. Nunca levanta: na
    dúvida, "" (a legenda volta a ser julgada só pelo texto)."""
    try:
        media = getattr(message, "media", None)
        if isinstance(media, MessageMediaPhoto):
            return "foto" if getattr(media, "photo", None) is not None else ""
        if not isinstance(media, MessageMediaDocument):
            return ""
        doc = getattr(media, "document", None)
        if doc is None:
            return ""
        atributos = list(getattr(doc, "attributes", None) or [])
        if any(isinstance(a, DocumentAttributeSticker) for a in atributos):
            return ""
        if any(isinstance(a, DocumentAttributeVideo) for a in atributos):
            return "video"
        if any(isinstance(a, DocumentAttributeAudio) for a in atributos):
            return ""
        mime = (getattr(doc, "mime_type", "") or "").lower()
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("image/"):
            return "imagem"
        return ""
    except Exception:
        return ""


def _extrair_code_entities(message) -> List[str]:
    """
    Extrai trechos formatados como `código` ou ```bloco``` no Telegram.
    Retorna lista de strings (sem deduplicar — preserva ordem de aparição).
    """
    try:
        texto = (getattr(message, "raw_text", None)
                 or getattr(message, "message", "") or "")
        if not texto:
            return []
        entidades = getattr(message, "entities", None) or []
        resultados: List[str] = []
        for ent in entidades:
            if not isinstance(ent, (MessageEntityCode, MessageEntityPre)):
                continue
            try:
                offset = int(ent.offset)
                length = int(ent.length)
                # Telegram envia offsets em UTF-16. Converte para UTF-16 e
                # extrai o trecho correto. Se falhar, usa offset direto
                # (suficiente pra ASCII, que é o caso de cupons).
                try:
                    utf16 = texto.encode("utf-16-le")
                    trecho_bytes = utf16[offset * 2:(offset + length) * 2]
                    trecho = trecho_bytes.decode("utf-16-le", errors="ignore")
                except Exception:
                    trecho = texto[offset:offset + length]
                trecho = trecho.strip()
                if trecho:
                    resultados.append(trecho)
            except Exception:
                continue
        return resultados
    except Exception:
        return []


def texto_de(message) -> str:
    """[F1.2-A2-E] O texto que o pipeline lê da mensagem: o formatado
    (markdown do Telethon) ou, sem ele, o cru; "" se não houver. Pura.
    FONTE ÚNICA: ingerir e o evento origem.recebida leem por aqui."""
    return message.text or getattr(message, "message", "") or ""


_PONTUACAO_FINAL = '.,;)>]}!?'


def _url_real(token: str) -> str:
    """A URL sem a pontuação final e sem o delimitador de formatação que a
    fonte colou nela ("**https://x**" → "https://x"; marcacao.separar_url)."""
    u = token.strip().rstrip(_PONTUACAO_FINAL)
    return marcacao.separar_url(u)[0].rstrip(_PONTUACAO_FINAL)


def links_de(texto: str) -> List[str]:
    """[F1.2-A2-E] As URLs com esquema do texto, sem a pontuação final.
    Pura. FONTE ÚNICA: ingerir e o evento origem.recebida leem por aqui.

    O texto é o markdown do Telethon: link que a fonte formatou chega com
    o delimitador colado ("**https://x**", "__https://x__", "**https**://x").
    O resolvedor de afiliado recebe a URL REAL — a mesma que o filtro de
    blocos e a montagem procuram no mapa (utils.marcacao)."""
    return [_url_real(u) for u in _RE_URL.findall(marcacao.juntar_esquema(texto))]


async def ingerir(event) -> MensagemBruta:
    """Extrai dados crus da mensagem. Zero lógica de negócio."""
    texto = texto_de(event.message)
    links = links_de(texto)
    tem_midia = (
        event.message.media is not None
        and not isinstance(event.message.media, MessageMediaWebPage)
    )
    code_entities = _extrair_code_entities(event.message)
    # [E4.0] Só derivamos chave quando há mídia real; preview de link
    # já foi excluído por tem_midia acima.
    midia_key = chave_midia(event.message) if tem_midia else ""
    midia_visual = tipo_midia_visual(event.message) if tem_midia else ""

    # Identidade vem do Módulo 1 (id numérico canônico). Username só p/ log.
    chat = chat_canonico(event)
    chat_user = await username_para_log(event)

    is_reply = bool(getattr(event.message, "reply_to", None))
    reply_to = 0
    if is_reply:
        try:
            reply_to = event.message.reply_to.reply_to_msg_id or 0
        except Exception:
            pass

    log_ing.debug(
        f"📩 id={event.message.id} "
        f"chat={('@' + chat_user) if chat_user else chat} (cid={chat}) "
        f"links={len(links)} midia={tem_midia} reply={is_reply} "
        f"codes={len(code_entities)}"
    )
    return MensagemBruta(
        msg_id=event.message.id, chat=chat, texto=texto,
        links=links, tem_midia=tem_midia, media_obj=event.message,
        is_reply=is_reply, reply_to=reply_to,
        code_entities=code_entities, midia_key=midia_key,
        midia_visual=midia_visual,
                    )
            
