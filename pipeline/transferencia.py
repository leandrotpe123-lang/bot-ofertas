"""
Transferência — o post que MUDA DE CANAL, de forma recuperável
(revisão da MR !58, 15/12/2026).

POR QUE EXISTE: mudar o post de canal (pipeline.canais: a natureza dele
mudou, cupom ↔ produto — o caso medido é o 46738, 12/12/2026) são três
passos em dois sistemas sem transação comum: COPIAR o que está no ar para o
canal novo, APAGAR o antigo (Telegram) e TROCAR A CHAVE no banco
(database.db_mover_post). Uma queda ou falha entre eles deixava a cópia
órfã (copiou e não registrou), o mesmo post nos dois canais (copiou e não
apagou) ou — o caso da revisão — o banco apontando para a mensagem apagada
(apagou e a troca de chave falhou): a edição, o comentário e a exclusão
seguintes iam para uma mensagem que não existe, e a conferência a tomaria
por exclusão do dono.

COMO: um DIÁRIO no banco (post_transferencia, uma linha por post em
mudança), escrito ANTES de cada passo no Telegram:
  pedida  — gravada antes da cópia (a assinatura do texto copiado e a hora);
  copiada — a cópia existe (`nova`); o antigo SÓ é apagado depois disto;
  apagada — o antigo saiu com PROVA (saida.exclusao_provada);
  desfazer — decidido que a mudança NÃO acontece (o antigo ficou no ar, ou
             o dono o apagou): só falta a cópia sair — gravado ANTES de
             retirá-la, para que uma queda no meio não a "conclua".
A linha some quando a mudança TERMINA (db_mover_post troca a chave em todo
o banco e fecha a linha na MESMA transação) ou é DESFEITA. A memória do
processo (`_EM_CURSO`) anda à frente do banco: o passo já dado no Telegram
cuja gravação falhou é conhecido aqui até a linha fechar.

GARANTIAS:
  · a publicação nunca some: o antigo só sai depois de a cópia existir e
    estar no diário; delete sem prova → o Telegram é lido (ausência
    confirmada duas vezes) antes de qualquer decisão;
  · nunca o mesmo post nos dois canais: a cópia que não pode seguir (o
    antigo ficou no ar) é retirada; a cópia de uma queda antes do registro
    dela ('pedida') é achada pela assinatura entre as mensagens recentes do
    canal novo e retirada;
  · o banco nunca aponta para mensagem inexistente sem rota: na fase
    'apagada', o DESVIO (canais.desviar) leva toda a fronteira com o
    Telegram — edição, resposta, substituição, remoção, conferência — da
    chave antiga para a mensagem que existe, até a troca de chave; a
    conferência de exclusão (pipeline.post_apagado) não julga post com
    mudança em aberto;
  · idempotente: cada retomada relê o diário e o Telegram e repete só o
    que falta; db_mover_post repetido é no-op.

RETOMADA (sob o lock do POST): a cada ciclo da conferência do destino
(post_apagado.conferir — o 1º, 60 s depois do boot) e no começo de toda
escrita de conteúdo do post (`no_canal`). No boot, `carregar` refaz o
desvio das linhas 'apagada' antes dos handlers (main._preparar_processo).
Por fase:
  apagada → db_mover_post (só banco);
  copiada → lê o antigo: saiu → segue como 'apagada'; está no ar → a cópia
            sai e a linha fecha (o post fica onde estava);
  pedida  → a cópia achada pela assinatura sai; a linha fecha;
  desfazer → a cópia (a conhecida, ou a achada pela assinatura) sai; a
            linha fecha — nunca vira conclusão, nem se o antigo sumiu.
A mudança DESFEITA deixa o post onde estava — consistente; o canal certo
volta a ser avaliado na próxima escrita de conteúdo dele.

LIMITES: a busca da cópia órfã olha as _BUSCA mensagens mais novas do canal
novo — uma retomada muito atrasada num canal movimentado pode não achá-la
(fica no log); o dono que apaga o antigo no mesmo instante em que a
exclusão do worker fica sem resposta não é distinguível dela (o post segue
na cópia); um delete que o Telethon reenvie DEPOIS de uma leitura que viu o
antigo no ar também não (o mesmo limite de pipeline.post_apagado).
"""
from __future__ import annotations

import asyncio
import hashlib
import time
from typing import Optional

from telethon.errors import FloodWaitError

import globals as g
from database import (db_chaves_ocupadas, db_get_post, db_mover_post,
                      db_transferencia, db_transferencia_abrir, db_transferencia_apagada,
                      db_transferencia_copiada, db_transferencia_desfazer,
                      db_transferencia_fechar, db_transferencia_tentou, db_transferencias)
from logger import log_out
from pipeline import apagados_pelo_worker, canais, exclusao, saida

__all__ = ["no_canal", "retomar", "carregar", "pendente",
           "PEDIDA", "COPIADA", "APAGADA", "DESFAZER"]

PEDIDA, COPIADA, APAGADA, DESFAZER = "pedida", "copiada", "apagada", "desfazer"

_BUSCA = 100          # mensagens mais novas do canal novo examinadas atrás da cópia órfã
_MARGEM_S = 120.0     # a cópia não é anterior ao pedido menos isto (relógios)
_CONFIRMAR_S = 2.0    # ausência só vale lida duas vezes (como post_apagado)

# antiga → estado da mudança (o mesmo dict do diário), à frente do banco.
_EM_CURSO: dict = {}


def _assinatura(texto) -> str:
    """O texto copiado, para achar a cópia sem o id (o Telegram apara as
    bordas do texto)."""
    return hashlib.sha256((texto or "").strip().encode("utf-8")).hexdigest()


def pendente(chave) -> bool:
    """Há uma mudança de canal em aberto para o post desta chave."""
    try:
        k = int(chave)
    except (TypeError, ValueError):
        return False
    return k in _EM_CURSO or canais.desviado(k) or db_transferencia(k) is not None


def _estado(antiga: int) -> Optional[dict]:
    t = _EM_CURSO.get(antiga)
    return t if t is not None else db_transferencia(antiga)


def _fechado(antiga: int) -> None:
    _EM_CURSO.pop(antiga, None)
    canais.desfazer_desvio(antiga)


def _rotulo(identity: str) -> str:
    return f"{identity} " if identity else ""


def _nada_apagado(resultado) -> bool:
    """Resposta VÁLIDA do delete dizendo que nada saiu (pts_count 0 em
    todos os blocos) — diferente de exceção ou resposta estranha."""
    if not isinstance(resultado, (list, tuple)) or not resultado:
        return False
    for item in resultado:
        n = getattr(item, "pts_count", None)
        if not isinstance(n, int) or isinstance(n, bool) or n != 0:
            return False
    return True


# ─────────────────────────────────────────────────────────────────
# Leituras e retirada no Telegram
# ─────────────────────────────────────────────────────────────────
async def _existe(canal: str, msg_id: int) -> Optional[bool]:
    """A mensagem `msg_id` do `canal` está no ar? None = não se sabe
    (falha, canal desligado, resposta de outra mensagem). A AUSÊNCIA só
    vale lida duas vezes seguidas."""
    for vez in (1, 2):
        try:
            m = await saida.ler_em(canal, msg_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:                          # noqa: BLE001
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] leitura de {canal}:{msg_id}: "
                            f"{type(e).__name__}: {e}")
            return None
        if m is not None:
            return True if getattr(m, "id", None) == int(msg_id) else None
        if vez == 1:
            await asyncio.sleep(_CONFIRMAR_S)
    return False


async def _retirar(canal: str, chave_copia: int) -> bool:
    """Tira do `canal` a cópia `chave_copia` feita pela mudança. True = ela
    não está mais no ar (exclusão provada, ou a leitura confirma)."""
    apagados_pelo_worker.marcar(chave_copia)         # o aviso não é do dono
    try:
        res = await saida.apagar_em(canal, canais.id_da_chave(chave_copia))
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] retirada de post:{chave_copia}: "
                        f"{type(e).__name__}: {e}")
        res = None
    if saida.exclusao_provada(res):
        return True
    return await _existe(canal, canais.id_da_chave(chave_copia)) is False


# ─────────────────────────────────────────────────────────────────
# Os desfechos
# ─────────────────────────────────────────────────────────────────
def _concluir(antiga: int, t: dict, identity: str = "", via: str = "") -> int:
    """Fase 'apagada': o antigo já saiu; falta a troca de chave (banco).
    Devolve a chave em vigor — a nova, ou a antiga com o desvio ativo."""
    nova = int(t["nova"])
    canais.desviar(antiga, nova)        # a fronteira vai para a mensagem que existe
    try:
        movido = db_mover_post(antiga, nova)
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} "
                      f"db_mover_post levantou {type(e).__name__}: {e}")
        movido = False
    if movido:
        _fechado(antiga)
        midia = g.midia_aceita_get(antiga)
        g.midia_aceita_drop(antiga)
        g.midia_aceita_set(nova, midia)
        if db_get_post(nova) is None:
            # O post saiu do banco no meio (substituição, retenção): não havia
            # o que trocar; a mudança só fechou.
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} → "
                            f"post:{nova}: o post já não está no banco — mudança fechada{via}")
        else:
            log_out.info(f"🔀 [MUDOU_DE_CANAL] {_rotulo(identity)}post:{antiga} "
                         f"({canais.canal_da_chave(antiga)}) → post:{nova} ({t['canal']}){via}")
        return nova
    db_transferencia_tentou(antiga)
    log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} saiu do ar e "
                  f"post:{nova} entrou, mas o banco não trocou a chave — mudança PENDENTE "
                  f"(fase apagada): a rota segue para post:{nova} até a retomada{via}")
    return antiga


async def _desfazer(antiga: int, t: dict, identity: str, motivo: str) -> int:
    """A mudança não acontece: a cópia sai, a linha fecha e o post fica onde
    estava. `t["do_dono"]`: o antigo já não existia quando o worker foi
    apagá-lo — a exclusão é do DONO e vai, depois, à conferência por id (a
    de sempre), em vez de a cópia ressuscitar o post no outro canal."""
    t["fase"] = DESFAZER                 # decidido: nunca mais vira conclusão
    _EM_CURSO[antiga] = t
    db_transferencia_desfazer(antiga)    # falhou: a memória segura neste processo
    if not await _retirar(t["canal"], int(t["nova"])):
        db_transferencia_tentou(antiga)
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                      f"a cópia post:{t['nova']} ainda está no ar — próxima retomada")
        return antiga
    if db_transferencia_fechar(antiga):
        _fechado(antiga)
    if t.get("do_dono"):
        apagados_pelo_worker.suspeitar(antiga, "MUDANCA_DE_CANAL")
    log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                    f"a cópia post:{t['nova']} saiu — fica no canal de antes")
    return antiga


async def _decidir_copiada(antiga: int, t: dict, identity: str, via: str) -> int:
    """Fase 'copiada': a cópia existe; o antigo saiu ou não? O Telegram diz."""
    existe = await _existe(canais.canal_da_chave(antiga), canais.id_da_chave(antiga))
    if existe is None:
        db_transferencia_tentou(antiga)
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem leitura "
                        f"do antigo — próxima retomada")
        return antiga
    if existe is False:
        # O delete entrou (só a resposta ou a gravação se perdeu): segue.
        t = dict(t, fase=APAGADA)
        _EM_CURSO[antiga] = t
        db_transferencia_apagada(antiga)
        return _concluir(antiga, t, identity, via)
    apagados_pelo_worker.desmarcar(antiga)   # o worker NÃO apagou o antigo
    return await _desfazer(antiga, t, identity, f"o antigo segue no ar{via}")


async def _desfazer_pedida(antiga: int, t: dict, identity: str, via: str) -> int:
    """Fase 'pedida': a cópia pode ter saído sem registro. Ela é achada pela
    assinatura entre as mensagens mais novas do canal novo — que não sejam
    post do banco nem a cópia de outra mudança — e sai; a linha fecha."""
    canal = t["canal"]
    try:
        msgs = await saida.recentes(canal, _BUSCA)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        db_transferencia_tentou(antiga)
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} busca da "
                        f"cópia: {type(e).__name__}: {e} — próxima retomada")
        return antiga
    candidatas = []
    for m in msgs or []:
        mid = getattr(m, "id", None)
        if not isinstance(mid, int) or isinstance(mid, bool):
            continue
        data = getattr(m, "date", None)
        if data is not None and data.timestamp() < float(t["ts"]) - _MARGEM_S:
            continue
        if _assinatura(getattr(m, "message", "")) != t["assinatura"]:
            continue
        candidatas.append(canais.chave(canal, mid))
    # Só retira o que o banco PROVA não conhecer: sem a leitura, nada sai.
    ocupadas = db_chaves_ocupadas(candidatas)
    if ocupadas is None:
        db_transferencia_tentou(antiga)
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem leitura "
                        f"do banco na busca da cópia — próxima retomada")
        return antiga
    orfas = [k for k in candidatas if k not in ocupadas]
    for k in orfas:
        if not await _retirar(canal, k):
            db_transferencia_tentou(antiga)
            log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} a cópia "
                          f"órfã post:{k} ainda está no ar — próxima retomada")
            return antiga
        log_out.warning(f"🧹 [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} cópia "
                        f"órfã post:{k} retirada{via}")
    if db_transferencia_fechar(antiga):
        _fechado(antiga)
    log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} mudança "
                    f"interrompida antes do registro da cópia — fica no canal de antes{via}")
    return antiga


async def _retomar_um(antiga: int, identity: str = "", via: str = "") -> int:
    """[sob o lock do POST `antiga`] Leva a mudança em aberto a um desfecho
    (ou a deixa para a próxima retomada). Devolve a chave em vigor."""
    t = _estado(antiga)
    if t is None:
        canais.desfazer_desvio(antiga)
        return antiga
    if t.get("fase") == APAGADA:
        return _concluir(antiga, t, identity, via)
    if t.get("fase") == DESFAZER:
        if t.get("nova") is not None:
            return await _desfazer(antiga, t, identity, f"desfazendo{via}")
        return await _desfazer_pedida(antiga, t, identity, via)
    if t.get("fase") == COPIADA and t.get("nova") is not None:
        return await _decidir_copiada(antiga, t, identity, via)
    return await _desfazer_pedida(antiga, t, identity, via)


# ─────────────────────────────────────────────────────────────────
# A mudança
# ─────────────────────────────────────────────────────────────────
async def _transferir(antiga: int, alvo: str, identity: str) -> int:
    canal_antigo, real_antigo = canais.canal_da_chave(antiga), canais.id_da_chave(antiga)
    try:
        atual = await saida.ler_em(canal_antigo, real_antigo)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} leitura: "
                      f"{type(e).__name__}: {e} — fica")
        return antiga
    if atual is None or getattr(atual, "id", None) != real_antigo:
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} não está "
                        f"no ar — fica")
        return antiga
    t = {"antiga": antiga, "canal": alvo, "nova": None, "fase": PEDIDA,
         "assinatura": _assinatura(getattr(atual, "message", "")), "ts": time.time(),
         "tentativas": 0}
    # 1. O diário ANTES de qualquer passo no Telegram.
    if not db_transferencia_abrir(antiga, alvo, t["assinatura"], t["ts"]):
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem o "
                      f"registro da mudança no banco ela não começa — fica")
        return antiga
    _EM_CURSO[antiga] = t
    # 2. A cópia.
    try:
        enviada = await saida.copiar_para(alvo, atual)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} cópia: "
                        f"{type(e).__name__}: {e} — a que tenha saído é procurada")
        return await _retomar_um(antiga, identity)
    t["nova"], t["fase"] = canais.chave(alvo, enviada.id), COPIADA
    # 3. A cópia no diário ANTES de o antigo sair.
    if not db_transferencia_copiada(antiga, t["nova"]):
        return await _desfazer(antiga, t, identity, "o banco não registrou a cópia")
    # 4. O antigo sai — com prova.
    apagados_pelo_worker.marcar(antiga)              # o aviso não é do dono
    try:
        res = await saida.apagar_em(canal_antigo, real_antigo)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} exclusão: "
                        f"{type(e).__name__}: {e}")
        res = None
    if not saida.exclusao_provada(res):
        if _nada_apagado(res):
            # Resposta válida, nada apagado: o antigo já não existia — o DONO
            # o apagou entre a leitura e a exclusão. A cópia não o ressuscita.
            apagados_pelo_worker.desmarcar(antiga)
            t["do_dono"] = True
            return await _desfazer(antiga, t, identity, "o antigo já não existia (exclusão do dono)")
        return await _retomar_um(antiga, identity, " (exclusão sem resposta)")
    t["fase"] = APAGADA
    db_transferencia_apagada(antiga)    # falhou: fica 'copiada' — a retomada lê o antigo
    # 5. A chave nova em todo o banco (e a linha fecha, na mesma transação).
    return _concluir(antiga, t, identity)


async def no_canal(chave: int, alvo: str, identity: str = "") -> int:
    """[sob o lock do POST `chave`] O post deve viver no canal `alvo`
    (pipeline.canais). Primeiro fecha a mudança que ficou em aberto; com
    ela ainda aberta, nenhuma outra começa. Depois, se o post vive em outro
    canal, muda (cópia, exclusão provada, troca de chave). Devolve a chave
    em vigor. Nunca levanta (exceto o cancelamento)."""
    try:
        if pendente(chave):
            chave = await _retomar_um(int(chave), identity, " (retomada)")
            if pendente(chave):
                log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{chave} "
                                f"tem mudança em aberto — nenhuma nova até a retomada")
                return chave
        if alvo == canais.canal(chave):
            return chave
        return await _transferir(int(chave), alvo, identity)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{chave}: "
                      f"{type(e).__name__}: {e}")
        return chave


async def retomar() -> list:
    """Retoma TODA mudança em aberto, cada uma sob o lock do POST dela (a
    conferência do destino chama a cada ciclo). Devolve [(antiga, chave em
    vigor)]. Falha de uma não impede as outras; FloodWait encerra o ciclo."""
    abertas = sorted({int(t["antiga"]) for t in db_transferencias()} | set(_EM_CURSO))
    feitos = []
    for antiga in abertas:
        try:
            async with await exclusao.lock_post(antiga):
                if not pendente(antiga):          # fechada por quem tinha o lock
                    continue
                feitos.append((antiga, await _retomar_um(antiga, via=" (retomada)")))
        except asyncio.CancelledError:
            raise
        except FloodWaitError as e:
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] retomada: FloodWait {e.seconds}s — "
                            f"próximo ciclo")
            break
        except Exception as e:                          # noqa: BLE001
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] retomada post:{antiga}: "
                            f"{type(e).__name__}: {e} — próximo ciclo")
    return feitos


def carregar() -> int:
    """Boot (main._preparar_processo, antes dos handlers): o desvio das
    mudanças que pararam na fase 'apagada' — a rota vale desde o primeiro
    update. Só banco; as outras fases esperam a retomada (Telegram)."""
    abertas = db_transferencias()
    n = 0
    for t in abertas:
        if t.get("fase") == APAGADA and t.get("nova") is not None:
            canais.desviar(t["antiga"], t["nova"])
            n += 1
    if abertas:
        log_out.warning(f"🔁 [MUDANCA_DE_CANAL] {len(abertas)} mudança(s) de canal em "
                        f"aberto no boot ({n} com a rota desviada) — a conferência retoma")
    return n
