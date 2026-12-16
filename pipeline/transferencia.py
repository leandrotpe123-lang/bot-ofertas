"""
Transferência — o post que MUDA DE CANAL, de forma recuperável
(revisões da MR !58, 15 e 16/12/2026).

POR QUE EXISTE: mudar o post de canal (pipeline.canais: a natureza dele
mudou, cupom ↔ produto — o caso medido é o 46738, 12/12/2026) são passos em
dois sistemas sem transação comum: COPIAR o que está no ar para o canal
novo, APAGAR o antigo (Telegram) e TROCAR A CHAVE no banco
(database.db_mover_post). Uma queda ou falha entre eles deixava a cópia
órfã, o mesmo post nos dois canais ou o banco apontando para a mensagem
apagada (a edição, o comentário e a exclusão iam para o vazio, e a
conferência tomaria o post por apagado pelo dono).

O DIÁRIO (post_transferencia, uma linha por post em mudança) é gravado
ANTES de cada passo no Telegram — nenhuma ação irreversível sem o estado
que a explica já no banco:
  pedida   — antes da cópia; guarda a assinatura do texto e o TOPO do canal
             novo (a cópia, se saiu, tem id acima dele);
  copiada  — a cópia existe (`nova`). O worker AINDA NÃO pediu a exclusão
             do antigo: se o antigo sumiu, não foi o worker;
  apagando — antes de pedir a exclusão do antigo (que só é pedida com o
             antigo relido no ar);
  apagada  — o antigo saiu: com prova (saida.exclusao_provada) ou sumido
             depois do pedido do worker com a cópia no ar;
  desfazer — a mudança NÃO acontece (o antigo ficou no ar, ou o dono o
             apagou): falta só a cópia sair. Sem esta fase gravada, a cópia
             NÃO sai — a memória do processo não vale depois de um reinício;
  congelada — o antigo sumiu depois do pedido de exclusão SEM a prova de
             que foi o worker (resposta perdida, queda, reinício) e a cópia
             está no ar: pode ter sido o DONO. Nada automático neste post —
             nem adotar a cópia, nem apagá-la — até a resolução manual.
A linha some quando a mudança termina (db_mover_post troca a chave em todo
o banco e fecha a linha na MESMA transação) ou quando o desfazer termina.

A ROTA antes de QUALQUER operação externa no post: `preparar` — chamada por
pipeline.saida (edição, resposta, substituição, remoção) e pela conferência
(pipeline.post_apagado) — resolve a fase em aberto do post ANTES do I/O,
sem trocar a chave (quem chama pode estar sob o lock do post): na
'apagada', o DESVIO (canais.desviar) leva a fronteira para a mensagem que
existe; numa fase de dúvida, o Telegram é lido e a mudança vai a um
desfecho. Rota incerta (o Telegram não respondeu) → a operação não sai.

DESFECHOS (`_resolver`, sob a trava da mudança):
  apagada  → desvio; quem segura o lock do post troca a chave;
  pedida / desfazer → desfaz: a cópia conhecida, ou as achadas pela
             assinatura em TODO o intervalo acima do topo, sai; sem prova
             do intervalo inteiro, fica pendente;
  copiada  → desfaz sempre (o antigo no ar → fica nele; sumido → foi o
             dono: nunca conclui); leitura que falha → rota INCERTA (nada
             sai no post) até o Telegram responder;
  apagando → antigo no ar → desfaz; os dois sumidos → desfaz (nada a
             adotar); antigo sumido e cópia no ar → CONGELA (a regra do
             dono de apagar prevalece: nada ressuscita sozinho);
  congelada → a rota fica incerta (nada automático no post); a retomada
             periódica só confere a cópia: o dono a apagou → desfaz.
Ausência só vale lida DUAS vezes. Falha de leitura nunca prova presença nem
ausência. A conferência de exclusão não julga post com mudança em aberto.

RESOLUÇÃO MANUAL da mudança congelada (o alerta ❌ [MUDANCA_DE_CANAL]
CONGELADA traz as chaves, os canais e as mensagens), sem painel:
  · o dono apagou de propósito → apagar também a CÓPIA no canal novo: a
    retomada vê os dois sumidos e fecha sem adotar (o post fica apagado);
  · foi o worker (o post deve seguir) → variável TRANSFERENCIA_RESOLVER com
    "<chave antiga>:adotar" e redeploy: o boot (carregar) passa a mudança a
    'apagada' e ela conclui; "<chave antiga>:desfazer" fecha sem adotar e
    retira a cópia. Vale só para mudança CONGELADA; tirar a variável
    depois.

QUANDO: `preparar` antes de cada operação; `no_canal` no começo de toda
escrita de conteúdo do post; `retomar` a cada ciclo da conferência do
destino; `carregar` no boot, ANTES de conectar ao Telegram — diário
ilegível para o boot (main._preparar_processo).

Delete com prova (pts_count > 0) conclui sozinho; com pts_count 0 (o dono
já tinha apagado) desfaz; sem resposta, o Telegram é lido — e o sumiço sem
prova congela. A sobreposição das duas mensagens só existe enquanto a
mudança confirma a cópia e retira o antigo (ou a cópia).
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import time
from typing import Optional

from telethon.errors import FloodWaitError

import globals as g
from database import (db_chaves_ocupadas, db_get_post, db_mover_post, db_post_vivo,
                      db_transferencia, db_transferencia_abrir,
                      db_transferencia_apagada, db_transferencia_apagando,
                      db_transferencia_congelada, db_transferencia_copiada,
                      db_transferencia_desfazer, db_transferencia_fechar,
                      db_transferencia_tentou, db_transferencias)
from logger import log_out
from pipeline import apagados_pelo_worker, canais, exclusao, saida

__all__ = ["no_canal", "preparar", "retomar", "carregar", "pendente",
           "PEDIDA", "COPIADA", "APAGANDO", "APAGADA", "DESFAZER", "CONGELADA"]

PEDIDA, COPIADA, APAGANDO, APAGADA, DESFAZER, CONGELADA = (
    "pedida", "copiada", "apagando", "apagada", "desfazer", "congelada")
_LEMBRETE_A_CADA = 6  # ciclos da retomada (~1 h) entre os avisos da congelada

_LOTE = 100           # ids por leitura na busca da cópia (o teto da chamada)
_CONFIRMAR_S = 2.0    # ausência só vale lida duas vezes (como post_apagado)

# Toda mudança em aberto (antiga → estado). O boot carrega do banco; cada
# passo atualiza aqui e grava lá. É a fonte da rota e da guarda; a garantia
# depois de um reinício é só o banco.
_EM_CURSO: dict = {}
# antiga → asyncio.Lock: um passo por vez em cada mudança. Nunca se espera
# o lock do post segurando esta trava (a ordem é POST → TRAVA).
_TRAVAS: dict = {}


def _trava(antiga: int) -> asyncio.Lock:
    t = _TRAVAS.get(antiga)
    if t is None:
        t = _TRAVAS[antiga] = asyncio.Lock()
    return t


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
    return k in _EM_CURSO or canais.desviado(k)


def _gravou(fn, *args) -> bool:
    """Uma escrita do diário: True só se gravou (exceção = não gravou)."""
    try:
        return bool(fn(*args))
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {getattr(fn, '__name__', fn)}: "
                      f"{type(e).__name__}: {e}")
        return False


def _tentou(antiga: int) -> None:
    try:
        db_transferencia_tentou(antiga)
    except Exception:                                   # noqa: BLE001
        pass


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


async def _topo(canal: str) -> Optional[int]:
    """O maior id no ar no `canal` (0: vazio); None = não se sabe."""
    try:
        msgs = await saida.recentes(canal, 1)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] topo de {canal}: {type(e).__name__}: {e}")
        return None
    if not isinstance(msgs, (list, tuple)):
        return None
    ms = [m for m in msgs if m is not None]
    if not ms:
        return 0
    i = getattr(ms[0], "id", None)
    return i if isinstance(i, int) and not isinstance(i, bool) else None


async def _copias_no_intervalo(t: dict) -> Optional[list]:
    """As cópias desta mudança que saíram sem registro: as mensagens do
    canal novo com id ACIMA do topo gravado (TODAS, em lotes por id) e a
    assinatura do texto copiado, que o banco não conhece. None = o
    intervalo inteiro não foi provado (leitura falhou, resposta estranha,
    banco sem leitura): nada sai e a mudança fica pendente."""
    canal, topo = t["canal"], t.get("topo")
    if topo is None:
        return None
    agora = await _topo(canal)
    if agora is None:
        return None
    candidatas = []
    for ini in range(int(topo) + 1, agora + 1, _LOTE):
        ids = list(range(ini, min(ini + _LOTE, agora + 1)))
        try:
            msgs = await saida.ler_ids(canal, ids)
        except asyncio.CancelledError:
            raise
        except Exception as e:                          # noqa: BLE001
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] busca da cópia em {canal} "
                            f"({ids[0]}–{ids[-1]}): {type(e).__name__}: {e}")
            return None
        if not isinstance(msgs, (list, tuple)):
            return None
        pedidos = set(ids)
        for m in msgs:
            if m is None:
                continue
            mid = getattr(m, "id", None)
            if not isinstance(mid, int) or isinstance(mid, bool) or mid not in pedidos:
                return None
            if _assinatura(getattr(m, "message", "")) == t["assinatura"]:
                candidatas.append(canais.chave(canal, mid))
    ocupadas = db_chaves_ocupadas(candidatas)
    if ocupadas is None:
        return None
    return [k for k in candidatas if k not in ocupadas]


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
# Os desfechos (sob a trava da mudança)
# ─────────────────────────────────────────────────────────────────
def _concluir(antiga: int, t: dict, identity: str = "", via: str = "") -> int:
    """Fase 'apagada': o antigo já saiu; falta a troca de chave (banco).
    SÓ com o lock do post. Devolve a chave em vigor — a nova, ou a antiga
    com o desvio ativo."""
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
        if db_transferencia(antiga) is not None:
            log_out.error(f"❌ [MUDANCA_DE_CANAL] post:{antiga} trocou a chave mas o diário "
                          f"não fechou — a retomada repete (idempotente)")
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
    _tentou(antiga)
    log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} saiu do ar e "
                  f"post:{nova} entrou, mas o banco não trocou a chave — mudança PENDENTE "
                  f"(fase apagada): a rota segue para post:{nova} até a retomada{via}")
    return antiga


async def _desfazer(antiga: int, t: dict, identity: str, motivo: str) -> int:
    """A mudança não acontece: a decisão é GRAVADA ('desfazer') e só então
    a cópia sai e a linha fecha; o post fica onde estava. Sem a gravação,
    nada irreversível: a cópia fica, a mudança segue pendente e a decisão é
    regravada na próxima retomada. `do_dono`: o antigo sumiu sem o worker —
    depois do fechamento, a conferência por id (a de sempre) julga."""
    t = dict(t, fase=DESFAZER)
    _EM_CURSO[antiga] = t                # este processo segue desfazendo
    if not _gravou(db_transferencia_desfazer, antiga):
        _tentou(antiga)
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                      f"a decisão de desfazer não gravou — a cópia fica até gravar")
        return antiga
    if t.get("nova") is not None:
        alvos = [int(t["nova"])]
    else:
        alvos = await _copias_no_intervalo(t)
        if alvos is None:
            _tentou(antiga)
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                            f"a busca da cópia não cobriu o intervalo — próxima retomada")
            return antiga
    for k in alvos:
        if not await _retirar(t["canal"], k):
            _tentou(antiga)
            log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                          f"a cópia post:{k} ainda está no ar — próxima retomada")
            return antiga
    if not _gravou(db_transferencia_fechar, antiga):
        return antiga                    # desfeita no Telegram; a linha fecha depois
    _fechado(antiga)
    if t.get("do_dono"):
        apagados_pelo_worker.suspeitar(antiga, "MUDANCA_DE_CANAL")
    retiradas = ", ".join(f"post:{k}" for k in alvos) or "nenhuma"
    log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} {motivo}; "
                    f"cópia retirada: {retiradas} — fica no canal de antes")
    return antiga


def _congelar(antiga: int, t: dict, identity: str, via: str) -> None:
    """O antigo sumiu depois do pedido de exclusão SEM prova de que foi o
    worker, e a cópia está no ar: pode ter sido o dono. Nada automático
    neste post — nem adotar, nem apagar a cópia — até a resolução manual
    (ver o cabeçalho). Gravado ('congelada'); sem a gravação, a memória
    segura neste processo e o reinício chega ao mesmo estado pela leitura."""
    t = dict(t, fase=CONGELADA, lembretes=0)
    _EM_CURSO[antiga] = t
    gravou = _gravou(db_transferencia_congelada, antiga)
    nova = int(t["nova"])
    canal_antigo, canal_novo = canais.canal_da_chave(antiga), t["canal"]
    log_out.error(
        f"❌ [MUDANCA_DE_CANAL] CONGELADA {_rotulo(identity)}post:{antiga} "
        f"({canal_antigo}, mensagem {canais.id_da_chave(antiga)}) → cópia post:{nova} "
        f"({canal_novo}, mensagem {canais.id_da_chave(nova)}) fase=apagando→congelada"
        f"{'' if gravou else ' (só na memória: o banco não gravou)'}{via}: o antigo sumiu "
        f"depois do pedido de exclusão e não há prova de que foi o worker — pode ter "
        f"sido o dono. NADA automático neste post. Resolver: se o dono apagou de "
        f"propósito, apagar a cópia (mensagem {canais.id_da_chave(nova)} em {canal_novo}); "
        f"se o post deve seguir, TRANSFERENCIA_RESOLVER={antiga}:adotar e redeploy.")


def _lembrar(antiga: int, t: dict) -> None:
    n = int(t.get("lembretes", 0))
    t["lembretes"] = n + 1
    if n % _LEMBRETE_A_CADA == 0:
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] CONGELADA post:{antiga} → post:{t['nova']} "
                        f"segue sem resolução (a cópia está no ar) — ver o alerta "
                        f"❌ [MUDANCA_DE_CANAL] CONGELADA")


async def _resolver(antiga: int, identity: str = "", via: str = "",
                    concluir: bool = False, periodico: bool = False) -> tuple:
    """[sob a trava da mudança] Leva a mudança em aberto ao desfecho que o
    diário e o Telegram permitem. `concluir` só com o lock do post (troca
    a chave). `periodico`: a retomada da conferência — a única que confere
    a cópia da mudança congelada. Devolve (chave em vigor, rota certa)."""
    t = _EM_CURSO.get(antiga)
    if t is None:
        canais.desfazer_desvio(antiga)
        return antiga, True
    fase = t.get("fase")
    if fase == CONGELADA:
        if not periodico:
            return antiga, False             # nada automático no post congelado
        copia = await _existe(t["canal"], canais.id_da_chave(int(t["nova"])))
        if copia is False:
            return await _desfazer(antiga, dict(t, do_dono=True), identity,
                                   f"a cópia da mudança congelada sumiu (o dono){via}"), True
        _lembrar(antiga, t)
        return antiga, False
    if fase == APAGADA:
        canais.desviar(antiga, int(t["nova"]))
        return (_concluir(antiga, t, identity, via) if concluir else antiga), True
    if fase in (PEDIDA, DESFAZER) or t.get("nova") is None:
        return await _desfazer(antiga, t, identity, f"desfazendo{via}"), True
    velho = await _existe(canais.canal_da_chave(antiga), canais.id_da_chave(antiga))
    if fase == COPIADA:
        if velho is None:
            # Falha de leitura não prova nada: rota INCERTA, o post espera.
            _tentou(antiga)
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem leitura "
                            f"do antigo (fase copiada) — rota incerta até a próxima tentativa{via}")
            return antiga, False
        motivo = "o antigo segue no ar" if velho else "o antigo sumiu sem o worker (dono)"
        return await _desfazer(antiga, dict(t, do_dono=velho is False), identity,
                               f"{motivo}{via}"), True
    # APAGANDO: a exclusão do antigo foi pedida; o resultado não se sabe.
    if velho is None:
        _tentou(antiga)
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem leitura "
                        f"do antigo — rota incerta até a próxima tentativa{via}")
        return antiga, False
    if velho:
        apagados_pelo_worker.desmarcar(antiga)   # o worker NÃO apagou o antigo
        return await _desfazer(antiga, t, identity, f"a exclusão pedida não saiu{via}"), True
    nova = int(t["nova"])
    copia = await _existe(t["canal"], canais.id_da_chave(nova))
    if copia is None:
        _tentou(antiga)
        return antiga, False
    if copia is False:
        return await _desfazer(antiga, dict(t, do_dono=True), identity,
                               f"o antigo e a cópia sumiram{via}"), True
    _congelar(antiga, t, identity, via)
    return antiga, False


# ─────────────────────────────────────────────────────────────────
# A mudança
# ─────────────────────────────────────────────────────────────────
async def _transferir(antiga: int, alvo: str, identity: str) -> int:
    """[sob o lock do post e a trava da mudança]"""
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
    topo = await _topo(alvo)
    if topo is None:
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} sem o topo "
                        f"do canal novo a cópia não seria achável — fica")
        return antiga
    # O post segue VIVO — pela régua do banco (db_post_vivo: janela aberta,
    # não fundido, sem remoção marcada)? Sem await daqui até o diário abrir:
    # nenhuma fusão se intercala. Post expirado (estado final), fundido ou
    # removido não vira mudança nova.
    if not db_post_vivo(antiga, time.time()):
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} não está "
                        f"mais vivo no banco (expirado, fundido ou com remoção marcada) — "
                        f"não muda de canal")
        return antiga
    t = {"antiga": antiga, "canal": alvo, "nova": None, "fase": PEDIDA, "topo": topo,
         "assinatura": _assinatura(getattr(atual, "message", "")), "ts": time.time(),
         "tentativas": 0}
    # 1. O diário ANTES de qualquer passo no Telegram.
    if not _gravou(db_transferencia_abrir, antiga, alvo, t["assinatura"], t["ts"], topo):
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
        return (await _resolver(antiga, identity, concluir=True))[0]
    t["nova"], t["fase"] = canais.chave(alvo, enviada.id), COPIADA
    # 3. A cópia no diário ANTES de o antigo sair.
    if not _gravou(db_transferencia_copiada, antiga, t["nova"]):
        return await _desfazer(antiga, t, identity, "o banco não registrou a cópia")
    # 4. O antigo relido (o dono pode tê-lo apagado durante a cópia) e a
    #    cópia CONFIRMADA no ar — o antigo só sai com a nova provada.
    velho = await _existe(canal_antigo, real_antigo)
    if velho is not True:
        if velho is None:
            _tentou(antiga)              # fica 'copiada': rota incerta até reler
            return antiga
        return await _desfazer(antiga, dict(t, do_dono=True), identity,
                               "o dono apagou o antigo durante a cópia")
    copia = await _existe(alvo, canais.id_da_chave(t["nova"]))
    if copia is not True:
        if copia is None:
            _tentou(antiga)              # fica 'copiada': rota incerta até reler
            return antiga
        return await _desfazer(antiga, t, identity, "a cópia sumiu antes da exclusão do antigo")
    # 5. O pedido de exclusão no diário ANTES do pedido.
    if not _gravou(db_transferencia_apagando, antiga):
        return await _desfazer(antiga, t, identity, "o banco não registrou a exclusão pedida")
    t["fase"] = APAGANDO
    # 6. O antigo sai — com prova.
    apagados_pelo_worker.marcar(antiga)              # o aviso não é do dono
    try:
        res = await saida.apagar_em(canal_antigo, real_antigo)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{antiga} exclusão: "
                        f"{type(e).__name__}: {e}")
        res = None
    if saida.exclusao_provada(res):
        t["fase"] = APAGADA
        _gravou(db_transferencia_apagada, antiga)   # falhou: a retomada relê (sumido → segue)
        # 7. A chave nova em todo o banco (e a linha fecha, na mesma transação).
        return _concluir(antiga, t, identity)
    if _nada_apagado(res):
        # Resposta válida, nada apagado: o antigo já não existia — o DONO o
        # apagou entre a releitura e a exclusão. A cópia não o ressuscita.
        apagados_pelo_worker.desmarcar(antiga)
        return await _desfazer(antiga, dict(t, do_dono=True), identity,
                               "o antigo já não existia (exclusão do dono)")
    return (await _resolver(antiga, identity, " (exclusão sem resposta)", concluir=True))[0]


async def no_canal(chave: int, alvo: str, identity: str = "") -> int:
    """[sob o lock do POST `chave`] O post deve viver no canal `alvo`
    (pipeline.canais). Primeiro fecha a mudança que ficou em aberto; com
    ela ainda aberta — ou com a chave trocada agora —, nenhuma outra começa
    nesta escrita. Depois, se o post vive em outro canal, muda. Devolve a
    chave em vigor. Nunca levanta (exceto o cancelamento)."""
    try:
        k = int(chave)
        if pendente(k):
            async with _trava(k):
                nova, _certa = await _resolver(k, identity, " (retomada)", concluir=True)
            if pendente(k):
                log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{k} tem "
                                f"mudança em aberto — nenhuma nova até a retomada")
            if pendente(k) or nova != k:
                return nova
        if alvo == canais.canal(k):
            return k
        async with _trava(k):
            return await _transferir(k, alvo, identity)
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] {_rotulo(identity)}post:{chave}: "
                      f"{type(e).__name__}: {e}")
        return chave


async def preparar(chave) -> bool:
    """ANTES de qualquer operação externa no post (pipeline.saida e a
    conferência): a mudança em aberto vai ao desfecho que dá a ROTA certa,
    sem trocar a chave. True = a rota está certa (pode operar); False = o
    Telegram não respondeu o que decide a rota — a operação não sai. Sem
    mudança em aberto, não custa nada."""
    try:
        k = int(chave)
    except (TypeError, ValueError):
        return True
    if not pendente(k):
        return True
    try:
        async with _trava(k):
            return (await _resolver(k, via=" (antes da operação)"))[1]
    except asyncio.CancelledError:
        raise
    except Exception as e:                              # noqa: BLE001
        log_out.error(f"❌ [MUDANCA_DE_CANAL] preparo de post:{k}: {type(e).__name__}: {e}")
        return False


async def retomar() -> list:
    """Retoma TODA mudança em aberto, cada uma sob o lock do POST dela e a
    trava da mudança (a conferência do destino chama a cada ciclo). Devolve
    [(antiga, chave em vigor)]. Falha de uma não impede as outras;
    FloodWait encerra o ciclo."""
    feitos = []
    for antiga in sorted(_EM_CURSO):
        try:
            async with await exclusao.lock_post(antiga):
                if not pendente(antiga):          # fechada por quem tinha o lock
                    continue
                async with _trava(antiga):
                    feitos.append((antiga, (await _resolver(antiga, via=" (retomada)",
                                                            concluir=True,
                                                            periodico=True))[0]))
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


def _resolucoes(texto: str) -> dict:
    """TRANSFERENCIA_RESOLVER: "<chave>:adotar|desfazer[, …]" → {chave: ação}."""
    res = {}
    for item in (texto or "").replace(";", ",").split(","):
        item = item.strip()
        if not item:
            continue
        chave, _sep, acao = item.rpartition(":")
        try:
            res[int(chave)] = acao.strip().lower()
        except ValueError:
            log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] TRANSFERENCIA_RESOLVER: item inválido "
                            f"{item!r} — ignorado")
    return res


def _resolver_manual(t: dict, acao: Optional[str]) -> dict:
    """[boot] A decisão do dono para a mudança CONGELADA: 'adotar' → a cópia
    é o post ('apagada': a troca de chave sai na 1ª retomada ou escrita);
    'desfazer' → fecha sem adotar (a cópia sai). Só vale para a congelada
    e só com a gravação no banco."""
    if acao is None:
        return t
    k = int(t["antiga"])
    if t.get("fase") != CONGELADA or acao not in ("adotar", "desfazer"):
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] TRANSFERENCIA_RESOLVER {k}:{acao} não se "
                        f"aplica (fase {t.get('fase')}) — ignorado")
        return t
    gravar = db_transferencia_apagada if acao == "adotar" else db_transferencia_desfazer
    if not _gravou(gravar, k):
        log_out.error(f"❌ [MUDANCA_DE_CANAL] TRANSFERENCIA_RESOLVER {k}:{acao}: o banco não "
                      f"gravou — segue CONGELADA")
        return t
    log_out.warning(f"🔧 [MUDANCA_DE_CANAL] post:{k} → post:{t.get('nova')}: resolução manual "
                    f"'{acao}' gravada (TRANSFERENCIA_RESOLVER) — pode tirar a variável")
    return dict(t, fase=APAGADA if acao == "adotar" else DESFAZER)


def carregar() -> int:
    """Boot (main._preparar_processo, logo depois do banco e ANTES do
    Telegram e dos handlers): toda mudança em aberto volta à memória e as
    da fase 'apagada' voltam com o desvio. LEVANTA se o diário não pode ser
    lido — o boot não sobe como se não houvesse mudança pendente. Devolve
    quantas voltaram com o desvio."""
    abertas = db_transferencias()          # levanta: ilegível ≠ vazio
    resolucoes = _resolucoes(os.environ.get("TRANSFERENCIA_RESOLVER", ""))
    n = 0
    for t in abertas:
        k = int(t["antiga"])
        t = _resolver_manual(dict(t), resolucoes.pop(k, None))
        _EM_CURSO[k] = t
        if t.get("fase") == APAGADA and t.get("nova") is not None:
            canais.desviar(k, t["nova"])
            n += 1
        elif t.get("fase") == CONGELADA:
            log_out.error(f"❌ [MUDANCA_DE_CANAL] CONGELADA post:{k} → post:{t.get('nova')} "
                          f"segue sem resolução no boot — ver o alerta de quando congelou "
                          f"(TRANSFERENCIA_RESOLVER={k}:adotar, ou apagar a cópia)")
    for k, acao in resolucoes.items():
        log_out.warning(f"⚠️ [MUDANCA_DE_CANAL] TRANSFERENCIA_RESOLVER {k}:{acao} sem mudança "
                        f"aberta com essa chave — ignorado (pode tirar a variável)")
    if abertas:
        log_out.warning(f"🔁 [MUDANCA_DE_CANAL] {len(abertas)} mudança(s) de canal em "
                        f"aberto no boot ({n} com a rota desviada) — cada uma se resolve "
                        f"antes da 1ª operação no post, ou na conferência")
    return n
