"""
COMENTÁRIOS — repasse seletivo como RESPOSTA ao nosso post (Frente 2).

Política (pipeline.comentario_sinal, pura) e orquestração (pipeline.comentarios)
com banco REAL (origem_post, post_estado, comentario_repasse), lock_post real
e o envio simulado (saida.responder trocado por um espião — sem rede).

Caso real que guia tudo (04/11/2026, UTC):
  03:18:07  promotom/113150 (Fritadeira Wap) → nosso post 34670
  03:18:14  fadapromos/14472 (mesma Fritadeira) → DUP_SILENCIOSO no 34670
  03:18:27  fadapromos/14474 "Precinho"          (resposta a 14472)
  03:18:33  promotom/113151 "Isso é preção de vdd" (resposta a 113150)
  → os dois apontam para o 34670: sai UM (o primeiro), o outro não.

  01  sinais aceitos: preço, urgência, esgotado, voltou, baixou no PIX,
      cupom liberado/bug — texto preservado
  02  recusados: comentário genérico, autopromoção ("Esse aí forrou... saiu
      primeiro aqui!"), @, link de loja, link para outro post, pergunta,
      primeira pessoa, palavrão, sinal negado, longo
  03  link t.me para o PRÓPRIO post respondido sai; o sinal fica
  04  ponta a ponta: "Precinho" vira resposta ao post da âncora (UM envio)
  05  fontes: Nerd e Oferta Convertida (teste) fora; post que não é do canal
      (usuário comum) fora; mensagem velha fora (resposta a OUTRO chat: com o
      Telethon real, em test_comentarios_telethon)
  06  destaque já no post não repete e NÃO ocupa a vaga
  07  concorrentes (o caso real 34670): o primeiro elegível ganha; o
      recusado antes dele não ocupa a vaga
  08  evento duplicado (em voo e depois de concluído): um envio só
  09  reinício: memória zerada, mesmo comentário de novo → nada; reserva
      sem confirmação (caiu no meio) → nada (no máximo uma vez)
  10  sem destino: espera a âncora e desiste sem enviar; âncora que chega
      durante a espera (post segurado e solto) → envia
  11  post fundido/apagado → não envia
  12  falha no envio → registra FALHOU, a vaga continua do comentário
  13  comentário com mídia: vai só o texto
  14  comentário nunca vira oferta: nenhum post novo; o módulo não toca o
      pipeline de publicação

SOLTO (comentário sem marcar — Léo, 09/11/2026: "tem hora que ele marca o
produto e tem hora que não"):
  15  lote, caso real promotom/113626 "Precin nas TV's!" (2,6 min depois de
      duas TVs) → resposta no post da TV mais nova; se ela não saiu no
      canal, no da outra TV do lote
  16  imediato, caso real fadapromos/14598 "Ótimo preço!" (36 s depois da TV
      LG) → resposta nela; depois de um ÁLBUM (fotos sem texto) também; anterior
      velho (> 2 min), que não é oferta ou que é post de cupom → não sai
  17  fala de cupom ("Cupom R$300 OFF esgotado") ou de loja que NÃO converte
      ("Kabum surtou") → não sai; elogio de loja que converte ("Só precin na
      Amazon") → a oferta mais nova DESSA loja; sem oferta dela → não sai
  18  Fada dos Cupons: solto não sai nunca (estado de cupom entre códigos)
  19  nomeia produto que não está no lote → não sai (não cai para o imediato)
  20  memória: reinício zera (solto sem nada antes não sai); limite por fonte
  21  autopromoção solta do grupo ("Fumotom pocando t.me/fumotom", "so preçao
      no grupo") → nunca sai
  22  vocabulário único: toda frase de destaque da curadoria é sinal aqui
  23  pureza da política (sem Telegram, banco, log)
  24  casos reais do corpus (set → nov/2026), um a um, com o alvo esperado
  25  dona do post (primeiro grupo que comenta), mesma fonte comenta de novo
      várias vezes, outro grupo não, mesmo texto não repete, teto de 5

    python3 tests/test_comentarios.py
"""
from __future__ import annotations

import ast
import asyncio
import datetime as dt
import os
import sys
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _harness_e5 import RAIZ, preparar, rodar  # noqa: E402

preparar()

from database import _init_db                                   # noqa: E402

_init_db()

from database_conexao import _db                                # noqa: E402
from pipeline import comentario_sinal as sinal                  # noqa: E402
from pipeline import comentarios, exclusao, saida               # noqa: E402
from globals import _init_globals                               # noqa: E402
import plataformas                                              # noqa: E402

plataformas.inicializar()          # a loja da memória vem do registry, como no main

PROMOTOM, FADA, FADA_CUPONS = -1001825680721, -1002389711530, -1002050488946
SAMUEL, FUMOTOM = -1001768101197, -1003775401737
NERD, CONVERTIDA = -1001465877129, -1003817694320

_SEQ = {"dest": 50000, "msg": 600000}


def novo_dest() -> int:
    _SEQ["dest"] += 1
    return _SEQ["dest"]


def novo_msg() -> int:
    _SEQ["msg"] += 1
    return _SEQ["msg"]


def post(dest: int, texto: str = "🔥 Fritadeira Elétrica Wap 10L\n\n✅ R$ 235\nlink",
         fused=None, apagado=None) -> int:
    with _db() as db:
        db.execute("INSERT OR REPLACE INTO post_estado(msg_id_dest,texto,ts,fused_into,"
                   "delete_status) VALUES(?,?,?,?,?)", (dest, texto, time.time(), fused, apagado))
    return dest


def ancora(chat: int, msg_id: int, dest: int) -> None:
    with _db() as db:
        db.execute("INSERT OR REPLACE INTO origem_post(chat,msg_id,dest,ts) VALUES(?,?,?,?)",
                   (str(chat), msg_id, dest, time.time()))


def evento(chat: int, alvo, texto: str, *, mid=None, post_canal=True, idade_s=5.0,
           peer=None, media=None):
    rt = None if alvo is None else types.SimpleNamespace(reply_to_msg_id=alvo,
                                                          reply_to_peer_id=peer)
    m = types.SimpleNamespace(
        id=mid or novo_msg(), reply_to=rt, post=post_canal, message=texto, media=media,
        date=dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=idade_s))
    return types.SimpleNamespace(chat_id=chat, message=m)


class Espiao:
    """O lugar do saida.responder: guarda (dest, texto) e devolve um id."""
    def __init__(self, erro=None):
        self.enviados, self.erro, self.id = [], erro, 9000

    async def __call__(self, dest, texto):
        if self.erro:
            raise self.erro
        self.enviados.append((dest, texto))
        self.id += 1
        return types.SimpleNamespace(id=self.id)


DESFECHOS: list = []        # o que cada tarefa de repasse devolveu, em ordem


class Rapido:
    """O tempo do lote em escala de teste (sem sleep longo): prazo e degraus
    curtos, o envio trocado pelo espião. Restaura tudo na saída."""
    def __init__(self, espiao, prazo=0.3, passos=(0.0, 0.01)):
        self.novo = (espiao, prazo, passos)

    def __enter__(self):
        self.velho = (saida.responder, comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S)
        saida.responder, comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S = self.novo
        comentarios._aberto = True
        exclusao._POST_LOCKS.clear()
        exclusao._POST_LOCKS_TS.clear()
        return self

    def __exit__(self, *exc):
        saida.responder, comentarios.ESPERA_LOTE_S, comentarios.PASSOS_S = self.velho
        return False


def retida_pendente(chat: int, msg_id: int, estado: str = "retida", idade_s: float = 5.0):
    """A mensagem está SEGURADA na curadoria (linha real de curadoria_retida)."""
    t = time.time() - idade_s
    with _db() as db:
        db.execute("INSERT OR REPLACE INTO curadoria_retida(chat,msg_id,tipo,categoria,ts,ts_ref,"
                   "estado,ts_estado) VALUES(?,?,?,?,?,?,?,?)",
                   (str(chat), msg_id, "nova", "monitor_gamer", t, t, estado, time.time()))


def rodar_eventos(eventos, espiao, prazo=0.3):
    """Entrega os eventos ao handler (na ordem) e espera o segundo plano."""
    rapido = Rapido(espiao, prazo=prazo)
    rapido.__enter__()

    async def corpo():
        res = []
        _init_globals()               # primitivas asyncio no loop do teste
        for ev in eventos:
            if callable(ev):            # um passo entre eventos (ex.: criar a âncora)
                ev()
                continue
            res.append(comentarios.ao_receber(ev))
            while comentarios._TAREFAS:
                DESFECHOS.extend(await asyncio.gather(*list(comentarios._TAREFAS)))
        return res
    try:
        return asyncio.run(corpo())
    finally:
        rapido.__exit__()


def aceito(texto, canal="promotom", alvo=1):
    return sinal.avaliar(texto, canal, alvo).aceito


# ── 01–03: a política ─────────────────────────────────────────────
def test_01_sinais_aceitos(r):
    casos = {
        "Precinho": "preco", "PREÇÃO": "preco", "Isso é preção de vdd": "preco",
        "Bom preço": "preco", "Ótimo preço no TUF com RTX 5060!": "preco", "Mt barato": "preco",
        "De graça": "preco", "CORREEE": "urgencia", "Vai esgotar!": "urgencia",
        "Corre que esgota rápido!": "urgencia", "Só vai": "urgencia", "Aproveita!": "urgencia",
        "Esgotado ❌": "estoque", "VOLTOU!": "estoque", "Ativou": "estoque",
        "Baixou no PIX": "preco_mudou", "Baixou": "preco_mudou",
        "Liberado para resgate": "cupom_bug", "BUG": "cupom_bug",
        # elogio — decisão do Léo, 09/11/2026: "tá indicando que o produto tá
        # num preço muito, muito bom mesmo" (casos reais das prévias)
        "Isso tá absurdo": "elogio",                       # promotom/113509
        "Mt monitor no preço": "elogio",                   # promotom/113308
        "Cupom top!": "elogio",                            # fadadoscupons/18230
        "Raridade": "elogio",                              # fadadoscupons/17320
        "Esse preço tá insano, celular absurdo!": "elogio",  # promotom/107843
        # o vocabulário da curadoria (pipeline.destaque) também é sinal aqui
        "Menor preço em tempos": "destaque",               # promotom/111276
        "Esgotando!": "destaque",                          # fadadoscupons/13029
        "Precin": "preco",                                 # promotom/113202
        # vocabulário completado nas famílias já aprovadas (casos reais)
        "Esgotadoo!": "estoque",                           # fadadoscupons/2217
        "ATIVOUUU": "estoque",                             # fadadoscupons/7391
        "AINDA TEM!": "estoque",                           # fadadoscupons/4616
        "Ativado!": "estoque",                             # fadadoscupons/9030
        "Saiuuu o 100% cashback": "cupom_bug",             # fadadoscupons/6632
        "Esse não vai durar nada": "urgencia",             # fadadoscupons/12879
        "Subiram o limite do cupom!!": "preco_mudou",      # fadadoscupons/9379
        "otimos preços nos monitores dell": "preco",       # promotom/103426
        # informação de preço e de uso do cupom — decisão do Léo, 09/11/2026
        "3300 com cupom": "info",                          # promotom/107886
        "Custa 700 em média": "info",                      # promotom/111422
        "Menos de R$1 cada": "info",                       # fadapromos/12545
        "Pode usar várias vezes!!": "info",                # fadadoscupons/13946
        "Desconto aparece na finalização do pedido": "info",  # fadadoscupons/11994
        "Somente no APP": "info",                          # fadadoscupons/10780
        "TESTEM!": "info",                                 # SamuelF3lipePromo/122314
    }
    falhas = {t: sinal.avaliar(t, "promotom", 1) for t, fam in casos.items()
              if not (sinal.avaliar(t, "promotom", 1).aceito
                      and fam in sinal.avaliar(t, "promotom", 1).familias)}
    r.check(falhas == {}, "01.sinais", str(falhas))
    d = sinal.avaliar("Isso é preção de vdd", "promotom", 113150)
    r.check(d.texto == "Isso é preção de vdd", "01.texto_preservado", repr(d.texto))


def test_02_recusados(r):
    casos = {
        "Post att": "sem_sinal_objetivo", "Lista atualizada!": "sem_sinal_objetivo",
        "Kabum surtou, precinho": "loja_que_nao_converte",
        "Ativou ifood - pague menos": "loja_que_nao_converte",
        "Os comentários bugaram 😓": "grupo_falando_de_si",
        "Cupom FADA4MAF liberado!": "grupo_falando_de_si",
        "Preço subiu": "preco_piorou", "Ficou caro, mas ainda vale": "preco_piorou",
        "Nem tá tão bom": "sinal_negado",
        # "acabou de" = "agora há pouco", não "esgotou" (fadadoscupons/15234)
        "⚠️ Acabou de passar na TV, deve ativar daqui a pouco! fiquem atentos!":
            "sem_sinal_objetivo",
        "Esse aí forrou. 32GB DDR5 6000MHz Corsair RGB que saiu a 800 conto. "
        "Essa saiu primeiro aqui!": "grupo_falando_de_si",
        "Esse aí forrou... saiu primeiro aqui!": "grupo_falando_de_si",
        "Esgotado! Ativem as notificações 🔔": "grupo_falando_de_si",
        "⚠️ Ainda vai ativar! Aviso aqui no grupo": "grupo_falando_de_si",
        "Muuita coisa boa, aproveitem @fadapromos": "arroba",
        "Precinho https://amzn.to/3AbCdEf": "link",
        "Precinho t.me/fumotom": "link",
        "1 CENTAVO https://t.me/fadapromos/11521": "link_outro_post",
        "Receberam o R$30 OFF também?": "pergunta", "Precinho?": "pergunta",
        "Adicionei +1 cupom": "primeira_pessoa", "Comprei 10, bom preço": "primeira_pessoa",
        "Eita carai, precinho": "palavrao", "Esse parece que n ativou": "sinal_negado",
        "Precinho " + "x" * 160: "longo", "": "vazio",
        # negação de QUALQUER sinal do vocabulário (Léo, 09/11: "negado não
        # libera nada") — nem repasse, nem soltura da curadoria
        "Não tá barato": "sinal_negado", "Não é precinho": "sinal_negado",
        "n ta barato": "sinal_negado", "Nem tá absurdo": "sinal_negado",
        "Não vai esgotar tão cedo": "sinal_negado", "Não tá bom preço": "sinal_negado",
        "Ainda não voltou": "sinal_negado", "Não esgotou": "sinal_negado",
    }
    falhas = {t[:40]: sinal.avaliar(t, "promotom", 1).motivo for t, m in casos.items()
              if sinal.avaliar(t, "promotom", 1).aceito
              or sinal.avaliar(t, "promotom", 1).motivo != m}
    r.check(falhas == {}, "02.recusas_com_motivo", str(falhas))
    # o negador perto de OUTRA coisa não derruba o sinal (casos reais)
    for t in ("Esse não vai durar nada", "Não vai durar", "Bom preço pra quem n pegou ontem",
              "Aproveita que não é sempre que aplica",
              "Voltouuuu! Aproveita quem ainda não resgatou 🔥"):
        d = sinal.avaliar(t, "promotom", 1)
        r.check(d.aceito and sinal.positivo(d), "02.negador_longe_do_sinal_" + t[:20],
                d.motivo)


def test_03_link_do_proprio_post_sai(r):
    d = sinal.avaliar("40% liberado para resgate!\nhttps://t.me/fadadoscupons/15928",
                      "fadadoscupons", 15928)
    r.check(d.aceito and d.texto == "40% liberado para resgate!", "03.proprio_post", repr(d))
    d2 = sinal.avaliar("40% liberado para resgate!\nhttps://t.me/fadadoscupons/15928",
                       "fadadoscupons", 15000)
    r.check(not d2.aceito and d2.motivo == "link_outro_post", "03.outro_post", repr(d2))


# ── 04–14: a orquestração ─────────────────────────────────────────
def test_04_ponta_a_ponta(r):
    dest = post(novo_dest())
    ancora(PROMOTOM, 113150, dest)
    esp = Espiao()
    res = rodar_eventos([evento(PROMOTOM, 113150, "Isso é preção de vdd")], esp)
    r.check(res == ["agendado"] and esp.enviados == [(dest, "Isso é preção de vdd")],
            "04.uma_resposta_ao_post", f"{res} {esp.enviados}")
    with _db() as db:
        row = db.execute("SELECT estado,resposta FROM comentario_repasse WHERE dest=?",
                         (dest,)).fetchone()
    r.check(row == ("enviado", esp.id), "04.fato_com_prova", str(row))
    outros = {"Esgotado ❌": FADA_CUPONS, "VOLTOU!": FADA, "Baixou no PIX": PROMOTOM,
              "Vai esgotar!": SAMUEL, "Liberado para resgate": FUMOTOM}
    esp2 = Espiao()
    evs = []
    for texto, chat in outros.items():
        d, alvo = post(novo_dest()), novo_msg()
        ancora(chat, alvo, d)
        evs.append(evento(chat, alvo, texto))
    rodar_eventos(evs, esp2)
    r.check(sorted(t for _, t in esp2.enviados) == sorted(outros), "04.cada_sinal",
            str(esp2.enviados))


def test_05_fontes_e_formas_fora(r):
    dest = post(novo_dest())
    for chat in (NERD, CONVERTIDA):
        ancora(chat, 777, dest)
    ancora(PROMOTOM, 778, dest)
    esp = Espiao()
    res = rodar_eventos([
        evento(NERD, 777, "PRECINHO"),
        evento(CONVERTIDA, 777, "Precinho"),
        evento(PROMOTOM, 778, "Precinho", post_canal=False),
        evento(PROMOTOM, 778, "Precinho", idade_s=3600),
        evento(PROMOTOM, None, "Precinho"),
    ], esp)
    r.check(res[:2] == ["fonte_fora", "fonte_fora"], "05.nerd_e_teste_fora", str(res))
    r.check(res[2] == "nao_e_post_do_canal", "05.usuario_comum_fora", str(res))
    r.check(res[3] == "velho" and res[4] == "solto_sem_alvo:imediato_sem_post",
            "05.velho_e_solto_sem_alvo", str(res))
    r.check(esp.enviados == [], "05.nada_enviado_pelos_fora", str(esp.enviados))


def test_06_destaque_ja_no_post(r):
    dest = post(novo_dest(), "🔥 Precinho! Fritadeira Elétrica Wap\n\n✅ R$ 235")
    ancora(PROMOTOM, 801, dest)
    ancora(FADA, 802, dest)
    esp = Espiao()
    rodar_eventos([evento(PROMOTOM, 801, "Precinho"), evento(FADA, 802, "Vai esgotar!")], esp)
    r.check(esp.enviados == [(dest, "Vai esgotar!")], "06.repetido_nao_sai_e_nao_ocupa",
            str(esp.enviados))
    r.check(not sinal.ja_no_post(("info",), "🔥 Monitor LG\n\n✅ R$ 758\nlink")
            and sinal.ja_no_post(("preco", "destaque"), "🔥 Precinho! Monitor LG\n✅ R$ 758"),
            "06.info_nunca_ja_no_post")


def test_07_concorrentes_caso_real_34670(r):
    dest = post(novo_dest())
    ancora(PROMOTOM, 113150, dest)
    ancora(FADA, 14472, dest)            # a duplicata do Fada também ancora no post
    esp = Espiao()
    DESFECHOS.clear()
    rodar_eventos([
        evento(FADA, 14472, "Post att"),                     # recusado: não ocupa
        evento(FADA, 14472, "Precinho"),                     # 03:18:27 — ganha
        evento(PROMOTOM, 113150, "Isso é preção de vdd"),    # 03:18:33 — vaga ocupada
    ], esp)
    r.check(esp.enviados == [(dest, "Precinho")], "07.primeiro_elegivel_ganha",
            str(esp.enviados))
    r.check(DESFECHOS == ["enviado", "lote_de_outra_fonte"], "07.segundo_lote_de_outra_fonte",
            str(DESFECHOS))


def test_08_evento_duplicado(r):
    dest = post(novo_dest())
    ancora(SAMUEL, 901, dest)
    esp = Espiao()
    ev = evento(SAMUEL, 901, "CORREEE")
    rapido = Rapido(esp).__enter__()

    async def em_voo():
        _init_globals()               # primitivas asyncio no loop do teste
        a = comentarios.ao_receber(ev)
        b = comentarios.ao_receber(ev)               # mesmo update, antes de concluir
        await asyncio.gather(*list(comentarios._TAREFAS))
        c = comentarios.ao_receber(ev)               # depois de concluído
        await asyncio.gather(*list(comentarios._TAREFAS))
        return a, b, c
    try:
        a, b, c = asyncio.run(em_voo())
    finally:
        rapido.__exit__()
    r.check((a, b) == ("agendado", "em_voo") and c == "agendado", "08.desfechos", f"{a} {b} {c}")
    r.check(esp.enviados == [(dest, "CORREEE")], "08.um_envio", str(esp.enviados))


def test_09_reinicio(r):
    dest = post(novo_dest())
    ancora(PROMOTOM, 1001, dest)
    esp = Espiao()
    ev = evento(PROMOTOM, 1001, "Precin", mid=1002)
    rodar_eventos([ev], esp)
    comentarios._EM_VOO.clear()                      # processo novo: memória zerada
    comentarios._TAREFAS.clear()
    rodar_eventos([evento(PROMOTOM, 1001, "Precin", mid=1002)], esp)
    r.check(esp.enviados == [(dest, "Precin")], "09.depois_do_reinicio_nada", str(esp.enviados))
    dest2 = post(novo_dest())
    ancora(FADA, 1003, dest2)
    from database_comentarios import db_comentario_reservar
    r.check(db_comentario_reservar(str(FADA), 1004, [dest2], dest2, "Precinho", time.time())
            == "reservado", "09.caiu_entre_reserva_e_envio")
    esp2 = Espiao()
    rodar_eventos([evento(FADA, 1003, "Precinho", mid=1004)], esp2)
    r.check(esp2.enviados == [], "09.no_maximo_uma_vez", str(esp2.enviados))


def test_10_sem_destino_e_ancora_tardia(r):
    # sem post e sem nada pendente na curadoria: o alvo rodou sem virar post
    # (loja que não converte, duplicata descartada) — desfecho imediato
    esp = Espiao()
    DESFECHOS.clear()
    res = rodar_eventos([evento(FUMOTOM, 1101, "Esgotado")], esp)
    r.check(res == ["agendado"] and esp.enviados == [] and DESFECHOS == ["sem_destino"],
            "10.sem_destino_nao_sai", f"{DESFECHOS} {esp.enviados}")
    # o alvo está SEGURADO na curadoria: espera; a curadoria solta e o post
    # sai durante a espera → responde
    dest = post(novo_dest())
    retida_pendente(FUMOTOM, 1102)
    esp2 = Espiao()
    ev = evento(FUMOTOM, 1102, "Esgotado")

    async def tardia():
        _init_globals()               # primitivas asyncio no loop do teste
        with Rapido(esp2, prazo=1.0, passos=(0.0, 0.02)):
            comentarios.ao_receber(ev)
            await asyncio.sleep(0.05)
            r.check(not esp2.enviados, "10.nao_responde_com_alvo_pendente", str(esp2.enviados))
            ancora(FUMOTOM, 1102, dest)               # a curadoria soltou o post
            retida_pendente(FUMOTOM, 1102, estado="liberada")
            await asyncio.gather(*list(comentarios._TAREFAS))
    asyncio.run(tardia())
    r.check(esp2.enviados == [(dest, "Esgotado")], "10.ancora_tardia_envia", str(esp2.enviados))
    # segurado e o prazo do lote venceu: desfecho seguro, nenhuma resposta
    retida_pendente(FUMOTOM, 1103)
    esp3 = Espiao()
    DESFECHOS.clear()
    rodar_eventos([evento(FUMOTOM, 1103, "Esgotado")], esp3, prazo=0.05)
    r.check(esp3.enviados == [] and DESFECHOS == ["indefinido"], "10.prazo_vencido_nao_responde",
            f"{DESFECHOS} {esp3.enviados}")


def test_11_post_fundido_ou_apagado(r):
    d1, d2 = post(novo_dest(), fused=12345), post(novo_dest(), apagado="pendente")
    ancora(PROMOTOM, 1201, d1)
    ancora(PROMOTOM, 1202, d2)
    esp = Espiao()
    rodar_eventos([evento(PROMOTOM, 1201, "Precin"), evento(PROMOTOM, 1202, "Precin")], esp)
    r.check(esp.enviados == [], "11.nao_envia", str(esp.enviados))


def test_12_falha_no_envio(r):
    dest = post(novo_dest())
    ancora(SAMUEL, 1301, dest)
    ancora(SAMUEL, 1302, dest)
    c1 = novo_msg()
    rodar_eventos([evento(SAMUEL, 1301, "PREÇÃO", mid=c1)], Espiao(erro=RuntimeError("rede caiu")))
    with _db() as db:
        row = db.execute("SELECT estado FROM comentario_repasse WHERE dest=?", (dest,)).fetchone()
    ancora(PROMOTOM, 1303, dest)
    esp = Espiao()
    res = rodar_eventos([evento(PROMOTOM, 1303, "CORREEE"),            # outro grupo
                         evento(SAMUEL, 1301, "PREÇÃO", mid=c1)], esp)    # o mesmo, de novo
    r.check(row == ("falhou",) and esp.enviados == [], "12.falhou_segura_a_vaga",
            f"{row} {res} {esp.enviados}")


def test_13_midia_vai_so_o_texto(r):
    dest = post(novo_dest())
    ancora(FADA_CUPONS, 1401, dest)
    esp = Espiao()
    rodar_eventos([evento(FADA_CUPONS, 1401, "Esgotado ❌", media=object())], esp)
    r.check(esp.enviados == [(dest, "Esgotado ❌")], "13.so_texto", str(esp.enviados))


def test_14_nunca_vira_oferta(r):
    with _db() as db:
        antes = db.execute("SELECT COUNT(*) FROM post_estado").fetchone()[0] \
            - db.execute("SELECT COUNT(*) FROM post_estado WHERE msg_id_dest>50000").fetchone()[0]
    dest = post(novo_dest())
    ancora(PROMOTOM, 1501, dest)
    rodar_eventos([evento(PROMOTOM, 1501, "De graça")], Espiao())
    with _db() as db:
        depois = db.execute("SELECT COUNT(*) FROM post_estado").fetchone()[0] \
            - db.execute("SELECT COUNT(*) FROM post_estado WHERE msg_id_dest>50000").fetchone()[0]
    r.check(antes == depois, "14.nenhum_post_novo", f"{antes} {depois}")
    arvore = ast.parse(open(os.path.join(RAIZ, "pipeline", "comentarios.py"),
                            encoding="utf-8").read())
    importados = {n.module for n in ast.walk(arvore) if isinstance(n, ast.ImportFrom) and n.module}
    importados |= {a.name for n in ast.walk(arvore) if isinstance(n, ast.ImportFrom)
                   for a in n.names}
    proibidos = {"publicacao", "orchestrator", "orchestrator_pipeline", "normalizacao",
                 "processar", "pipeline.publicacao", "pipeline.orchestrator"}
    r.check(not (importados & proibidos), "14.nao_toca_o_pipeline", str(importados & proibidos))


# ── 15–24: o comentário SOLTO ─────────────────────────────────────
def oferta(chat, titulo, idade_s, mid=None, link="https://meli.la/1abc"):
    """Mensagem de OFERTA da fonte (entra na memória; o pipeline é outro)."""
    return evento(chat, None, f"{titulo}\n\nR$ 999\n{link}", mid=mid, idade_s=idade_s)


def limpar_memoria():
    comentarios._RECENTES.clear()


def test_15_solto_lote_caso_real_tvs(r):
    limpar_memoria()
    hisense, philco, coment = 113624 + 10**6, 113625 + 10**6, 113626 + 10**6
    d_hisense = post(novo_dest())        # publicada primeiro (04:21)
    d_philco = post(novo_dest())         # publicada depois (04:23): o ÚLTIMO post do lote
    ancora(PROMOTOM, philco, d_philco)
    ancora(PROMOTOM, hisense, d_hisense)
    esp = Espiao()
    res = rodar_eventos([
        oferta(PROMOTOM, "Liquidificador Arno Powermix 700W LQ35", 815),
        oferta(PROMOTOM, 'Smart TV Hisense 50Q6QVV 50" 4K QLED Preto', 305, mid=hisense),
        oferta(PROMOTOM, 'Smart TV Philco PTV50VA4RG 50" 4K DLED Dolby Audio', 161, mid=philco),
        evento(PROMOTOM, None, "Precin nas TV's!", mid=coment),
    ], esp)
    r.check(res[-1] == "agendado" and esp.enviados == [(d_philco, "Precin nas TV's!")],
            "15.tv_mais_nova", f"{res} {esp.enviados}")
    r.check(res[:3] == ["nao_e_resposta"] * 3, "15.oferta_nunca_e_comentario", str(res))
    # a Philco não saiu no nosso canal (curadoria, filtro…): vai para a Hisense
    limpar_memoria()
    h2, p2, c2 = novo_msg(), novo_msg(), novo_msg()
    d_h2 = post(novo_dest())
    ancora(PROMOTOM, h2, d_h2)
    esp2 = Espiao()
    rodar_eventos([
        oferta(PROMOTOM, 'Smart TV Hisense 50Q6QVV 50" 4K QLED Preto', 305, mid=h2),
        oferta(PROMOTOM, 'Smart TV Philco PTV50VA4RG 50" 4K DLED Dolby Audio', 161, mid=p2),
        evento(PROMOTOM, None, "Precin nas TV's!", mid=c2),
    ], esp2)
    r.check(esp2.enviados == [(d_h2, "Precin nas TV's!")], "15.outra_tv_do_lote",
            str(esp2.enviados))


def test_16_solto_imediato(r):
    limpar_memoria()
    tv, c = novo_msg(), novo_msg()
    d = post(novo_dest())
    ancora(FADA, tv, d)
    esp = Espiao()
    rodar_eventos([
        oferta(FADA, "🔥 Panela De Pressão Mimo Style Presscook 6,8l", 1300),
        oferta(FADA, "🔥 Smart Tv LG Qned Mini Led Ai 4k Qned70 75 Polegadas 2026", 41, mid=tv),
        evento(FADA, None, "Ótimo preço!", mid=c),
    ], esp)
    r.check(esp.enviados == [(d, "Ótimo preço!")], "16.oferta_logo_antes", str(esp.enviados))
    # álbum: a oferta com legenda e as outras fotos SEM texto logo depois —
    # as fotos não viram "a mensagem anterior"
    limpar_memoria()
    alb, c2 = novo_msg(), None
    d2 = post(novo_dest())
    ancora(FADA, alb, d2)
    esp2 = Espiao()
    fotos = [evento(FADA, None, "", idade_s=39), evento(FADA, None, "", idade_s=39)]
    rodar_eventos([oferta(FADA, "🔥 Air Fryer Mondial 5L", 40, mid=alb)] + fotos
                  + [evento(FADA, None, "Precinho!")], esp2)
    r.check(esp2.enviados == [(d2, "Precinho!")], "16.album", str(esp2.enviados))
    casos = {
        "anterior_velho": [oferta(SAMUEL, "🔥 Monitor Gamer Alienware 27", 1000)],
        "anterior_nao_e_oferta": [oferta(SAMUEL, "🔥 Monitor Gamer Alienware 27", 60),
                                  evento(SAMUEL, None, "Bom dia, pessoal", idade_s=30)],
        "anterior_e_cupom": [oferta(SAMUEL, "🔥 Cupom Mercado Livre", 40)],
    }
    for nome, antes in casos.items():
        limpar_memoria()
        for ev in antes:
            if hasattr(ev, "message") and ev.message.id:
                ancora(SAMUEL, ev.message.id, post(novo_dest()))
        esp = Espiao()
        res = rodar_eventos(antes + [evento(SAMUEL, None, "PRECINHO!!!!")], esp)
        r.check(res[-1] == "solto_sem_alvo:imediato_sem_post" and esp.enviados == [],
                f"16.{nome}", f"{res} {esp.enviados}")


def test_17_solto_cupom_e_loja(r):
    # fala de CUPOM → não sai (aponta para o post errado)
    limpar_memoria()
    o = novo_msg()
    ancora(FADA, o, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([oferta(FADA, "🔥 Smart Tv Semp 40 Qled", 30, mid=o),
                         evento(FADA, None, "Cupom R$300 OFF esgotado")], esp)
    r.check(res[-1] == "solto_sem_alvo:fala_de_cupom" and esp.enviados == [],
            "17.cupom", f"{res} {esp.enviados}")
    # post de produto sem link no texto (link num botão) não é comentário,
    # mesmo com preço e com o mesmo produto logo antes
    limpar_memoria()
    f1 = novo_msg()
    ancora(FUMOTOM, f1, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([
        oferta(FUMOTOM, "Fonte Gamer Rise Mode Elektra, 650W, Bronze", 60, mid=f1),
        evento(FUMOTOM, None, "Fonte Gamer Rise Mode Elektra, 650W, Bronze\n\nR$ 299\n\n-Anúncio"),
    ], esp)
    r.check(res[-1] == "solto_sem_alvo:parece_post" and esp.enviados == [],
            "17.post_sem_link_nao_e_comentario", f"{res} {esp.enviados}")
    # loja que NÃO converte → não sai nunca
    limpar_memoria()
    res = rodar_eventos([oferta(PROMOTOM, "Monitor Gamer LG", 30, link="https://tidd.ly/4BPQQwd"),
                         evento(PROMOTOM, None, "Kabum surtou, precinho")], Espiao())
    r.check(res[-1] == "recusado:loja_que_nao_converte", "17.loja_que_nao_converte", str(res))
    # elogio de LOJA que converte ("Só precin na Amazon", promotom/103723) → a
    # oferta mais nova DESSA loja no lote, mesmo com outra loja depois dela
    limpar_memoria()
    amz, ml = novo_msg(), novo_msg()
    d_amz = post(novo_dest())
    ancora(PROMOTOM, amz, d_amz)
    ancora(PROMOTOM, ml, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([
        oferta(PROMOTOM, "Fone Bluetooth JBL Tune 520BT", 90, mid=amz, link="https://amzn.to/3AbC"),
        oferta(PROMOTOM, "Air Fryer Mondial 4L", 40, mid=ml, link="https://meli.la/1abc"),
        evento(PROMOTOM, None, "Só precin na Amazon"),
    ], esp)
    r.check(esp.enviados == [(d_amz, "Só precin na Amazon")], "17.loja_que_converte",
            f"{res} {esp.enviados}")
    esp = Espiao()
    res = rodar_eventos([evento(SAMUEL, None, "Só PREÇÃO no ML, CORRE que jaja esgota tudo!")], esp)
    r.check(res[-1] == "solto_sem_alvo:loja_sem_post" and esp.enviados == [],
            "17.loja_sem_oferta_dela", f"{res} {esp.enviados}")


def test_18_fada_dos_cupons_solto_nunca(r):
    limpar_memoria()
    o = novo_msg()
    ancora(FADA_CUPONS, o, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([oferta(FADA_CUPONS, "🚨 CUPOM SHOPEE 🚨", 20, mid=o),
                         evento(FADA_CUPONS, None, "Esgotado ❌"),
                         evento(FADA_CUPONS, None, "CORREEEEEEEEEEEEE")], esp)
    r.check(res[1:] == ["solto_fora", "solto_fora"] and esp.enviados == [],
            "18.nao_sai", f"{res} {esp.enviados}")
    # nas fontes de produto: solto de usuário comum e solto velho também não saem
    limpar_memoria()
    o2 = novo_msg()
    ancora(PROMOTOM, o2, post(novo_dest()))
    esp2 = Espiao()
    res2 = rodar_eventos([oferta(PROMOTOM, "Monitor Gamer LG UltraGear 24", 20, mid=o2),
                          evento(PROMOTOM, None, "Precinho!", post_canal=False),
                          evento(PROMOTOM, None, "Precinho!", idade_s=3600)], esp2)
    r.check(res2[1:] == ["nao_e_post_do_canal", "velho"] and esp2.enviados == [],
            "18.usuario_e_velho_fora", f"{res2} {esp2.enviados}")


def test_19_nomeia_produto_fora_do_lote(r):
    limpar_memoria()
    o = novo_msg()
    ancora(PROMOTOM, o, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([oferta(PROMOTOM, "Liquidificador Arno Powermix 700W LQ35", 40, mid=o),
                         evento(PROMOTOM, None, "Precin nas TV's!")], esp)
    r.check(res[-1] == "solto_sem_alvo:lote_sem_post" and esp.enviados == [],
            "19.nao_cai_para_o_imediato", f"{res} {esp.enviados}")


def test_20_memoria(r):
    limpar_memoria()                       # reinício: nada na memória
    esp = Espiao()
    res = rodar_eventos([evento(PROMOTOM, None, "Precinho!")], esp)
    r.check(res == ["solto_sem_alvo:imediato_sem_post"] and esp.enviados == [],
            "20.reinicio_nao_sai", str(res))
    limpar_memoria()
    evs = [oferta(PROMOTOM, f"Produto {i}", 500 - i) for i in range(comentarios.RECENTES_MAX + 30)]
    rodar_eventos(evs, Espiao())
    fila = comentarios._RECENTES[PROMOTOM]
    r.check(len(fila) == comentarios.RECENTES_MAX and fila[-1].titulo.startswith("Produto"),
            "20.limite_por_fonte", str(len(fila)))
    limpar_memoria()


def test_21_autopromocao_solta_nunca(r):
    limpar_memoria()
    o = novo_msg()
    ancora(PROMOTOM, o, post(novo_dest()))
    esp = Espiao()
    res = rodar_eventos([
        oferta(PROMOTOM, "Monitor Gamer LG UltraGear 24", 30, mid=o),
        evento(PROMOTOM, None, "Fumotom pocando\nhttps://t.me/fumotom"),     # promotom/101528
        evento(PROMOTOM, None, "Pocando! https://t.me/fumotom/23632"),       # promotom/108195
        evento(PROMOTOM, None, "so preçao no grupo"),                        # promotom/103587
        evento(PROMOTOM, None, "Vem pro Fumo https://t.me/fumotom/18526"),   # promotom/106043
        evento(PROMOTOM, None, "Cupom PROMOTOM2 liberado!"),
    ], esp)
    r.check(esp.enviados == [] and all(x.startswith("recusado:") for x in res[1:]),
            "21.nada_sai", f"{res} {esp.enviados}")


def test_22_vocabulario_unico_com_a_curadoria(r):
    import importlib
    td = importlib.import_module("test_destaque")
    falhas = [(o, t) for o, t in td.REAIS
              if len(t) <= sinal.TAMANHO_MAX and "?" not in t
              and not sinal.avaliar(t, "promotom", 1).aceito]
    r.check(falhas == [], "22.destaque_e_sinal", str(falhas))


def test_23_politica_pura(r):
    arvore = ast.parse(open(os.path.join(RAIZ, "pipeline", "comentario_sinal.py"),
                            encoding="utf-8").read())
    mods = {n.module for n in ast.walk(arvore) if isinstance(n, ast.ImportFrom) and n.module}
    mods |= {a.name for n in ast.walk(arvore) if isinstance(n, ast.Import) for a in n.names}
    r.check(mods <= {"__future__", "re", "unicodedata", "typing", "pipeline.destaque",
                     "pipeline.institucional"}, "23.so_stdlib_e_vocabulario", str(mods))


def test_24_casos_reais_do_corpus(r):
    import json
    casos = json.load(open(os.path.join(RAIZ, "tests", "dados", "comentarios_soltos_reais.json"),
                           encoding="utf-8"))
    erros = []
    for c in casos:
        recentes = [sinal.Recente(x["id"], c["ts"] - x["antes_s"], x["titulo"], x["oferta"],
                                  x.get("loja", "")) for x in c["anteriores"]]
        d = sinal.avaliar(c["texto"], c["canal"], 0)
        if not d.aceito:
            got = ([], "recusado:" + d.motivo)
        else:
            alvos, como = sinal.alvo_solto(d.texto, c["id"], c["ts"], recentes)
            got = (list(alvos[:1]), como)
        if [got[0], got[1]] != [c["alvo"], c["como"]]:
            erros.append(f"{c['post']} {c['texto'][:30]!r}: {got} ≠ {c['alvo']} {c['como']}")
    r.check(len(casos) >= 40 and erros == [], "24.um_a_um", f"{len(casos)} casos\n" + "\n".join(erros))


def test_25_dona_do_post_mesmo_texto_e_limite(r):
    """Decisão do Léo, 09/11/2026: o primeiro grupo que comenta é o dono das
    respostas do post; ele pode comentar de novo, VÁRIAS vezes, com textos
    distintos (Fada dos Cupons: "Liberado!" e depois "Esgotado"); outro grupo
    não; o mesmo texto não repete; teto de segurança de MAX_POR_POST (5)."""
    from database_comentarios import MAX_POR_POST, db_comentario_dono
    dest = post(novo_dest(), "🚨 CUPOM SHOPEE 🚨\n\n🎟 R$20 OFF\nlink")
    alvo = novo_msg()
    ancora(FADA_CUPONS, alvo, dest)
    ancora(PROMOTOM, alvo, dest)
    esp = Espiao()
    DESFECHOS.clear()
    rodar_eventos([
        evento(FADA_CUPONS, alvo, "Liberado!"),             # dona do post (1)
        evento(PROMOTOM, alvo, "Precinho"),                 # outro grupo → não
        evento(FADA_CUPONS, alvo, "❌ Esgotado"),            # mesma fonte → sai (2)
        evento(FADA_CUPONS, alvo, "Esgotado ❌"),            # mesmo texto → não
        evento(FADA_CUPONS, alvo, "Voltou!"),               # (3)
        evento(FADA_CUPONS, alvo, "Vai esgotar rápido!"),   # (4)
        evento(FADA_CUPONS, alvo, "BUG"),                   # (5)
        evento(FADA_CUPONS, alvo, "Ainda tem!"),            # 6ª → teto
    ], esp)
    r.check(MAX_POR_POST == 5 and [t for _, t in esp.enviados] ==
            ["Liberado!", "❌ Esgotado", "Voltou!", "Vai esgotar rápido!", "BUG"],
            "25.enviados", str(esp.enviados))
    r.check(DESFECHOS == ["enviado", "lote_de_outra_fonte", "enviado", "mesmo_texto",
                          "enviado", "enviado", "enviado", "limite"], "25.desfechos",
            str(DESFECHOS))
    r.check(db_comentario_dono(dest) == str(FADA_CUPONS), "25.dona_persistida",
            str(db_comentario_dono(dest)))

if __name__ == "__main__":
    sys.exit(rodar(globals(), "COMENTÁRIOS · repasse seletivo · caso real 34670"))
