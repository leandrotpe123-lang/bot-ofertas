"""
COMENTÁRIOS NO CANAL DE CUPONS — a resposta que sai no principal sai também
na cópia do post no @FullPromotionCupons.

Pedido do dono (29/11/2026): "quando disparasse no de promoção, tinha que
disparar no de cupom também". O repasse de comentários (pipeline.comentarios)
respondia SÓ o post do canal principal; o post que também está no canal de
cupons (pipeline.espelho_cupons) ficava sem o comentário lá.

CASO REAL (produção, 28/11/2026, UTC):
  02:08:12  fadadoscupons/19136 → nosso post 43474 (mercadolivre|cup|BFMP100);
            ⏱ [ENVIO_MS] destino=cupons op=copia — a cópia no canal de cupons
  02:20:51  fadadoscupons/19137 "Esse tá muito bom!\\n#" (resposta ao 19136)
            → 💬 [COMENTARIO_OK] … post:43474 resposta=43490 — só no principal
Outros do mesmo jeito (22–29/11): fadadoscupons/19098 "Esgotou!" (post 43193),
fadapromos/15186 "Cupom ativou!" (40621), 15386 "Cupom esgotou!" (42021).

REGRA: a resposta no canal de cupons é consequência da resposta no principal —
só depois de ela sair com prova (id). Ela entra na FILA DO POST do canal de
cupons (depois da cópia que ainda está sendo criada, de uma edição) e lê o
vínculo quando roda: sem cópia (post de produto, cópia AUSENTE — o dono
apagou —, canal desligado) nada sai. Mesmo texto, texto puro, sem prévia,
NÃO silenciosa, marcando a cópia. Falha lá nunca afeta o principal nem o
registro do comentário; falha de conexão NÃO repete (o envio pode ter
entrado — nunca duas respostas iguais); FloodWait repete (não enviou).

  01  caso real 19136/19137: resposta no principal E na cópia, mesmo texto,
      reply_to = a cópia, parse_mode None, sem prévia, não silenciosa
  02  post de produto (sem cópia) → só o principal
  03  cópia AUSENTE (o dono apagou) → nada no canal de cupons; também a que
      VIRA ausente enquanto a resposta espera na fila do post
  04  canal desligado → nada, nenhuma tarefa
  05  resposta do principal falhou → nada no canal de cupons
  06  ORDEM: a cópia ainda sendo criada → a resposta espera e marca ELA
  07  falha de conexão no canal de cupons → um envio só, registro intacto;
      FloodWait → espera e envia
  08  só a medição: ⏱ [ENVIO_MS] destino=cupons op=resposta (o módulo não
      loga mais nada)

    python tests/test_comentarios_cupons.py
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_comentarios import (FADA_CUPONS, PROMOTOM, Espiao, Rapido, ancora,  # noqa: E402
                              evento, novo_dest, post)
from _harness_e5 import rodar                                   # noqa: E402
import client as modulo_client                                  # noqa: E402
from database import db_espelho_set                             # noqa: E402
from database_conexao import _db                                # noqa: E402
from globals import _init_globals                               # noqa: E402
from pipeline import comentarios, espelho_cupons                # noqa: E402
from telethon.errors import FloodWaitError                      # noqa: E402

CANAL = "FullPromotionCupons"
TEXTO_19137 = "Esse tá muito bom!\n#"
POST_43474 = ("🔥 Cupom Mercado Livre\n\n🎟 R$ 100 OFF: `BFMP100`\n\n✅ Resgate aqui:\n"
              "https://meli.la/abc")


class CanalCupons:
    """O Telegram do canal de cupons: guarda cada envio (com os kwargs)."""
    def __init__(self, falhas=()):
        self.envios, self.falhas, self.id = [], list(falhas), 500

    async def send_message(self, dest, texto, **kw):
        if self.falhas:
            falha = self.falhas.pop(0)
            if falha is not None:
                raise falha
        self.id += 1
        self.envios.append((dest, texto, kw))
        return types.SimpleNamespace(id=self.id)


def _rodar(eventos, espiao, canal, ligado=True, antes=None):
    """Entrega os comentários e espera o repasse E o canal de cupons."""
    rapido = Rapido(espiao)
    rapido.__enter__()
    velho_env = os.environ.get("CANAL_CUPONS")
    velho_cli = getattr(modulo_client, "client", None)

    async def corpo():
        _init_globals()
        modulo_client.client = canal
        if ligado:
            os.environ["CANAL_CUPONS"] = CANAL
        else:
            os.environ.pop("CANAL_CUPONS", None)
        espelho_cupons.iniciar()
        if antes is not None:
            antes()
        tarefas = 0
        for ev in eventos:
            comentarios.ao_receber(ev)
            while comentarios._TAREFAS:
                await asyncio.gather(*list(comentarios._TAREFAS))
        tarefas = len(espelho_cupons._tarefas)
        while espelho_cupons._tarefas:
            await asyncio.wait(set(espelho_cupons._tarefas), timeout=5)
        await espelho_cupons.encerrar()
        return tarefas
    try:
        return asyncio.run(corpo())
    finally:
        rapido.__exit__()
        modulo_client.client = velho_cli
        if velho_env is None:
            os.environ.pop("CANAL_CUPONS", None)
        else:
            os.environ["CANAL_CUPONS"] = velho_env
        espelho_cupons.iniciar()


def _post_com_copia(chat, alvo, copia):
    dest = post(novo_dest(), POST_43474)
    ancora(chat, alvo, dest)
    if copia is not None:
        db_espelho_set(dest, copia)
    return dest


def _registro(dest):
    with _db() as db:
        return db.execute("SELECT estado,resposta FROM comentario_repasse WHERE dest=?",
                          (dest,)).fetchone()


# ══════════════════════════════════════════════════════════════════
def test_01_caso_real_19136_19137(r):
    dest = _post_com_copia(FADA_CUPONS, 19136, 7001)
    esp, canal = Espiao(), CanalCupons()
    _rodar([evento(FADA_CUPONS, 19136, TEXTO_19137, mid=19137)], esp, canal)
    r.check(esp.enviados == [(dest, TEXTO_19137)], "01.principal_respondido", str(esp.enviados))
    r.check(len(canal.envios) == 1, "01.uma_resposta_no_canal_de_cupons", str(canal.envios))
    if canal.envios:
        d, texto, kw = canal.envios[0]
        r.check(d == CANAL and texto == TEXTO_19137, "01.mesmo_texto_no_canal", f"{d} {texto!r}")
        r.check(kw.get("reply_to") == 7001, "01.marca_a_copia", str(kw))
        r.check(kw.get("parse_mode", "md") is None and kw.get("link_preview") is False
                and kw.get("silent") is False, "01.puro_sem_previa_nao_silencioso", str(kw))
    r.check(_registro(dest) == ("enviado", esp.id), "01.registro_do_principal", str(_registro(dest)))


def test_02_produto_sem_copia(r):
    dest = _post_com_copia(PROMOTOM, 113150, None)
    esp, canal = Espiao(), CanalCupons()
    _rodar([evento(PROMOTOM, 113150, "Isso é preção de vdd")], esp, canal)
    r.check(esp.enviados == [(dest, "Isso é preção de vdd")] and canal.envios == [],
            "02.so_o_principal", f"{esp.enviados} {canal.envios}")


def test_03_copia_ausente(r):
    _post_com_copia(FADA_CUPONS, 19098, espelho_cupons._AUSENTE)
    esp, canal = Espiao(), CanalCupons()
    _rodar([evento(FADA_CUPONS, 19098, "Esgotou!")], esp, canal)
    r.check(len(esp.enviados) == 1 and canal.envios == [], "03.nada_no_canal_de_cupons",
            f"{esp.enviados} {canal.envios}")
    # a cópia VIRA ausente enquanto a resposta espera na fila do post (a
    # operação anterior descobre que o dono a apagou): lida na hora → nada
    dest = _post_com_copia(FADA_CUPONS, 19097, 7008)
    esp, canal = Espiao(), CanalCupons()

    def descobrindo():
        async def descobre():
            await asyncio.sleep(0.05)
            db_espelho_set(dest, espelho_cupons._AUSENTE)
        espelho_cupons._encadear(dest, descobre)
    _rodar([evento(FADA_CUPONS, 19097, "Esgotou!")], esp, canal, antes=descobrindo)
    r.check(len(esp.enviados) == 1 and canal.envios == [], "03.virou_ausente_na_fila",
            f"{esp.enviados} {canal.envios}")


def test_04_canal_desligado(r):
    _post_com_copia(FADA_CUPONS, 19099, 7002)
    esp, canal = Espiao(), CanalCupons()
    tarefas = _rodar([evento(FADA_CUPONS, 19099, "Esgotou!")], esp, canal, ligado=False)
    r.check(len(esp.enviados) == 1 and canal.envios == [] and tarefas == 0,
            "04.inerte", f"{esp.enviados} {canal.envios} tarefas={tarefas}")


def test_05_principal_falhou(r):
    dest = _post_com_copia(FADA_CUPONS, 19100, 7003)
    esp, canal = Espiao(erro=RuntimeError("principal fora")), CanalCupons()
    _rodar([evento(FADA_CUPONS, 19100, "Esgotou!")], esp, canal)
    r.check(canal.envios == [] and _registro(dest) == ("falhou", None),
            "05.nada_no_canal_de_cupons", f"{canal.envios} {_registro(dest)}")


def test_06_copia_ainda_sendo_criada(r):
    dest = _post_com_copia(FADA_CUPONS, 19101, None)
    esp, canal = Espiao(), CanalCupons()

    def criando():
        async def cria():                     # a cópia que ainda está saindo
            await asyncio.sleep(0.05)
            db_espelho_set(dest, 7004)
        espelho_cupons._encadear(dest, cria)
    _rodar([evento(FADA_CUPONS, 19101, "Esgotou!")], esp, canal, antes=criando)
    r.check([kw.get("reply_to") for _d, _t, kw in canal.envios] == [7004],
            "06.espera_e_marca_a_copia_nova", str(canal.envios))


def test_07_falhas_no_canal_de_cupons(r):
    dest = _post_com_copia(FADA_CUPONS, 19102, 7005)
    esp, canal = Espiao(), CanalCupons(falhas=[ConnectionError("caiu"), None])
    _rodar([evento(FADA_CUPONS, 19102, "Esgotou!")], esp, canal)
    r.check(canal.envios == [] and len(canal.falhas) == 1, "07.conexao_nao_repete",
            f"{canal.envios} restantes={len(canal.falhas)}")
    r.check(len(esp.enviados) == 1 and _registro(dest) == ("enviado", esp.id),
            "07.principal_e_registro_intactos", str(_registro(dest)))
    _post_com_copia(FADA_CUPONS, 19103, 7006)
    esp, canal = Espiao(), CanalCupons(falhas=[FloodWaitError(0)])
    _rodar([evento(FADA_CUPONS, 19103, "Esgotou!")], esp, canal)
    r.check([kw.get("reply_to") for _d, _t, kw in canal.envios] == [7006],
            "07.floodwait_espera_e_envia", str(canal.envios))


def test_08_so_a_medicao(r):
    _post_com_copia(FADA_CUPONS, 19104, 7007)
    linhas = []

    class Coletor(logging.Handler):
        def emit(self, rec):
            linhas.append(rec.getMessage())
    h = Coletor()
    raiz = logging.getLogger()
    alvos = [raiz] + [logging.getLogger(n) for n in list(logging.root.manager.loggerDict)]
    for lg in alvos:
        lg.addHandler(h)
    try:
        _rodar([evento(FADA_CUPONS, 19104, "Esgotou!")], Espiao(), CanalCupons())
    finally:
        for lg in alvos:
            lg.removeHandler(h)
    do_canal = [l for l in linhas if "destino=cupons" in l]
    r.check(len(do_canal) >= 1 and all("op=resposta" in l for l in do_canal),
            "08.medicao_da_resposta", str(do_canal))


if __name__ == "__main__":
    sys.exit(rodar(globals(), "COMENTÁRIOS · também no canal de cupons"))
