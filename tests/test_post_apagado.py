"""
FRENTE M — o DONO apagou um post do canal de destino (decisão de 16/10):
a mensagem seguinte da mesma campanha vai para o POST QUE FICOU (não abre
post novo).

CASOS REAIS (prévia pública e logs da Railway):
  18/10 22:00–22:37 UTC — relâmpago ML de 20%: Promotom 111543 → post
    29716; Fada 17883 (2,1 min) → post 29717 (duplicata); o dono apagou o
    29716; Samuel 121892 (36,6 min) caiu no 29716 apagado (DUP_SILENCIOSO
    num post invisível, 6 × "message ID is invalid").
  17/10 02:59–03:02 UTC — Shopee 00h BRT: Promotom 111508 "Cupons Shopee"
    (seco) → 29546; Fada 17870 "Novo Cupom Shopee VIP" (2,8 min) → 29549;
    o dono apagou o 29546.

  01  18/10: apagado o post da Promotom → fundido no da Fada; a mensagem do
      Samuel vai para o que ficou (nenhum post novo, nenhuma edição no
      apagado); status ok
  02  17/10: seco × VIP (sem benefício, mesmo momento) → fundido no que ficou
  03  post sem par → APAGADO FICA APAGADO até o fim da vida: a edição da
      própria fonte e a mesma oferta por outra fonte não abrem post nem
      tocam o canal (antes, a edição da fonte trazia o post de volta);
      depois da vida, renasce como sempre
  03b sem par, outra versão da campanha (outra identidade) publica — em
      SOMBRA e em ATIVO (a regra não junta no apagado)
  04  benefício diferente, mesma fonte ou dois candidatos → nunca funde
  05  o que o PRÓPRIO worker apaga (remoção da fusão, substituição) é
      ignorado; o handler repete o aviso → idempotente
  06  conferência: get_messages volta vazio para o apagado → mesmo
      tratamento; o anotado pelo worker não entra
  07  post fora da vida: só marca a remoção ('ok')

  Endurecimento (revisão de 20/10):
  08  G1 — conferência por ID (conjuntos), nunca por posição: id omitido
      pelo Telegram é detectado; lista desalinhada, resposta malformada ou
      exceção não provam ausência
  09  G2 — a substituição só reenvia com a exclusão PROVADA (pts_count > 0);
      pts_count 0, vazio, desconhecido, exceção, exceção na 2ª tentativa e
      FloodWait longo terminam iguais: desmarca + conferência por id + None
  10  G3 — MessageIdInvalid não prova exclusão: uma chamada só (sem retry),
      com e sem mídia, exigindo ou não a imagem; quem decide é a
      confirmação por id
  11  _aplicar_evolucao → substituição sobre o post já apagado (aviso ainda
      não chegou): nenhum post novo; confirmado → silenciado
  [12 saiu com o espelho, 16/12/2026: era a falha do lado da cópia]

  Revisão independente (21/10):
  13  corrida no sobrevivente: escolhido fora dos locks, o candidato muda
      (benefício, fonte, rajada, deixa de ser cupb) ou surge outro → sob
      os locks a prova é refeita e NÃO funde; trocou para outro único →
      recomeça e funde nele
  14  conferência em massa (> 5 confirmados no lote): nada muda, nem
      parcial; quarentena + ❌ com ids e via; reavaliação um id por vez,
      com controle positivo, ≤ 5 mudanças por ciclo — falsa persistente
      (6), verdadeira (6), mista (7/3), sistêmica, limite exato (5);
      aviso do Telegram não trava
  15  encerramento: task do handler esperando o lock + suspeita presa na
      confirmação + suspeita que termina no prazo → encerrar() fecha a
      admissão, drena com prazo, cancela aguardando; nada vivo, nenhum uso
      de Telegram/banco depois, nenhuma exceção solta
  16  handler registrado por instalar() só agenda e chega à fusão;
      exceção depois dos locks (a marca da remoção) num id não derruba os
      outros
  17  caso real 30466 (21/10, ATIVO): aviso chegou → silenciado e o Samuel
      nunca vai para o apagado; aviso perdido → 1 chamada (antes 6) e a
      confirmação silencia, sem post novo
  18  resposta com id NÃO PEDIDO é malformada — no lote, na confirmação, no
      caminho unitário (quarentena e suspeita): nada funde, nada silencia,
      não é controle positivo; resposta válida segue fundindo

  O canal de CUPONS (decisão do dono, 14/12/2026; [Canais], 15/12/2026):
  24  handler: instalar_cupons registra só sobre o canal de cupons, só
      agenda, e o aviso chega à decisão do post que VIVE lá
  27  boot: o handler do canal de cupons só com o canal ligado, depois do
      do destino; sem intenção de cópia a conferir
  [19–23, 25, 26 e 28–44 saíram com o espelho, 16/12/2026, decisão do dono:
   a cópia dos posts de antes da separação, a exclusão espelhada entre os
   dois canais e as intenções de exclusão do worker]
  45  [Canais] o post que FICARIA tem mudança de canal em aberto: nada muda
      no banco (nem fusão, nem silêncio); fechada a mudança, funde

    python tests/test_post_apagado.py
"""
import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, _db, msg, publicar)
from test_cupom_sem_codigo import cenario as _cenario_base       # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from database import (db_exibida, db_get_post, db_ofertas_de_post,  # noqa: E402
                      db_registrar_post)
from pipeline import (apagados_pelo_worker,                       # noqa: E402
                      origem, post_apagado, publicacao, saida)
from pipeline.enriquecimento import enriquecer                   # noqa: E402
from pipeline.montagem import montar                             # noqa: E402

ML, SHP = "mercadolivre", "shopee"
TUTORIAL_P = ["https://produto.mercadolivre.com.br/MLB-63220587-tutorial-_JM"]   # Promotom/Samuel
TUTORIAL_F = ["https://produto.mercadolivre.com.br/MLB-26070781-tutorial-_JM"]   # Fada

P_111543 = ('Próximo Cupom 20% OFF Mercado Livre\n\n•Tutorial para resgate: \n1 Entre no APP do Meli aqui: '
            '\n2 Clique em "Início" no rodapé do APP \n3 Depois no carrossel no canto superior esquerdo '
            'clique em "CUPONS RELÂMPAGO TODOS OS DIAS" \n4 Resgate o cupom')
F_17883 = ('🔥 Cupom 20% OFF Mercado Livre Full\n\nResgate agora e use 00h\n\n🚨🚨 LEIA PARA RESGATAR:\n'
           '1. Entre no APP 👇\n2. Clique em "Início" no rodapé do APP\n3. Depois, escolha o banner '
           '“Cupons Relâmpago”\n4. Resgate o cupom')
S_121892 = ('🔥 Próximo Cupom 20% OFF Mercado Livre\n\n⚠️ Resgate agora e use MEIA-NOITE\n\n⭐️ Tutorial para '
            'resgate:\n1. Entre no APP do Meli aqui:\n2. Clique em "Início" no rodapé do APP\n3. Depois no '
            'carrossel no canto superior esquerdo clique em "CUPONS RELÂMPAGO TODOS OS DIAS"\n4. Resgate o '
            'cupom\n\nanúncio')
P_111508 = "Cupons Shopee\n\n-Resgate aqui:\n1 https://s.shopee.com.br/2B5snGi9NX\n2 https://s.shopee.com.br/qaVCprDoA"
F_17870 = ("🚨 Novo Cupom Shopee VIP\n\n✅ Resgate aqui : https://s.shopee.com.br/40aG8LLgaE\n\n"
           "🔝 Assine aqui (1 Mês Grátis): https://s.shopee.com.br/AKZmtpLNvr")
F_30 = F_17883.replace("20%", "30%")


def _recuar(seg):
    with _db() as db:
        db.execute("UPDATE post_estado SET janela_fim = janela_fim - ?, ts = ts - ?", (seg, seg))


def cenario(corpo, modo="SOMBRA"):
    """O modo da regra CUPOM-SEM-CÓDIGO fica FIXO no cenário: o teste não
    depende do padrão do config (o #22 liga ATIVO). Os casos reais — duas
    fontes, dois posts, o dono apaga um — aconteceram em SOMBRA; em ATIVO a
    regra já junta parte deles (o 03b cobre os dois modos)."""
    import config
    antigo = config.CUPOM_MODO
    config.CUPOM_MODO = modo
    post_apagado._QUARENTENA.clear()            # estado do processo: um cenário não vaza no outro
    try:
        return _cenario_base(corpo)
    finally:
        config.CUPOM_MODO = antigo


class _M:
    """Message do Telethon: o que importa à conferência é o id."""
    def __init__(self, i):
        self.id = i


def _post_de(n):
    return origem.consultar(n.chat, n.msg_id)


def _vivo(mid):
    e = db_get_post(mid) or {}
    return bool(e) and not e.get("fused_into") and not e.get("delete_status") \
        and float(e.get("janela_fim") or 0) > time.time()


# ══════════════════════════════════════════════════════════════════
def test_01_relampago_1810_mensagem_seguinte_vai_para_o_que_ficou(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(127)
        b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
        await publicar(b)
        pa, pb = _post_de(a), _post_de(b)
        out["dois_posts"] = (pa != pb, c.novos)
        out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
        ea = db_get_post(pa)
        out["fundido"] = (ea.get("fused_into"), ea.get("delete_status"))
        out["ancoras_a"] = db_ofertas_de_post(pa)
        novos_antes, edits_antes = c.novos, len(c.edits)
        _recuar(34 * 60 + 31)
        s = msg(SAMUEL, S_121892, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(s)
        out["samuel"] = (_post_de(s), pa, pb)
        out["sem_post_novo"] = c.novos == novos_antes
        out["sem_edicao_no_apagado"] = all(m != pa for m, _t in c.edits[edits_antes:])
        out["deletes"] = list(c.deletes)
    cenario(corpo)
    r.check(out["dois_posts"] == (True, 2), "01.hoje_dois_posts", str(out["dois_posts"]))
    pa, pb = out["samuel"][1], out["samuel"][2]
    r.check(out["feitos"] == [(pa, "fundido", pb)], "01.fundido_no_que_ficou", str(out["feitos"]))
    r.check(out["fundido"] == (pb, "ok"), "01.banco_fused_into_e_ok", str(out["fundido"]))
    r.check(out["ancoras_a"] == [], "01.ancoras_foram_para_o_que_ficou", str(out["ancoras_a"]))
    r.check(out["samuel"][0] == pb, "01.samuel_vai_para_o_que_ficou", str(out["samuel"]))
    r.check(out["sem_post_novo"], "01.nenhum_post_novo")
    r.check(out["sem_edicao_no_apagado"], "01.nenhuma_edicao_no_apagado")
    r.check(out["deletes"] == [], "01.nenhuma_chamada_de_delete_no_canal", str(out["deletes"]))


def test_02_shopee_1710_seco_x_vip_funde_no_que_ficou(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111508, plat=SHP)
        await publicar(a)
        _recuar(166)
        b = msg(FADA, F_17870, plat=SHP)
        await publicar(b)
        pa, pb = _post_de(a), _post_de(b)
        out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(pa != pb, "02.hoje_dois_posts")
    r.check(out["feitos"] == [(pa, "fundido", pb)], "02.fundido", str(out["feitos"]))


async def _editar(n):
    """A FONTE edita a mensagem `n` (mesmo chat e msg_id, texto novo)."""
    enr = enriquecer(n)
    await publicacao.enviar(await montar(n), n, enr=enr, is_edit=True)


def _intocado(c, antes, pa):
    novos, edits, deletes = antes
    return (c.novos == novos and len(c.deletes) == deletes
            and all(m != pa for m, _t in c.edits[edits:]))


def test_03_sem_par_fica_apagado_ate_o_fim_da_vida(r):
    # Apagado sem post que ficou: o post segue DONO da identidade e das
    # origens até o fim da vida, mas nada dele volta ao canal. Antes
    # (encerrar + esquecer) a edição da própria fonte — a Promotom edita o
    # "Próximo Cupom" — caía em NOVO ENVIO e o post apagado VOLTAVA.
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
        e = db_get_post(pa)
        out["banco"] = (e.get("fused_into"), e.get("delete_status"),
                        float(e.get("janela_fim") or 0) > time.time(),
                        bool(db_ofertas_de_post(pa)), db_exibida(pa))
        # 1. a fonte edita a própria mensagem
        antes = (c.novos, len(c.edits), len(c.deletes))
        a2 = msg(PROMOTOM, P_111543.replace("Próximo Cupom", "Cupom LIBERADO"),
                 urls_longas=TUTORIAL_P, plat=ML, msg_id=a.msg_id)
        await _editar(a2)
        out["edicao_da_fonte"] = _intocado(c, antes, pa)
        # 2. a mesma oferta (mesma identidade) por outra fonte, 30 min depois
        _recuar(30 * 60)
        antes = (c.novos, len(c.edits), len(c.deletes))
        s = msg(SAMUEL, S_121892, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(s)
        out["mesma_identidade"] = _intocado(c, antes, pa)
        # 3. a vida acabou: renasce como post novo (a régua de sempre)
        _recuar(31 * 60)
        n = c.novos
        s2 = msg(SAMUEL, S_121892, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(s2)
        out["depois_da_vida"] = (c.novos - n, _post_de(s2) != pa)
        out["pa"] = pa
    cenario(corpo)
    pa = out["pa"]
    r.check(out["feitos"] == [(pa, "silenciado", None)], "03.silenciado", str(out["feitos"]))
    r.check(out["banco"] == (None, "ok", True, True, set()),
            "03.vivo_e_dono_da_identidade_sem_nada_exibido", str(out["banco"]))
    r.check(out["edicao_da_fonte"], "03.edicao_da_fonte_nao_traz_o_post_de_volta")
    r.check(out["mesma_identidade"], "03.mesma_oferta_nao_abre_post")
    r.check(out["depois_da_vida"] == (1, True), "03.fim_da_vida_renasce", str(out["depois_da_vida"]))


def test_03b_outra_versao_da_campanha_publica(r):
    # O apagado sem par não é candidato de regra: a versão de OUTRA fonte
    # (outra identidade `cupb`) publica normalmente — também com a regra
    # CUPOM-SEM-CÓDIGO em ATIVO, que de outro modo a juntaria no apagado.
    import config
    for modo in ("SOMBRA", "ATIVO"):
        out = {}

        async def corpo(c):
            a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
            await publicar(a)
            pa = _post_de(a)
            await post_apagado.apagados([pa], "TELEGRAM")
            _recuar(127)
            n = c.novos
            b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
            await publicar(b)
            out["fada"] = (c.novos - n, _post_de(b) != pa)
        cenario(corpo, modo)
        r.check(out["fada"] == (1, True), f"03b.{modo}.fada_publica", str(out["fada"]))


def test_04_nunca_funde_sem_prova(r):
    casos = {
        # benefício diferente (20% × 30%): campanhas diferentes
        "beneficio_diferente": [(PROMOTOM, P_111543, TUTORIAL_P, 0), (FADA, F_30, TUTORIAL_F, 60)],
        # o outro post nasceu fora da rajada (8 min) do apagado
        "fora_da_rajada": [(PROMOTOM, P_111543, TUTORIAL_P, 0), (FADA, F_17883, TUTORIAL_F, 9 * 60)],
        # dois candidatos com o mesmo benefício: ambíguo
        "ambiguo": [(PROMOTOM, P_111543, TUTORIAL_P, 0), (FADA, F_17883, TUTORIAL_F, 60),
                    (SAMUEL, "🔥 Cupom Relâmpago 20% OFF Mercado Livre para Lojas Oficiais\n\nResgate agora",
                     TUTORIAL_P, 60)],
    }
    for nome, passos in casos.items():
        out = {}

        async def corpo(c, passos=passos):
            ns = []
            for chat, texto, urls, avanco in passos:
                if avanco:
                    _recuar(avanco)
                n = msg(chat, texto, urls_longas=urls, plat=ML)
                await publicar(n)
                ns.append(n)
            posts = [_post_de(n) for n in ns]
            out["distintos"] = len(set(posts)) == len(posts)
            out["feitos"] = await post_apagado.apagados([posts[0]], "TELEGRAM")
            out["outros_vivos"] = all(_vivo(p) for p in posts[1:])
            out["p0"] = posts[0]
        cenario(corpo)
        r.check(out["distintos"], f"04.{nome}.hoje_posts_separados")
        r.check(out["feitos"] == [(out["p0"], "silenciado", None)], f"04.{nome}.silencia_sem_fundir",
                str(out["feitos"]))
        r.check(out["outros_vivos"], f"04.{nome}.outros_intocados")
    # mesma fonte: nunca é "duplicata entre grupos"
    out = {}

    async def corpo_mesma(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(60)
        b = msg(PROMOTOM, F_17883, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(b)
        pa, pb = _post_de(a), _post_de(b)
        out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM") if pa != pb else "mesmo_post"
        out["pa"] = pa
    cenario(corpo_mesma)
    r.check(out["feitos"] in ("mesmo_post", [(out["pa"], "silenciado", None)]), "04.mesma_fonte_nao_funde",
            str(out["feitos"]))


def test_05_o_que_o_worker_apaga_e_ignorado_e_idempotente(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(60)
        b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
        await publicar(b)
        pa, pb = _post_de(a), _post_de(b)
        # o worker apaga (remoção física da fusão, substituição): anotado antes
        await saida.apagar_post(pa)
        out["anotado"] = apagados_pelo_worker.foi_o_worker(pa)
        out["do_worker"] = await post_apagado.apagados([pa], "TELEGRAM")
        out["vivo_ainda"] = _vivo(pa)
        # aviso repetido do dono sobre o b: o 1º funde/encerra, o 2º não muda nada
        out["b1"] = await post_apagado.apagados([pb], "TELEGRAM")
        out["b2"] = await post_apagado.apagados([pb], "TELEGRAM")
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["anotado"], "05.apagar_post_anota")
    r.check(out["do_worker"] == [] and out["vivo_ainda"], "05.exclusao_do_worker_ignorada",
            f"{out['do_worker']} vivo={out['vivo_ainda']}")
    r.check(len(out["b1"]) == 1 and out["b2"] == [], "05.idempotente", f"{out['b1']} {out['b2']}")


def test_05b_worker_anota_enquanto_o_handler_espera_o_lock(r):
    # A substituição anota o id e apaga segurando o lock do post: o aviso
    # chega, o handler espera o lock e, sob ele, vê a anotação.
    from pipeline import exclusao
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(60)
        b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
        await publicar(b)
        pa = _post_de(a)
        lk = await exclusao.lock_post(pa)
        async with lk:
            t = asyncio.get_running_loop().create_task(post_apagado.apagados([pa], "TELEGRAM"))
            await asyncio.sleep(0.05)               # o handler já passou do atalho e espera
            apagados_pelo_worker.marcar(pa)
        out["feitos"] = await t
        out["vivo"] = _vivo(pa)
    cenario(corpo)
    r.check(out["feitos"] == [] and out["vivo"], "05b.anotado_sob_o_lock_ignorado",
            f"{out['feitos']} vivo={out['vivo']}")


def test_06_conferencia_pega_o_aviso_perdido(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(127)
        b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
        await publicar(b)
        _recuar(30)
        x = msg(SAMUEL, "Cupom Shopee VIP\n\nResgate aqui", plat=SHP)
        await publicar(x)
        pa, pb, px = _post_de(a), _post_de(b), _post_de(x)
        apagados_pelo_worker.marcar(px)          # o worker apagando o px agora
        sumidos = {pa, px}
        perguntados = []

        async def get_messages(dest, ids=None):
            perguntados.append(list(ids))
            return [None if i in sumidos else _M(i) for i in ids]
        c.get_messages = get_messages
        post_apagado._CONFIRMAR_S = 0.0
        out["feitos"] = await post_apagado.conferir()
        out["perguntados"] = perguntados
        out["ids"] = (pa, pb, px)
        # um vazio isolado (1ª pergunta vazia, 2ª com a mensagem) não mexe em nada
        _recuar(1)
        y = msg(FADA, "Cupom Shopee VIP 2\n\nResgate", plat=SHP)
        await publicar(y)
        py = _post_de(y)
        respostas = iter([[None], [_M(py)]])

        async def soluco(dest, ids=None):
            return next(respostas) if ids == [py] else [_M(i) for i in ids]
        c.get_messages = soluco
        post_apagado.db_posts_vivos_recentes = lambda agora, lim, _o=post_apagado.db_posts_vivos_recentes: [py]
        try:
            out["soluco"] = await post_apagado.conferir()
        finally:
            post_apagado.db_posts_vivos_recentes = post_apagado.db_posts_vivos_recentes.__defaults__[0]
        out["py_vivo"] = _vivo(py)
    cenario(corpo)
    pa, pb, px = out["ids"]
    r.check(out["feitos"] == [(pa, "fundido", pb)], "06.conferencia_funde", str(out["feitos"]))
    r.check(len(out["perguntados"]) == 2 and set(out["perguntados"][0]) >= {pa, pb}
            and set(out["perguntados"][1]) == {pa, px},
            "06.lote_e_confirmacao_so_dos_sumidos", str(out["perguntados"]))
    r.check(out["soluco"] == [] and out["py_vivo"], "06.vazio_isolado_nao_mexe",
            f"{out['soluco']} vivo={out['py_vivo']}")


def test_07_fora_da_vida_so_marca_a_remocao(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        _recuar(3601)
        out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
        out["status"] = (db_get_post(pa) or {}).get("delete_status")
        out["pa"] = pa
    cenario(corpo)
    r.check(out["feitos"] == [(out["pa"], "fora_da_vida", None)], "07.fora_da_vida", str(out["feitos"]))
    r.check(out["status"] == "ok", "07.remocao_marcada", str(out["status"]))


# ══════════════════════════════════════════════════════════════════
# Endurecimento (revisão de 20/10): G1 conferência por id; G2 reenvio só
# com exclusão provada; G3 MessageIdInvalid não prova exclusão.
# ══════════════════════════════════════════════════════════════════
def _dois_posts(c_out):
    """pa (Promotom) e pb (Fada, 127 s depois): o par de 18/10."""
    async def montar_par():
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        _recuar(127)
        b = msg(FADA, F_17883, urls_longas=TUTORIAL_F, plat=ML)
        await publicar(b)
        return _post_de(a), _post_de(b)
    return montar_par


async def _drenar():
    """Espera as verificações agendadas pelo sinal de suspeita."""
    for _ in range(50):
        tarefas = [t for t in list(post_apagado._TAREFAS) if not t.done()]
        if not tarefas:
            return
        await asyncio.gather(*tarefas, return_exceptions=True)


def test_08_conferencia_por_id_nunca_por_posicao(r):
    casos = {
        # o Telegram OMITE o id apagado: a lista volta mais curta
        "omite": lambda pa, pb: (lambda ids: [_M(i) for i in ids if i != pa]),
        # desalinhada: um vazio de outro id na frente + os dois presentes
        "desalinhada": lambda pa, pb: (lambda ids: [None] + [_M(i) for i in ids]),
        # malformada: não é lista / item sem id — não prova ausência
        "nao_lista": lambda pa, pb: (lambda ids: None),
        "item_sem_id": lambda pa, pb: (lambda ids: [object() for _ in ids]),
    }
    esperado = {"omite": "fundido", "desalinhada": None, "nao_lista": None, "item_sem_id": None}
    for nome, fabrica in casos.items():
        out = {}

        async def corpo(c, fabrica=fabrica):
            pa, pb = await _dois_posts(out)()
            resp = fabrica(pa, pb)

            async def get_messages(dest, ids=None):
                return resp(list(ids))
            c.get_messages = get_messages
            post_apagado._CONFIRMAR_S = 0.0
            out["feitos"] = await post_apagado.conferir()
            out["vivos"] = (_vivo(pa), _vivo(pb))
            out["ids"] = (pa, pb)
        cenario(corpo)
        pa, pb = out["ids"]
        if esperado[nome] == "fundido":
            r.check(out["feitos"] == [(pa, "fundido", pb)], f"08.{nome}.detecta_por_id", str(out["feitos"]))
        else:
            r.check(out["feitos"] == [] and out["vivos"] == (True, True), f"08.{nome}.nao_mexe",
                    f"{out['feitos']} vivos={out['vivos']}")
    # exceção na pergunta: não prova ausência, nada muda
    out = {}

    async def corpo_exc(c):
        pa, pb = await _dois_posts(out)()

        async def explode(dest, ids=None):
            raise RuntimeError("rede")
        c.get_messages = explode
        try:
            await post_apagado.conferir()
            out["subiu"] = False
        except RuntimeError:
            out["subiu"] = True
        out["vivos"] = (_vivo(pa), _vivo(pb))
    cenario(corpo_exc)
    r.check(out["vivos"] == (True, True), "08.excecao.nao_mexe", str(out))


def _substituicao(delete, presente):
    """Roda a substituição de mídia do post pa com o `delete` dado. A
    conferência por id responde `presente` para pa."""
    from telethon.errors import FloodWaitError
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        perguntas = []
        chamadas = {"n": 0}

        async def delete_messages(dest, ids):
            chamadas["n"] += 1
            return delete(chamadas["n"], ids, FloodWaitError)

        async def get_messages(dest, ids=None):
            perguntas.append(list(ids))
            return [_M(i) for i in ids if presente]
        c.delete_messages = delete_messages
        c.get_messages = get_messages
        post_apagado._CONFIRMAR_S = 0.0
        post_apagado.registrar_suspeita()
        n0 = c.novos
        montada = await montar(a)
        out["sent"] = await saida._substituir_post_com_midia(pa, montada)
        out["anotado"] = apagados_pelo_worker.foi_o_worker(pa)
        await _drenar()
        out["novos"] = c.novos - n0
        out["perguntas"] = perguntas
        e = db_get_post(pa) or {}
        out["status"] = e.get("delete_status")
        out["pa"] = pa
    cenario(corpo)
    return out


def test_09_substituicao_so_reenvia_com_exclusao_provada(r):
    from _telethon_fakes import afetadas

    def _flood(seg):
        def f(n, ids, FW):
            if n == 1:
                try:
                    erro = FW(request=None, capture=seg)     # Telethon
                except TypeError:
                    erro = FW(seg)                           # bancada
                raise erro
            raise RuntimeError("delete recusado")
        return f
    casos = {
        # (delete, a mensagem ainda está no canal?)
        "pts_zero": (lambda n, ids, FW: afetadas(ids, 0), False),
        "vazio": (lambda n, ids, FW: [], True),
        "desconhecido": (lambda n, ids, FW: True, True),
        "excecao": (lambda n, ids, FW: (_ for _ in ()).throw(RuntimeError("rede")), True),
        "flood_e_excecao": (_flood(0), True),
        "flood_longo": (_flood(40), True),
    }
    for nome, (delete, presente) in casos.items():
        out = _substituicao(delete, presente)
        pa = out["pa"]
        r.check(out["sent"] is None and out["novos"] == 0, f"09.{nome}.nao_reenvia",
                f"sent={out['sent']} novos={out['novos']}")
        r.check(not out["anotado"], f"09.{nome}.desmarcado")
        r.check([pa] in out["perguntas"], f"09.{nome}.conferencia_por_id", str(out["perguntas"]))
        if presente:
            r.check(out["status"] is None, f"09.{nome}.no_ar_nada_muda",
                    f"status={out['status']}")
        else:
            r.check(out["status"] == "ok", f"09.{nome}.sumiu_silenciado",
                    f"status={out['status']}")
    out = _substituicao(lambda n, ids, FW: afetadas(ids, 1), False)
    r.check(out["sent"] is not None and out["novos"] == 1 and out["anotado"],
            "09.confirmada.reenvia", f"sent={out['sent']} novos={out['novos']}")


def test_10_message_id_invalid_nao_prova_exclusao(r):
    from telethon.errors import MessageIdInvalidError
    casos = {"sem_midia": (None, False, True), "midia_sem_exigir": (b"img", False, True),
             "midia_exigindo": (b"img", True, True)}
    for nome, (imagem, exigir, trocar) in casos.items():
        for presente in (True, False):
            out = {}

            async def corpo(c, imagem=imagem, exigir=exigir, trocar=trocar, presente=presente):
                a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
                await publicar(a)
                pa = _post_de(a)
                edits = {"n": 0}

                async def edit_message(dest, msg_id, texto, parse_mode=None, file=None):
                    edits["n"] += 1
                    raise MessageIdInvalidError(request=None)

                async def get_messages(dest, ids=None):
                    return [_M(i) for i in ids if presente]
                c.edit_message = edit_message
                c.get_messages = get_messages
                post_apagado._CONFIRMAR_S = 0.0
                post_apagado.registrar_suspeita()
                res = await saida.editar_msg(pa, "texto novo", imagem,
                                             exigir_imagem=exigir, trocar_midia=trocar)
                out["vivo_logo_apos"] = _vivo(pa)
                await _drenar()
                out["res"] = (res.ok, res.midia_aplicada)
                out["edits"] = edits["n"]
                out["vivo"] = _vivo(pa)
            cenario(corpo)
            tag = f"10.{nome}.{'no_ar' if presente else 'sumiu'}"
            r.check(out["edits"] == 1 and out["res"] == (False, False), f"{tag}.uma_chamada_sem_retry",
                    f"edits={out['edits']} res={out['res']}")
            r.check(out["vivo_logo_apos"], f"{tag}.sumiu_so_depois_de_confirmar")
            r.check(out["vivo"] == presente, f"{tag}.confirmacao_decide", f"vivo={out['vivo']}")


def test_11_evolucao_com_substituicao_nao_ressuscita_o_apagado(r):
    """O dono apagou o post e o aviso ainda não chegou: a evolução tenta
    editar (MessageIdInvalid) e cai na substituição — que não reenvia."""
    from types import SimpleNamespace
    from dataclasses import replace
    from telethon.errors import MessageIdInvalidError
    from _telethon_fakes import afetadas
    from pipeline import publicacao_aplicadores as ap
    for exigir in (True, False):
        out = {}

        async def corpo(c, exigir=exigir):
            a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
            await publicar(a)
            pa = _post_de(a)
            apagados = {pa}                       # o dono apagou no Telegram

            async def edit_message(dest, msg_id, texto, parse_mode=None, file=None):
                if msg_id in apagados:
                    raise MessageIdInvalidError(request=None)
                return _M(msg_id)

            async def delete_messages(dest, ids):
                lista = ids if isinstance(ids, list) else [ids]
                return afetadas(lista, sum(i not in apagados for i in lista))

            async def get_messages(dest, ids=None):
                return [_M(i) for i in ids if i not in apagados]
            c.edit_message, c.delete_messages, c.get_messages = edit_message, delete_messages, get_messages
            post_apagado._CONFIRMAR_S = 0.0
            post_apagado.registrar_suspeita()
            s = msg(SAMUEL, S_121892, urls_longas=TUTORIAL_P, plat=ML)
            montada = replace(await montar(s), imagem=b"img")
            d = SimpleNamespace(trocar_midia=True, exigir_imagem=exigir, permite_substituir=True,
                                novo_score=9, motivo="EVOLUI", motivo_midia="TROCA/upgrade",
                                score_atual=6, na_janela=True)
            estado = db_get_post(pa)
            n0 = c.novos
            await ap._aplicar_evolucao(montada, s, d, estado, pa, 0,
                                       list(db_ofertas_de_post(pa)), "teste", exibidas=None)
            await _drenar()
            out["novos"] = c.novos - n0
            out["status"] = (db_get_post(pa) or {}).get("delete_status")
            out["pa"] = pa
        cenario(corpo)
        tag = f"11.exigir_{exigir}"
        r.check(out["novos"] == 0, f"{tag}.nenhum_post_novo", f"novos={out['novos']}")
        r.check(out["status"] == "ok", f"{tag}.confirmado_e_silenciado",
                f"status={out['status']}")


# ══════════════════════════════════════════════════════════════════
# Revisão independente de 21/10: corrida no sobrevivente, conferência em
# massa, encerramento das tasks da frente M.
# ══════════════════════════════════════════════════════════════════
X_LOJAS = "🔥 Cupom Relâmpago 20% OFF Mercado Livre para Lojas Oficiais\n\nResgate agora"


def _sql(q, args=()):
    with _db() as db:
        db.execute(q, args)


def _corrida_no_sobrevivente(mutar):
    """pa (Promotom), pb (Fada, 127 s depois) e px (Samuel, mesmo benefício,
    empurrado para FORA da rajada). O handler escolhe pb fora dos locks e
    espera o lock de pa (que o teste segura); `mutar(pa, pb, px)` roda
    nesse intervalo. Devolve o que o tratamento fez e a 1ª escolha."""
    import config
    from pipeline import exclusao
    rajada = config.CUPOM_RAJADA_S[ML]
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        _recuar(30)
        x = msg(SAMUEL, X_LOJAS, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(x)
        px = _post_de(x)
        _sql("UPDATE post_estado SET janela_fim = janela_fim + ? WHERE msg_id_dest=?", (rajada + 120, px))
        escolhas, orig = [], post_apagado.sobrevivente

        def espia(apagado, est, agora):
            res = orig(apagado, est, agora)
            escolhas.append(res)
            return res
        post_apagado.sobrevivente = espia
        try:
            lk = await exclusao.lock_post(pa)
            async with lk:
                t = asyncio.get_running_loop().create_task(post_apagado.apagados([pa], "TELEGRAM"))
                await asyncio.sleep(0.05)       # escolheu fora dos locks e espera o lock de pa
                out["primeira"] = escolhas[0] if escolhas else None
                mutar(pa, pb, px, rajada)
            out["feitos"] = await t
        finally:
            post_apagado.sobrevivente = orig
        out["ancoras_pa"] = bool(db_ofertas_de_post(pa))
        out["vivos"] = (_vivo(pb), _vivo(px))
        out["ids"] = (pa, pb, px)
    cenario(corpo)
    return out


def test_13_sobrevivente_revalidado_sob_os_locks(r):
    """_um escolhe o post que ficou ANTES dos locks; sob eles a prova
    inteira é refeita (plataforma/cupb, benefício, nome, outra fonte,
    rajada, unicidade). Se o candidato mudou e a prova não vale mais, NÃO
    funde: o apagado fica silenciado e o outro post, intocado."""
    def origem_de_pa(pa, pb, px, rajada):
        with _db() as db:
            chat = db.execute("SELECT chat FROM origem_post WHERE dest=?", (pa,)).fetchone()[0]
        _sql("INSERT INTO origem_post(chat, msg_id, dest, ts) VALUES (?, ?, ?, ?)",
             (chat, 999001, pb, time.time()))

    casos = {
        "controle_sem_mudanca": (lambda pa, pb, px, rj: None, "fundido"),
        "beneficio_mudou": (lambda pa, pb, px, rj: _sql(
            "UPDATE post_estado SET texto=? WHERE msg_id_dest=?", (F_30, pb)), "silenciado"),
        "mesma_fonte_agora": (origem_de_pa, "silenciado"),
        "fora_da_rajada_agora": (lambda pa, pb, px, rj: _sql(
            "UPDATE post_estado SET janela_fim = janela_fim + ? WHERE msg_id_dest=?", (rj + 60, pb)),
            "silenciado"),
        "deixou_de_ser_cupb": (lambda pa, pb, px, rj: _sql(
            "INSERT INTO post_exibida(msg_id_dest, identity, ts) VALUES (?, ?, ?)",
            (pb, "mercadolivre|MLB999001", time.time())), "silenciado"),
        "surgiu_outro_candidato": (lambda pa, pb, px, rj: _sql(
            "UPDATE post_estado SET janela_fim = janela_fim - ? WHERE msg_id_dest=?", (rj + 120, px)),
            "silenciado"),
        # pb deixou de valer e px passou a ser o único: recomeça com o lock
        # do px e funde nele (nunca no pb, cuja prova sumiu)
        "trocou_para_outro_post": (lambda pa, pb, px, rj: (
            _sql("UPDATE post_estado SET texto=? WHERE msg_id_dest=?", (F_30, pb)),
            _sql("UPDATE post_estado SET janela_fim = janela_fim - ? WHERE msg_id_dest=?", (rj + 120, px))),
            "fundido_px"),
    }
    for nome, (mutar, esperado) in casos.items():
        out = _corrida_no_sobrevivente(mutar)
        pa, pb, px = out["ids"]
        r.check(out["primeira"] is not None and out["primeira"][0] == pb,
                f"13.{nome}.escolheu_pb_fora_dos_locks", str(out["primeira"]))
        if esperado == "fundido":
            r.check(out["feitos"] == [(pa, "fundido", pb)], f"13.{nome}.funde", str(out["feitos"]))
        elif esperado == "fundido_px":
            r.check(out["feitos"] == [(pa, "fundido", px)], f"13.{nome}.funde_no_novo_unico",
                    str(out["feitos"]))
        else:
            r.check(out["feitos"] == [(pa, "silenciado", None)], f"13.{nome}.nao_funde_silencia",
                    str(out["feitos"]))
            r.check(out["ancoras_pa"] and out["vivos"] == (True, True), f"13.{nome}.outros_intocados",
                    f"ancoras_pa={out['ancoras_pa']} vivos={out['vivos']}")


def _massa(n_posts, falta_lote, falta_unit, ciclos, entre=None, resposta=None):
    """n_posts posts vivos (cupom com código, um por post). O lote do
    get_messages esconde `falta_lote(ids)`; a pergunta de UM id só esconde
    `falta_unit(ids)`. Roda `ciclos` conferências e devolve, por ciclo, o
    que mudou, a quarentena, as chamadas e os ❌ registrados."""
    out = {"ciclos": []}

    async def corpo(c):
        post_apagado._QUARENTENA.clear()
        posts = []
        for k in range(n_posts):
            cod = f"MASSA{k:02d}"
            n = msg(FADA if k % 2 else PROMOTOM, f"Cupom {cod} na Shopee", cupons=[cod], plat=SHP)
            await publicar(n)
            posts.append(_post_de(n))
        out["posts"] = posts
        chamadas, erros, ciclo = [], [], {"k": 0}

        async def get_messages(dest, ids=None):
            ids = list(ids)
            chamadas.append(ids)
            if resposta is not None:
                r = resposta(posts, ids, ciclo["k"])
                if r is not None:
                    return r
            falta = falta_unit(posts) if len(ids) == 1 else falta_lote(posts)
            return [None if i in falta else _M(i) for i in ids]
        c.get_messages = get_messages
        post_apagado._CONFIRMAR_S = 0.0
        orig_err = post_apagado.log_out.error

        def espia_err(m, *a, **k):
            erros.append(str(m))
            return orig_err(m, *a, **k)
        post_apagado.log_out.error = espia_err
        try:
            for k in range(ciclos):
                if entre and k:
                    await entre(posts, k)
                ciclo["k"] = k
                del chamadas[:]
                n_err = len(erros)
                feitos = await post_apagado.conferir()
                out["ciclos"].append({
                    "feitos": feitos, "quarentena": set(post_apagado._QUARENTENA),
                    "chamadas": [list(x) for x in chamadas], "erros": erros[n_err:]})
        finally:
            post_apagado.log_out.error = orig_err
        out["vivos"] = {p: _vivo(p) for p in posts}
    cenario(corpo)
    return out


def test_14_conferencia_em_massa_quarentena(r):
    """Lote que CONFIRMA mais de 5 sumidos não muda NADA (nem parcial):
    quarentena + ❌ [CONFERENCIA_EM_MASSA] com ids e via. Reavaliação: um
    id por vez (nunca o mesmo lote de novo), a partir do ciclo seguinte, só
    com controle positivo (o lote do ciclo achou post no ar), no máximo 5
    mudanças por ciclo. Suspeita unitária e aviso do Telegram não travam."""
    # (a) confirmação FALSA e persistente de 6 ids no lote; a pergunta
    #     individual acha os 6 no ar
    out = _massa(9, lambda ps: set(ps[:6]), lambda ps: set(), 3)
    seis = set(out["posts"][:6])
    c1, c2, c3 = out["ciclos"]
    r.check(c1["feitos"] == [] and c1["quarentena"] == seis,
            "14.falsa.c1_nada_muda_e_quarentena", f"feitos={c1['feitos']} q={sorted(c1['quarentena'])}")
    r.check(len(c1["erros"]) == 1 and "[CONFERENCIA_EM_MASSA]" in c1["erros"][0]
            and "via=CONFERENCIA" in c1["erros"][0] and all(str(i) in c1["erros"][0] for i in seis),
            "14.falsa.c1_erro_com_ids_e_via", str(c1["erros"]))
    lote_c2 = c2["chamadas"][0] if c2["chamadas"] else []
    unit_c2 = [x for x in c2["chamadas"][1:] if len(x) == 1]
    r.check(not (set(lote_c2) & seis) and sorted(x[0] for x in unit_c2) == sorted(seis),
            "14.falsa.c2_lote_sem_a_quarentena_e_um_id_por_vez", str(c2["chamadas"]))
    r.check(c2["feitos"] == [] and c2["quarentena"] == set(), "14.falsa.c2_liberados_sem_mudar",
            f"feitos={c2['feitos']} q={sorted(c2['quarentena'])}")
    r.check(c3["feitos"] == [] and all(out["vivos"].values()),
            "14.falsa.tres_ciclos_zero_mudanca", f"vivos={out['vivos']}")

    # (b) exclusão VERDADEIRA de 6 ids (lote e individual concordam)
    out = _massa(8, lambda ps: set(ps[:6]), lambda ps: set(ps[:6]), 3)
    seis = set(out["posts"][:6])
    c1, c2, c3 = out["ciclos"]
    r.check(c1["feitos"] == [] and c1["quarentena"] == seis, "14.verdadeira.c1_quarentena_sem_mudar",
            f"feitos={c1['feitos']} q={sorted(c1['quarentena'])}")
    r.check(len(c2["feitos"]) == 5 and all(s == "silenciado" for _p, s, _o in c2["feitos"])
            and len(c2["quarentena"]) == 1, "14.verdadeira.c2_no_maximo_5_por_ciclo",
            f"feitos={c2['feitos']} q={sorted(c2['quarentena'])}")
    r.check(len(c3["feitos"]) == 1 and c3["quarentena"] == set(), "14.verdadeira.c3_resto",
            f"feitos={c3['feitos']} q={sorted(c3['quarentena'])}")
    r.check({p for p, v in out["vivos"].items() if not v} == seis, "14.verdadeira.so_os_6_sairam",
            str(out["vivos"]))

    # (c) lote MISTO: 7 acusados no lote, só 3 sumidos de verdade
    out = _massa(10, lambda ps: set(ps[:7]), lambda ps: set(ps[:3]), 2)
    tres = set(out["posts"][:3])
    c1, c2 = out["ciclos"]
    r.check(c1["feitos"] == [] and len(c1["quarentena"]) == 7, "14.misto.c1_nada_parcial",
            f"feitos={c1['feitos']} q={sorted(c1['quarentena'])}")
    r.check({p for p, _s, _o in c2["feitos"]} == tres and c2["quarentena"] == set(),
            "14.misto.c2_so_os_verdadeiros", f"feitos={c2['feitos']} q={sorted(c2['quarentena'])}")
    r.check({p for p, v in out["vivos"].items() if not v} == tres, "14.misto.falsos_intocados",
            str(out["vivos"]))

    # (d) falha SISTÊMICA: nada volta, nem lote nem individual — sem
    #     controle positivo a quarentena espera; nada muda
    out = _massa(8, lambda ps: set(ps), lambda ps: set(ps), 3)
    r.check(all(c["feitos"] == [] for c in out["ciclos"]) and all(out["vivos"].values())
            and out["ciclos"][-1]["quarentena"] == set(out["posts"]),
            "14.sistemica.sem_controle_nada_muda",
            str([(c["feitos"], len(c["quarentena"])) for c in out["ciclos"]]))

    # (e) limite exato: 5 sumidos de verdade passam no mesmo ciclo
    out = _massa(7, lambda ps: set(ps[:5]), lambda ps: set(ps[:5]), 1)
    c1 = out["ciclos"][0]
    r.check(len(c1["feitos"]) == 5 and c1["quarentena"] == set() and c1["erros"] == [],
            "14.limite.cinco_passam", f"feitos={c1['feitos']} q={sorted(c1['quarentena'])}")

    # (g) LIMPEZA: 3 dos 6 em quarentena são tratados pelo aviso do
    #     Telegram entre os ciclos — a reavaliação não os pergunta de novo
    #     nem gasta com eles o teto de mudanças do ciclo
    async def telegram_trata_tres(posts, k):
        if k == 1:
            await post_apagado.apagados(posts[:3], "TELEGRAM")
    out = _massa(8, lambda ps: set(ps[:6]), lambda ps: set(ps[:6]), 2, entre=telegram_trata_tres)
    c2 = out["ciclos"][1]
    unit = sorted({x[0] for x in c2["chamadas"] if len(x) == 1})
    r.check(unit == sorted(out["posts"][3:6]) and len(c2["feitos"]) == 3 and c2["quarentena"] == set(),
            "14.limpeza.tratados_por_outra_via_saem_da_quarentena",
            f"unit={unit} feitos={c2['feitos']} q={sorted(c2['quarentena'])}")

    # (f) a trava é da CONFERÊNCIA: aviso do Telegram com 6 ids e a
    #     suspeita unitária seguem tratando
    out = {}

    async def corpo(c):
        post_apagado._QUARENTENA.clear()
        posts = []
        for k in range(6):
            n = msg(FADA, f"Cupom AVISO{k} na Shopee", cupons=[f"AVISO{k}"], plat=SHP)
            await publicar(n)
            posts.append(_post_de(n))
        out["telegram"] = await post_apagado.apagados(posts, "TELEGRAM")
    cenario(corpo)
    r.check(len(out["telegram"]) == 6, "14.telegram_nao_trava", str(out["telegram"]))


def test_15_encerramento_das_tasks_da_frente_m(r):
    """Shutdown com uma task do handler ESPERANDO o lock do post e outra
    (suspeita) EM CONFIRMAÇÃO no Telegram: post_apagado.encerrar() fecha
    a admissão, dá o prazo e cancela o resto aguardando — nada fica vivo,
    nenhuma exceção solta, nenhum uso do Telegram ou do banco depois, e o
    banco fica como estava. Uma task que termina dentro do prazo termina."""
    from pipeline import exclusao
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        a3 = msg(SAMUEL, "Cupom ENC1 na Shopee", cupons=["ENC1"], plat=SHP)
        await publicar(a3)
        p3 = _post_de(a3)
        a4 = msg(FADA, "Cupom ENC2 na Shopee", cupons=["ENC2"], plat=SHP)
        await publicar(a4)
        p4 = _post_de(a4)
        chamadas, liberar = [], asyncio.Event()

        async def get_messages(dest, ids=None):
            ids = list(ids)
            chamadas.append(ids)
            if ids == [p3]:
                await liberar.wait()          # confirmação presa no Telegram
            if ids == [p4]:
                await asyncio.sleep(0.1)      # em curso, termina dentro do prazo (0,3 s)
            return [None if i == p4 else _M(i) for i in ids]
        c.get_messages = get_messages
        post_apagado._CONFIRMAR_S = 0.0
        post_apagado._DRENO_S = 0.3
        loop = asyncio.get_running_loop()
        excecoes = []
        loop.set_exception_handler(lambda _l, ctx: excecoes.append(ctx.get("message")))
        lk = await exclusao.lock_post(pa)
        try:
            await lk.acquire()                         # o handler vai esperar este lock
            post_apagado.agendar([pa], "TELEGRAM")
            post_apagado.suspeito(p3, "EDICAO")        # presa na confirmação
            post_apagado.suspeito(p4, "EDICAO")        # termina dentro do prazo
            await asyncio.sleep(0.05)
            out["antes"] = len([t for t in post_apagado._TAREFAS if not t.done()])
            # Com prazo: o encerramento leva _DRENO_S (0,3 s) e cancela o
            # resto. Se não cancelar, ele espera para sempre — sem prazo,
            # o arquivo travava até o timeout de 600 s do CI (medição da
            # !28, regra 11); com prazo, é a falha 15.encerrar_termina_no_prazo.
            try:
                await asyncio.wait_for(post_apagado.encerrar(), 10.0)
                out["no_prazo"] = True
            except TimeoutError:
                out["no_prazo"] = False
            out["depois"] = (len(post_apagado._TAREFAS), sorted(post_apagado._EM_VOO))
            n = len(chamadas)
            post_apagado.agendar([pb], "TELEGRAM")     # admissão fechada
            post_apagado.suspeito(pb, "EDICAO")
            out["admissao"] = len(post_apagado._TAREFAS)
            lk.release()
            liberar.set()
            await asyncio.sleep(0.1)
            out["telegram_depois"] = chamadas[n:]
        finally:
            if lk.locked():
                lk.release()
            post_apagado._aberto = True
            loop.set_exception_handler(None)
        out["banco"] = (_vivo(pa), _vivo(pb), _vivo(p3), (db_get_post(p4) or {}).get("delete_status"))
        out["excecoes"] = excecoes
    cenario(corpo)
    r.check(out.get("no_prazo") is True, "15.encerrar_termina_no_prazo", str(out.get("no_prazo")))
    r.check(out["antes"] == 3, "15.tres_tasks_em_curso", str(out["antes"]))
    r.check(out["depois"] == (0, []), "15.nada_vivo_depois_do_encerramento", str(out["depois"]))
    r.check(out["admissao"] == 0, "15.admissao_fechada", str(out["admissao"]))
    r.check(out["telegram_depois"] == [], "15.nenhum_uso_do_telegram_depois", str(out["telegram_depois"]))
    r.check(out["banco"] == (True, True, True, "ok"), "15.banco_intacto_e_a_do_prazo_terminou",
            str(out["banco"]))
    r.check(out["excecoes"] == [], "15.nenhuma_excecao_solta", str(out["excecoes"]))


def test_16_handler_ponta_a_ponta_e_falha_isolada(r):
    """O handler que instalar() registra no Telethon só AGENDA (volta sem
    esperar lock nem banco) e o tratamento chega à fusão; exceção depois
    dos locks (a marca da remoção) num id não derruba os outros nem escapa
    da task."""
    from types import SimpleNamespace
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        regs = []
        cliente = SimpleNamespace(add_event_handler=lambda fn, ev: regs.append((fn, ev)))
        post_apagado.instalar(cliente, "destino")
        handler = regs[0][0]
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        await handler(SimpleNamespace(deleted_ids=[pa]))
        out["voltou_sem_esperar"] = (loop.time() - t0) < 0.05 and len(post_apagado._TAREFAS) == 1
        await _drenar()
        out["fundido"] = ((db_get_post(pa) or {}).get("fused_into"), pb)
        # exceção depois dos locks no 1º id: o 2º segue; nada escapa
        x = msg(SAMUEL, "Cupom FALHA1 na Shopee", cupons=["FALHA1"], plat=SHP)
        y = msg(FADA, "Cupom FALHA2 na Shopee", cupons=["FALHA2"], plat=SHP)
        await publicar(x)
        await publicar(y)
        px, py = _post_de(x), _post_de(y)
        orig = post_apagado.db_set_delete_status

        def marca(mid, status):
            if mid == px:
                raise RuntimeError("banco caiu")
            return orig(mid, status)
        post_apagado.db_set_delete_status = marca
        try:
            out["feitos"] = await post_apagado.apagados([px, py], "TELEGRAM")
        finally:
            post_apagado.db_set_delete_status = orig
        out["xy"] = (px, py, (db_get_post(py) or {}).get("delete_status"))
    cenario(corpo)
    r.check(out["voltou_sem_esperar"], "16.handler_so_agenda")
    r.check(out["fundido"][0] == out["fundido"][1],
            "16.handler_chega_a_fusao", str(out))
    px, py, st = out["xy"]
    r.check([p for p, _s, _o in out["feitos"]] == [py] and st == "ok",
            "16.falha_num_id_nao_derruba_o_outro", str(out["feitos"]))


# Caso real da 1ª noite ATIVA (21/10 UTC, prévia pública e logs da Railway):
# Promotom 111714 (01:55:02) → post 30466, único post do lançamento; o dono
# apagou o 30466 à mão; Samuel 122344 (02:17:46, Δ 22,7 min) → a regra (b)
# juntou no 30466 APAGADO (CUPOM_ENCONTRO mesmo_beneficio_na_faixa) → 6 ×
# "edit … message ID is invalid" (2 × UPGRADE_MIDIA_FALHOU, 3 tentativas cada).
P_111714 = ('Próximo Cupom 20% OFF Mercado Livre\n\n•Tutorial para resgate: \n1 Entre no APP do Meli aqui: '
            'https://meli.la/1M4yad2 \n2 Clique em "Início" no rodapé do APP \n3 Depois no carrossel no canto '
            'superior esquerdo clique em "OFERTAS IMPERDÍVEIS COM ATÉ R$ 800 OFF" com a foto da Anitta \n'
            '4 Resgate o cupom')
S_122344 = ('🔥 Próximo Cupom 20% OFF Mercado Livre em Lojas Oficiais \n\n⚠️ Resgate agora e use MEIA-NOITE\n\n'
            '⭐️ Tutorial para resgate:\n1. Entre no APP do Meli aqui: https://meli.la/2YF9dni\n2. Clique em '
            '"Início" no rodapé do APP \n3. Depois clique no Banner da Anitta\n4. Resgate o cupom\n\nanúncio')


def test_17_caso_real_30466_em_ativo(r):
    """Replay do 30466 com CUPOM_MODO ATIVO. (a) o aviso de exclusão chegou:
    o apagado é silenciado e a mensagem do Samuel nunca vai para ele —
    nenhuma edição no post apagado. (b) o aviso se perdeu: a regra junta no
    apagado (como em produção), mas a 1ª MessageIdInvalid é UMA chamada só
    (antes: 3 × 2) e a confirmação por id silencia o post; nenhum post novo
    é criado por substituição."""
    from telethon.errors import MessageIdInvalidError
    for aviso in ("chegou", "perdido"):
        out = {}

        async def corpo(c, aviso=aviso):
            a = msg(PROMOTOM, P_111714, urls_longas=TUTORIAL_P, plat=ML)
            await publicar(a)
            pa = _post_de(a)
            apagados_tg = {pa}                         # o dono apagou no Telegram
            edits_pa = []
            orig_edit = c.edit_message

            async def edit_message(dest, msg_id, texto, parse_mode=None, file=None, **k):
                if msg_id in apagados_tg:
                    edits_pa.append(msg_id)
                    raise MessageIdInvalidError(request=None)
                return await orig_edit(dest, msg_id, texto, parse_mode=parse_mode, file=file)

            async def get_messages(dest, ids=None):
                return [_M(i) for i in ids if i not in apagados_tg]
            c.edit_message, c.get_messages = edit_message, get_messages
            post_apagado._CONFIRMAR_S = 0.0
            post_apagado.registrar_suspeita()
            if aviso == "chegou":
                out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
            _recuar(1362)                          # Δ 22,7 min
            s = msg(SAMUEL, S_122344, urls_longas=TUTORIAL_F, plat=ML)
            n0 = c.novos
            # Em produção a edição foi de mídia (UPGRADE_MIDIA); na bancada
            # a mensagem não traz mídia, então o score maior leva à EVOLUI
            # — o mesmo saida._editar_inner_no_sem (o 10 cobre a mídia).
            await publicar(s, score=12)
            await _drenar()
            out.update(pa=pa, edits_pa=len(edits_pa), samuel=_post_de(s), novos=c.novos - n0,
                       status=(db_get_post(pa) or {}).get("delete_status"))
        cenario(corpo, modo="ATIVO")
        pa = out["pa"]
        if aviso == "chegou":
            r.check(out["feitos"] == [(pa, "silenciado", None)], "17.chegou.silenciado", str(out["feitos"]))
            r.check(out["edits_pa"] == 0 and out["samuel"] != pa,
                    "17.chegou.samuel_nunca_vai_para_o_apagado",
                    f"edits_pa={out['edits_pa']} samuel={out['samuel']} pa={pa}")
        else:
            r.check(out["edits_pa"] <= 1, "17.perdido.uma_chamada_no_maximo_antes_6",
                    f"edits_pa={out['edits_pa']}")
            r.check(out["status"] == "ok",
                    "17.perdido.confirmado_e_silenciado", f"status={out['status']}")
            r.check(out["novos"] == 0, "17.perdido.nenhum_post_por_substituicao", f"novos={out['novos']}")


ESTRANHO = 987654321          # id inteiro que ninguém pediu


def test_18_resposta_com_id_nao_pedido_e_malformada(r):
    """A resposta do get_messages é validada contra os ids PEDIDOS, nos dois
    estágios de _perguntar (lote e confirmação) e no caminho unitário (um
    id: suspeita e quarentena). Item com id inteiro que não foi pedido →
    resposta malformada: não prova ausência nem serve de controle positivo
    — nada funde, nada silencia, a quarentena não é reavaliada."""
    def _conferir_par(resp):
        out = {}

        async def corpo(c):
            pa, pb = await _dois_posts(out)()
            chamadas = []

            async def get_messages(dest, ids=None):
                ids = list(ids)
                chamadas.append(ids)
                return resp(pa, pb, ids, len(chamadas))
            c.get_messages = get_messages
            post_apagado._CONFIRMAR_S = 0.0
            out["feitos"] = await post_apagado.conferir()
            out["vivos"] = (_vivo(pa), _vivo(pb))
            out["chamadas"] = chamadas
            out["ids"] = (pa, pb)
        cenario(corpo)
        return out

    # (a) id estranho na consulta INICIAL (lote): pa "falta" e vem um id não pedido
    out = _conferir_par(lambda pa, pb, ids, n: ([_M(i) for i in ids if i != pa] + [_M(ESTRANHO)]
                                                if n == 1 else []))
    r.check(out["feitos"] == [] and out["vivos"] == (True, True)
            and len(out["chamadas"]) == 1, "18.estranho_no_lote.nada_muda",
            f"feitos={out['feitos']} vivos={out['vivos']} chamadas={out['chamadas']}")
    # (b) id estranho na CONFIRMAÇÃO: o lote é válido (pa falta), a 2ª pergunta traz um id não pedido
    out = _conferir_par(lambda pa, pb, ids, n: ([_M(i) for i in ids if i != pa] if n == 1
                                                else [_M(ESTRANHO)]))
    pa, pb = out["ids"]
    r.check(out["feitos"] == [] and out["vivos"] == (True, True)
            and out["chamadas"][1:] == [[pa]], "18.estranho_na_confirmacao.nada_muda",
            f"feitos={out['feitos']} vivos={out['vivos']} chamadas={out['chamadas']}")
    # (b2) na confirmação o PEDIDO é só [pa]: devolver pb (que era do lote,
    #      mas não foi perguntado de novo) também é resposta malformada
    out = _conferir_par(lambda pa, pb, ids, n: ([_M(i) for i in ids if i != pa] if n == 1
                                                else [_M(pb)]))
    r.check(out["feitos"] == [] and out["vivos"] == (True, True),
            "18.id_do_lote_nao_pedido_na_confirmacao.nada_muda",
            f"feitos={out['feitos']} vivos={out['vivos']} chamadas={out['chamadas']}")
    # (c) controle: resposta VÁLIDA com os ids esperados (pa falta nas duas) → funde
    out = _conferir_par(lambda pa, pb, ids, n: [_M(i) for i in ids if i != pa])
    pa, pb = out["ids"]
    r.check(out["feitos"] == [(pa, "fundido", pb)], "18.valida.funde", str(out["feitos"]))

    # (d) id estranho no lote NÃO é controle positivo: 6 em quarentena (exclusão
    #     real); no ciclo 2 o canal some, mas o Telegram devolve um id não
    #     pedido — antes ele contava como "achou post no ar"
    def sem_canal_com_estranho(posts, ids, k):
        if k >= 1 and len(ids) > 1:
            return [_M(ESTRANHO)]            # ciclo 2: lote volta só com um id não pedido
        if k >= 1:
            return []                        # ciclo 2: a pergunta individual diz "falta"
        return None                          # ciclo 1: as faltas de sempre (6 reais)
    out = _massa(8, lambda ps: set(ps[:6]), lambda ps: set(ps[:6]), 2, resposta=sem_canal_com_estranho)
    seis = set(out["posts"][:6])
    c1, c2 = out["ciclos"]
    r.check(c1["quarentena"] == seis and c1["feitos"] == [], "18.quarentena.c1_quarentena",
            f"q={sorted(c1['quarentena'])}")
    r.check(c2["feitos"] == [] and c2["quarentena"] == seis and len(c2["chamadas"]) == 1,
            "18.quarentena.estranho_nao_e_controle_positivo",
            f"feitos={c2['feitos']} q={sorted(c2['quarentena'])} chamadas={c2['chamadas']}")
    r.check(all(out["vivos"][p] for p in out["posts"][6:]), "18.quarentena.controles_intocados",
            str(out["vivos"]))

    # (e) caminho UNITÁRIO da quarentena: controle válido no ciclo 2, mas a
    #     pergunta de UM id traz um id não pedido → fica na quarentena, nada muda
    def unitario_estranho(posts, ids, k):
        if k >= 1 and len(ids) == 1:
            return [_M(ESTRANHO)]            # ciclo 2: a pergunta de UM id traz um id não pedido
        return None
    out = _massa(8, lambda ps: set(ps[:6]), lambda ps: set(ps[:6]), 2, resposta=unitario_estranho)
    seis = set(out["posts"][:6])
    c2 = out["ciclos"][1]
    unit = [x for x in c2["chamadas"] if len(x) == 1]
    r.check(c2["feitos"] == [] and c2["quarentena"] == seis and len(unit) == 6,
            "18.quarentena_unitaria.estranho_fica_na_quarentena",
            f"feitos={c2['feitos']} q={sorted(c2['quarentena'])} unit={unit}")

    # (f) suspeita unitária (EDICAO) com id não pedido → nada muda
    out = {}

    async def corpo_susp(c):
        pa, pb = await _dois_posts(out)()

        async def get_messages(dest, ids=None):
            return [_M(ESTRANHO)]
        c.get_messages = get_messages
        post_apagado._CONFIRMAR_S = 0.0
        out["feitos"] = await post_apagado.confirmar([pa], "EDICAO")
        out["vivo"] = _vivo(pa)
    cenario(corpo_susp)
    r.check(out["feitos"] == [] and out["vivo"], "18.suspeita_unitaria.nada_muda",
            f"feitos={out['feitos']} vivo={out['vivo']}")


# ══════════════════════════════════════════════════════════════════
# O CANAL DE CUPONS (decisão do dono, 14/12/2026; [Canais], 15/12/2026): o
# aviso de exclusão de lá é a exclusão do post que VIVE lá. [Limpeza,
# 16/12/2026] O espelho das cópias antigas saiu com a decisão do dono:
# saíram 19–23, 25, 26 e 28–44 (cópia apagada → post do principal,
# intenção de exclusão do worker e a conferência delas).
# ══════════════════════════════════════════════════════════════════
def test_24_handler_do_canal_de_cupons(r):
    """instalar_cupons registra UM handler de exclusão, só sobre o canal de
    cupons; ele só AGENDA, e o aviso chega à decisão de sempre para o post
    que vive lá (chave negativa): remoção marcada 'ok', nenhuma chamada de
    exclusão ao Telegram (a mensagem já saiu)."""
    from types import SimpleNamespace
    out = {}

    async def corpo(c):
        k = 9101                                        # a mensagem no canal de cupons
        chave = -k
        db_registrar_post(chave, ["shopee|cupb|geral"], 4, "cupom", SHP, str(PROMOTOM),
                          time.time() - 1, 0, exibidas=["shopee|cupb|geral"])
        regs = []
        cliente = SimpleNamespace(add_event_handler=lambda fn, ev: regs.append((fn, ev)))
        post_apagado.instalar_cupons(cliente, "canal_cupons")
        out["filtro"] = [type(ev).__name__ for _fn, ev in regs]
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        await regs[0][0](SimpleNamespace(deleted_ids=[k]))
        out["so_agenda"] = (loop.time() - t0) < 0.05 and len(post_apagado._TAREFAS) == 1
        await _drenar()
        out["fim"] = ((db_get_post(chave) or {}).get("delete_status"), list(c.deletes))
    cenario(corpo)
    r.check(out["filtro"] == ["MessageDeleted"], "24.um_handler_de_exclusao", str(out["filtro"]))
    r.check(out["so_agenda"], "24.handler_so_agenda")
    r.check(out["fim"] == ("ok", []), "24.chega_a_decisao_do_post_de_la", str(out["fim"]))


def test_27_boot_liga_o_handler_do_canal_de_cupons(r):
    import ast
    from _harness_e5 import ler_fonte
    arv = ast.parse(ler_fonte("main.py"))
    prep = next(n for n in ast.walk(arv)
                if isinstance(n, ast.AsyncFunctionDef) and n.name == "_preparar_processo")
    corpo = [ast.unparse(s) for s in prep.body]
    i_dest = next(i for i, x in enumerate(corpo) if "post_apagado.instalar(client" in x)
    i_cup = next((i for i, x in enumerate(corpo) if "post_apagado.instalar_cupons" in x), -1)
    i_esp = corpo.index("espelho_cupons.iniciar()")
    r.check(i_esp < i_dest < i_cup, "27.depois_do_destino_e_do_canal_ligado",
            str((i_esp, i_dest, i_cup)))
    r.check(i_cup >= 0 and corpo[i_cup].startswith("if espelho_cupons.canal() is not None:")
            and "await client.get_entity(espelho_cupons.canal())" in corpo[i_cup]
            and sum("instalar_cupons" in x for x in corpo) == 1,
            "27.so_com_o_canal_ligado_uma_vez", corpo[i_cup] if i_cup >= 0 else "ausente")
    # [Limpeza, 16/12/2026] sem o espelho não há intenção de exclusão de
    # cópia a conferir: nem o boot nem a conferência periódica falam dela
    conferir = next(n for n in ast.walk(ast.parse(ler_fonte("pipeline/post_apagado.py")))
                    if isinstance(n, ast.AsyncFunctionDef) and n.name == "conferir")
    r.check(not any("reconciliar_intencoes" in x for x in corpo)
            and "reconciliar_intencoes" not in ast.unparse(conferir),
            "27.sem_intencoes_de_copia", str([x[:80] for x in corpo if "reconciliar" in x]))


# ══════════════════════════════════════════════════════════════════
# [Canais, 16/12] O post que FICARIA tem mudança de canal em aberto: nada
# muda (nem fusão, nem silêncio) — a conferência pergunta de novo; fechada
# a mudança, a decisão de sempre (a fusão do 18/10).
# ══════════════════════════════════════════════════════════════════
def test_45_sobrevivente_em_mudanca_de_canal_nao_absorve(r):
    from database import db_transferencia_abrir, db_transferencia_fechar
    from pipeline import transferencia
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        db_transferencia_abrir(pb, "cupons", "x", time.time(), 0)   # pb muda de canal
        transferencia._EM_CURSO[pb] = {"antiga": pb, "fase": "pedida", "nova": None}
        try:
            antes = (db_get_post(pa), db_get_post(pb), db_ofertas_de_post(pa),
                     db_ofertas_de_post(pb))
            out["em_mudanca"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["igual"] = antes == (db_get_post(pa), db_get_post(pb), db_ofertas_de_post(pa),
                                     db_ofertas_de_post(pb))
            out["pa"] = (db_get_post(pa) or {}).get("fused_into"), (db_get_post(pa) or {}).get(
                "delete_status")
        finally:
            db_transferencia_fechar(pb)
            transferencia._fechado(pb)
        out["fechada"] = await post_apagado.apagados([pa], "CONFERENCIA")
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["em_mudanca"] == [] and out["igual"] and out["pa"] == (None, None),
            "45.em_mudanca_nada_muda_no_banco", f"{out['em_mudanca']} {out['pa']}")
    r.check(out["fechada"] == [(pa, "fundido", pb)], "45.fechada_funde_como_sempre",
            str(out["fechada"]))


if __name__ == "__main__":
    # [Fontes] Casos reais de antes da regra de 12/12/2026 (ver o helper).
    from _harness_e5 import regra_fontes_anterior   # noqa: E402
    regra_fontes_anterior(cupom_sem_codigo=('promotom', 'SamuelF3lipePromo',), texto=('SamuelF3lipePromo',))
    sys.exit(rodar(globals(), "FRENTE M · post apagado à mão pelo dono"))
