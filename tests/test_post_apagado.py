"""
FRENTE M — o DONO apagou um post do canal de destino (decisão de 16/10):
a mensagem seguinte da mesma campanha vai para o POST QUE FICOU (não abre
post novo) e o espelho do post apagado no canal de cupons sai junto.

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
      apagado); espelho sai; status ok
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
  07  post fora da vida: só o espelho sai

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
      não chegou): nenhum post novo; confirmado → silenciado, espelho sai
  12  falha no espelho (editar ou apagar no canal de cupons) nunca dispara a
      verificação nem apagados() do principal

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
      exceção depois dos locks (espelho) num id não derruba os outros
  17  caso real 30466 (21/10, ATIVO): aviso chegou → silenciado e o Samuel
      nunca vai para o apagado; aviso perdido → 1 chamada (antes 6) e a
      confirmação silencia, sem post novo
  18  resposta com id NÃO PEDIDO é malformada — no lote, na confirmação, no
      caminho unitário (quarentena e suspeita): nada funde, nada silencia,
      não é controle positivo; resposta válida segue fundindo

  Apagar no canal de CUPONS apaga no principal (decisão do dono, 14/12/2026;
  antes só o principal → cupons funcionava — 12/12: o dono apagou as cópias
  cupons/1972, 2007, 2028, 2053 e os posts 46713, 46902, 47034, 47128
  ficaram no principal):
  19  a cópia do post da Promotom (par de 18/10) apagada no canal de cupons
      → a mesma decisão (fundido no da Fada) e o principal sai pela remoção
      de sempre (anotada como do worker: o aviso do principal é ignorado);
      a mensagem seguinte vai para o que ficou
  20  sem par → silenciado e sai do principal; a edição da fonte é absorvida
  21  o que o PRÓPRIO worker apaga no canal de cupons não conta; a cópia que
      provadamente segue lá (CopiaNoAr) tira a anotação
  22  aviso de mensagem que não é cópia, de vínculo AUSENTE, id inválido ou
      repetido → nada
  23  sem limite (decisão do dono): 21 cópias apagadas de uma vez → os 21
      posts saem do principal, cada um uma vez
  24  handler: instalar_cupons registra só sobre o canal de cupons, só
      agenda e chega à remoção
  25  dono apaga nos dois canais, em qualquer ordem → um tratamento, uma
      remoção
  26  queda antes da remoção: 'pendente' → retomada no boot
  27  boot: o handler do canal de cupons só com o canal ligado, depois do
      do destino; o boot NÃO espera o Telegram pelas intenções pendentes
      (FloodWait seguraria o resto do boot): a conferência periódica as
      confere no 1º ciclo
  28  queda entre o delete da cópia e o banco (revisão independente): o
      worker grava a intenção, o Telegram confirma, o processo cai antes de
      tirar o vínculo, o bot reinicia (banco fechado e reaberto), o aviso
      atrasado chega → o principal NÃO é apagado
  29  a intenção fica gravada 30 dias e é esquecida depois (sem crescer);
      o estado anterior volta (nova/pendente/feita) e FEITA nunca rebaixa
  30  sem a intenção gravada, o worker não apaga a cópia
  31  queda ANTES do delete (revisão independente, 2ª): a intenção fica
      PENDENTE, o bot reinicia, a conferência (1º ciclo) acha a cópia no ar
      e tira a intenção → o dono apaga a cópia → o post sai do principal
  32  pendente e a cópia sumiu (não dá para saber quem): FEITA → nada sai do
      principal (o lado seguro)
  33  delete sem resposta: a leitura decide na hora (no ar → a exclusão do
      dono depois conta; sumiu → FEITA); resposta malformada → nada muda
  34  3ª revisão: a conferência FALHA → nada cai, a pendente fica → o ciclo
      seguinte da conferência periódica resolve → a exclusão do dono conta
  35  resposta truncada não prova ausência: a cópia omitida na 1ª pergunta
      e presente na 2ª → no ar; omitida nas duas → sumida
  36  sem teto de 100: 250 pendentes, todas conferidas numa chamada (lotes)
  37  a cópia some NO MEIO do delete do worker e ele responde pts 0: o dono
      OU o reenvio do próprio delete pelo Telethon depois de uma reconexão —
      as mesmas entradas, sem prova de autoria → os avisos não contam, FEITA,
      o principal FICA e o log diz qual cópia (5ª revisão: a versão anterior
      tirava o post do principal e podia apagar um post que o dono não
      apagou); tentativa anterior sem resposta → idem
  38  4ª revisão: SEM TETO e sem inanição — 1.200 pendentes; as 1.000
      primeiras com resposta malformada; as 200 seguintes são conferidas na
      MESMA chamada; no ciclo seguinte, com resposta boa, as 1.000 também
  39  falha de leitura num lote não para os seguintes; FloodWait para a
      chamada e a próxima começa DEPOIS do último lote tentado (dá a volta)
  40  5ª revisão: a conferência começa NO MEIO do delete do worker (esperando
      o Telegram), lê a cópia no ar e NÃO tira a intenção; o worker apaga,
      o aviso chega (antes e depois da resposta) → é do worker, o principal
      fica; na mesma janela o dono apaga OUTRA cópia → essa conta
  41  resultado obsoleto: a conferência observa "no ar", o worker tenta de
      novo antes de ela gravar → (a) a prova dele vence, FEITA fica; (b) sem
      resposta e sem leitura, a PENDENTE dele fica → o aviso não conta
  42  o delete do worker já em curso quando a conferência lê as pendentes:
      a intenção nem é perguntada (a observação "no ar" de antes do delete
      tiraria a PENDENTE de mesma geração que o worker deixa ao falhar)
  43  intenção vencida (> 30 dias, PENDENTE ou FEITA) não bloqueia o dono nem
      entra na conferência; com 29 dias ainda vale
  44  defesa em profundidade: a linha da intenção se perde no meio do delete
      → o aviso de cópia EM CURSO não conta; a prova grava FEITA mesmo assim
  45  [Canais] o post que FICARIA tem mudança de canal em aberto: nada muda
      no banco (nem fusão, nem silêncio); fechada a mudança, funde

    python tests/test_post_apagado.py
"""
import asyncio
import contextlib
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_cupom_sem_codigo import (                             # noqa: E402
    FADA, PROMOTOM, SAMUEL, _db, msg, publicar)
from test_cupom_sem_codigo import cenario as _cenario_base       # noqa: E402
from _harness_e5 import rodar                                   # noqa: E402
from database import db_exibida, db_get_post, db_ofertas_de_post  # noqa: E402
from pipeline import (apagados_pelo_worker, espelho_cupons,      # noqa: E402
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


class _Espelho:
    """Espia espelho_cupons.removido (o caminho de sempre do espelho)."""
    def __init__(self):
        self.removidos, self._orig = [], espelho_cupons.removido

    def __enter__(self):
        espelho_cupons.removido = lambda mid: self.removidos.append(mid)
        return self

    def __exit__(self, *_):
        espelho_cupons.removido = self._orig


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
        with _Espelho() as esp:
            out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["espelho"] = list(esp.removidos)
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
    r.check(out["espelho"] == [pa], "01.espelho_sai_junto", str(out["espelho"]))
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
        with _Espelho():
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
        with _Espelho() as esp:
            out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["espelho"] = list(esp.removidos)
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
    r.check(out["espelho"] == [pa], "03.espelho_sai", str(out["espelho"]))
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
            with _Espelho():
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
            with _Espelho():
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
        with _Espelho():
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
        with _Espelho() as esp:
            out["do_worker"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["vivo_ainda"] = _vivo(pa)
            # aviso repetido do dono sobre o b: o 1º funde/encerra, o 2º não muda nada
            out["b1"] = await post_apagado.apagados([pb], "TELEGRAM")
            out["b2"] = await post_apagado.apagados([pb], "TELEGRAM")
            out["espelho"] = list(esp.removidos)
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["anotado"], "05.apagar_post_anota")
    r.check(out["do_worker"] == [] and out["vivo_ainda"], "05.exclusao_do_worker_ignorada",
            f"{out['do_worker']} vivo={out['vivo_ainda']}")
    r.check(len(out["b1"]) == 1 and out["b2"] == [], "05.idempotente", f"{out['b1']} {out['b2']}")
    r.check(out["espelho"] == [pb], "05.espelho_uma_vez", str(out["espelho"]))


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
        with _Espelho():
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
        with _Espelho():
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


def test_07_fora_da_vida_so_o_espelho(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        _recuar(3601)
        with _Espelho() as esp:
            out["feitos"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["espelho"] = list(esp.removidos)
        out["status"] = (db_get_post(pa) or {}).get("delete_status")
        out["pa"] = pa
    cenario(corpo)
    r.check(out["feitos"] == [(out["pa"], "fora_da_vida", None)], "07.fora_da_vida", str(out["feitos"]))
    r.check(out["espelho"] == [out["pa"]] and out["status"] == "ok", "07.espelho_sai",
            f"{out['espelho']} {out['status']}")


# ══════════════════════════════════════════════════════════════════
# Endurecimento (revisão de 20/10): G1 conferência por id; G2 reenvio só
# com exclusão provada; G3 MessageIdInvalid não prova exclusão; espelho.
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
            with _Espelho():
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
        with _Espelho() as esp:
            out["sent"] = await saida._substituir_post_com_midia(pa, montada)
            out["anotado"] = apagados_pelo_worker.foi_o_worker(pa)
            await _drenar()
            out["espelho"] = list(esp.removidos)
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
            r.check(out["status"] is None and out["espelho"] == [], f"09.{nome}.no_ar_nada_muda",
                    f"status={out['status']} espelho={out['espelho']}")
        else:
            r.check(out["status"] == "ok" and out["espelho"] == [pa], f"09.{nome}.sumiu_silenciado",
                    f"status={out['status']} espelho={out['espelho']}")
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
                with _Espelho():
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
            with _Espelho() as esp:
                await ap._aplicar_evolucao(montada, s, d, estado, pa, 0,
                                           list(db_ofertas_de_post(pa)), "teste", exibidas=None)
                await _drenar()
                out["espelho"] = list(esp.removidos)
            out["novos"] = c.novos - n0
            out["status"] = (db_get_post(pa) or {}).get("delete_status")
            out["pa"] = pa
        cenario(corpo)
        tag = f"11.exigir_{exigir}"
        r.check(out["novos"] == 0, f"{tag}.nenhum_post_novo", f"novos={out['novos']}")
        r.check(out["status"] == "ok" and out["espelho"] == [out["pa"]], f"{tag}.confirmado_e_silenciado",
                f"status={out['status']} espelho={out['espelho']}")


def test_12_espelho_nunca_dispara_o_principal(r):
    from telethon.errors import MessageIdInvalidError
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        perguntas, edits = [], {"n": 0}

        async def edit_message(dest, msg_id, texto, parse_mode=None, file=None, **_k):
            edits["n"] += 1
            raise MessageIdInvalidError(request=None)

        async def delete_messages(dest, ids):
            raise MessageIdInvalidError(request=None)

        async def get_messages(dest, ids=None):
            perguntas.append(ids)
            return []
        c.edit_message, c.delete_messages, c.get_messages = edit_message, delete_messages, get_messages
        post_apagado.registrar_suspeita()
        # edição no canal de cupons (o espelho do pa) com o mesmo id do principal
        res = await saida._editar_inner_no_sem(pa, "t", None, destino="canal_cupons_teste")
        # apagar o espelho falha: engolido pelo próprio espelho
        await espelho_cupons._apagar_mensagem(pa)
        await _drenar()
        out.update(res=(res.ok, res.midia_aplicada), edits=edits["n"], perguntas=perguntas,
                   vivo=_vivo(pa), em_voo=len(post_apagado._TAREFAS))
    cenario(corpo)
    r.check(out["res"] == (False, False), "12.edicao_do_espelho_falha", str(out["res"]))
    r.check(out["perguntas"] == [] and out["vivo"], "12.principal_intocado",
            f"perguntas={out['perguntas']} vivo={out['vivo']}")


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
            with _Espelho():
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
            with _Espelho() as esp:
                for k in range(ciclos):
                    if entre and k:
                        await entre(posts, k)
                    ciclo["k"] = k
                    del chamadas[:]
                    n_err = len(erros)
                    feitos = await post_apagado.conferir()
                    out["ciclos"].append({
                        "feitos": feitos, "quarentena": set(post_apagado._QUARENTENA),
                        "chamadas": [list(x) for x in chamadas], "erros": erros[n_err:],
                        "espelho": list(esp.removidos)})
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
    r.check(c1["feitos"] == [] and c1["espelho"] == [] and c1["quarentena"] == seis,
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
    r.check(c3["feitos"] == [] and all(out["vivos"].values()) and c3["espelho"] == [],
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
        with _Espelho():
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
            with _Espelho():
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
    dos locks (espelho) num id não derruba os outros nem escapa da task."""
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
        with _Espelho() as esp:
            await handler(SimpleNamespace(deleted_ids=[pa]))
            out["voltou_sem_esperar"] = (loop.time() - t0) < 0.05 and len(post_apagado._TAREFAS) == 1
            await _drenar()
            out["espelho"] = list(esp.removidos)
        out["fundido"] = ((db_get_post(pa) or {}).get("fused_into"), pb)
        # exceção no espelho do 1º id: o 2º segue; nada escapa
        x = msg(SAMUEL, "Cupom FALHA1 na Shopee", cupons=["FALHA1"], plat=SHP)
        y = msg(FADA, "Cupom FALHA2 na Shopee", cupons=["FALHA2"], plat=SHP)
        await publicar(x)
        await publicar(y)
        px, py = _post_de(x), _post_de(y)
        orig = espelho_cupons.removido

        def removido(mid):
            if mid == px:
                raise RuntimeError("espelho caiu")
        espelho_cupons.removido = removido
        try:
            out["feitos"] = await post_apagado.apagados([px, py], "TELEGRAM")
        finally:
            espelho_cupons.removido = orig
        out["xy"] = (px, py, (db_get_post(py) or {}).get("delete_status"))
    cenario(corpo)
    r.check(out["voltou_sem_esperar"], "16.handler_so_agenda")
    r.check(out["fundido"][0] == out["fundido"][1] and len(out["espelho"]) == 1,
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
            with _Espelho() as esp:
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
                out["espelho"] = list(esp.removidos)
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
            r.check(out["status"] == "ok" and out["espelho"] == [pa],
                    "17.perdido.confirmado_e_silenciado", f"status={out['status']} espelho={out['espelho']}")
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
            with _Espelho() as esp:
                out["feitos"] = await post_apagado.conferir()
                out["espelho"] = list(esp.removidos)
            out["vivos"] = (_vivo(pa), _vivo(pb))
            out["chamadas"] = chamadas
            out["ids"] = (pa, pb)
        cenario(corpo)
        return out

    # (a) id estranho na consulta INICIAL (lote): pa "falta" e vem um id não pedido
    out = _conferir_par(lambda pa, pb, ids, n: ([_M(i) for i in ids if i != pa] + [_M(ESTRANHO)]
                                                if n == 1 else []))
    r.check(out["feitos"] == [] and out["vivos"] == (True, True) and out["espelho"] == []
            and len(out["chamadas"]) == 1, "18.estranho_no_lote.nada_muda",
            f"feitos={out['feitos']} vivos={out['vivos']} chamadas={out['chamadas']}")
    # (b) id estranho na CONFIRMAÇÃO: o lote é válido (pa falta), a 2ª pergunta traz um id não pedido
    out = _conferir_par(lambda pa, pb, ids, n: ([_M(i) for i in ids if i != pa] if n == 1
                                                else [_M(ESTRANHO)]))
    pa, pb = out["ids"]
    r.check(out["feitos"] == [] and out["vivos"] == (True, True) and out["espelho"] == []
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
        with _Espelho():
            out["feitos"] = await post_apagado.confirmar([pa], "EDICAO")
        out["vivo"] = _vivo(pa)
    cenario(corpo_susp)
    r.check(out["feitos"] == [] and out["vivo"], "18.suspeita_unitaria.nada_muda",
            f"feitos={out['feitos']} vivo={out['vivo']}")


# ══════════════════════════════════════════════════════════════════
# APAGAR NO CANAL DE CUPONS APAGA NO PRINCIPAL (decisão do dono, 14/12/2026)
# ══════════════════════════════════════════════════════════════════
from database import db_espelho_get, db_espelho_set, db_remocoes_pendentes  # noqa: E402
from pipeline import convergencia                                          # noqa: E402

_COPIA = {"n": 9000}


def _copia(mid):
    """O vínculo da cópia do post `mid` no canal de cupons (a projeção que
    espelho_cupons grava quando a cópia sai)."""
    _COPIA["n"] += 1
    db_espelho_set(mid, _COPIA["n"])
    return _COPIA["n"]


async def _remocoes():
    """Espera as remoções físicas agendadas (convergencia.agendar_remocao)."""
    for _ in range(50):
        tarefas = [t for t in list(convergencia._EM_CURSO.values()) if not t.done()]
        if not tarefas:
            return
        await asyncio.gather(*tarefas, return_exceptions=True)


class _Log:
    def __init__(self, nome="ENVIO"):
        import logging
        self.lg, self.linhas = logging.getLogger(nome), []
        self.h = logging.Handler()
        self.h.emit = lambda rec: self.linhas.append(rec.getMessage())

    def __enter__(self):
        self.lg.addHandler(self.h)
        return self

    def __exit__(self, *_):
        self.lg.removeHandler(self.h)

    def com(self, trecho):
        return [x for x in self.linhas if trecho in x]


def test_19_copia_apagada_no_cupons_tira_o_post_do_principal(r):
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        edits_antes = len(c.edits)
        with _Espelho() as esp, _Log() as log:
            out["feitos"] = await post_apagado.copias_apagadas([ca])
            await _remocoes()
            out["espelho"] = list(esp.removidos)
            out["deletes"] = list(c.deletes)
            out["anotado"] = apagados_pelo_worker.foi_o_worker(pa)
            # o aviso do principal (a remoção do worker) chega depois: nada muda
            out["aviso_principal"] = await post_apagado.apagados([pa], "TELEGRAM")
            out["logs"] = (log.com("via=CUPONS"), log.com("[APAGADO_CUPONS_REMOVIDO]"))
        ea = db_get_post(pa)
        out["banco"] = (ea.get("fused_into"), ea.get("delete_status"))
        out["vinculos"] = (db_espelho_get(pa), db_espelho_get(pb), cb)
        out["b_intocado"] = (_vivo(pb), all(m != pb for m, _t in c.edits[edits_antes:]))
        # a mensagem seguinte da campanha vai para o que ficou, sem post novo
        n = c.novos
        _recuar(34 * 60 + 31)
        s = msg(SAMUEL, S_121892, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(s)
        out["samuel"] = (_post_de(s), c.novos == n)
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["feitos"] == [(pa, "fundido", pb)], "19.mesma_decisao_fundido", str(out["feitos"]))
    r.check(out["deletes"] == [pa], "19.sai_do_principal", str(out["deletes"]))
    r.check(out["banco"] == (pb, "ok"), "19.banco_fundido_e_ok", str(out["banco"]))
    r.check(out["espelho"] == [pa], "19.vinculo_sai_pelo_caminho_de_sempre", str(out["espelho"]))
    r.check(out["vinculos"][0] == 0 and out["vinculos"][1] == out["vinculos"][2],
            "19.copia_ausente_e_a_do_que_ficou_intacta", str(out["vinculos"]))
    r.check(out["anotado"] and out["aviso_principal"] == [], "19.aviso_do_principal_ignorado",
            str(out["aviso_principal"]))
    r.check(out["b_intocado"] == (True, True), "19.o_que_ficou_intocado", str(out["b_intocado"]))
    r.check(out["samuel"] == (pb, True), "19.mensagem_seguinte_vai_para_o_que_ficou",
            str(out["samuel"]))
    via, rem = out["logs"]
    r.check(len(via) == 1 and "sai do principal" in via[0] and len(rem) == 1,
            "19.logs", str(out["logs"]))


def test_20_sem_par_silenciado_e_sai_do_principal(r):
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        with _Espelho():
            out["feitos"] = await post_apagado.copias_apagadas([_copia(pa)])
            await _remocoes()
        out["deletes"] = list(c.deletes)
        out["status"] = (db_get_post(pa) or {}).get("delete_status")
        antes = (c.novos, len(c.edits), len(c.deletes))
        a2 = msg(PROMOTOM, P_111543.replace("Próximo Cupom", "Cupom LIBERADO"),
                 urls_longas=TUTORIAL_P, plat=ML, msg_id=a.msg_id)
        await _editar(a2)
        out["edicao_absorvida"] = _intocado(c, antes, pa)
        out["pa"] = pa
    cenario(corpo)
    pa = out["pa"]
    r.check([(m, s) for m, s, _o in out["feitos"]] == [(pa, "silenciado")], "20.silenciado",
            str(out["feitos"]))
    r.check(out["deletes"] == [pa] and out["status"] == "ok", "20.sai_do_principal",
            f"{out['deletes']} {out['status']}")
    r.check(out["edicao_absorvida"], "20.edicao_da_fonte_absorvida")


def test_21_o_que_o_worker_apaga_no_cupons_nao_conta(r):
    from _telethon_fakes import afetadas
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        # o worker apaga a cópia de pa (refazer a cópia, post que deixou de ser cupom)
        out["apagou"] = await espelho_cupons._apagar_copia(ca)
        with _Espelho():
            out["aviso_a"] = await post_apagado.copias_apagadas([ca])
        out["a"] = (_vivo(pa), list(c.deletes), db_espelho_get(pa))
        # delete sem prova e a cópia de pb segue lá (CopiaNoAr): a anotação sai
        orig_del, orig_get = c.delete_messages, getattr(c, "get_messages", None)

        async def sem_prova(dest, ids):
            return afetadas(ids, 0)

        async def ainda_la(dest, ids=None):
            return _M(ids)
        c.delete_messages, c.get_messages = sem_prova, ainda_la
        try:
            await espelho_cupons._apagar_copia(cb)
            out["copia_no_ar"] = False
        except espelho_cupons.CopiaNoAr:
            out["copia_no_ar"] = True
        finally:
            c.delete_messages = orig_del
            if orig_get is None:
                del c.get_messages
            else:
                c.get_messages = orig_get
        # o dono apaga a cópia de pb depois: conta
        antes = len(c.deletes)
        with _Espelho():
            out["aviso_b"] = await post_apagado.copias_apagadas([cb])
            await _remocoes()
        out["b"] = c.deletes[antes:]
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["apagou"] == "apagada" and out["aviso_a"] == [], "21.do_worker_ignorado",
            f"{out['apagou']} {out['aviso_a']}")
    r.check(out["a"][0] and pa not in out["a"][1] and out["a"][2] is not None,
            "21.post_e_vinculo_intactos", str(out["a"]))
    r.check(out["copia_no_ar"] and len(out["aviso_b"]) == 1 and out["b"] == [pb],
            "21.copia_no_ar_desanota_e_o_dono_conta", f"{out['aviso_b']} {out['b']}")


def test_22_aviso_sem_copia_nada(r):
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        with _Espelho():
            out["estranha"] = await post_apagado.copias_apagadas([ca + 777, "x", None, 0, -1])
            out["primeiro"] = await post_apagado.copias_apagadas([ca, ca])
            await _remocoes()
            out["repetido"] = await post_apagado.copias_apagadas([ca])
            await _remocoes()
        out["deletes"] = list(c.deletes)
        out["pa"] = pa
    cenario(corpo)
    pa = out["pa"]
    r.check(out["estranha"] == [], "22.nao_e_copia", str(out["estranha"]))
    r.check(len(out["primeiro"]) == 1 and out["repetido"] == [] and out["deletes"] == [pa],
            "22.uma_vez_so", f"{out['primeiro']} {out['repetido']} {out['deletes']}")


def test_23_sem_limite_todas_saem(r):
    out = {}

    async def corpo(c):
        posts = []
        for i in range(21):
            n = msg(FADA, f"Cupom MASSA{i} na Shopee", cupons=[f"MASSA{i}"], plat=SHP)
            await publicar(n)
            posts.append(_post_de(n))
        copias = [_copia(m) for m in posts]
        with _Espelho():
            out["feitos"] = await post_apagado.copias_apagadas(copias)
            await _remocoes()
            out["repetido"] = await post_apagado.copias_apagadas(copias)
            await _remocoes()
        out["deletes"] = list(c.deletes)
        out["status"] = {(db_get_post(m) or {}).get("delete_status") for m in posts}
        out["posts"] = posts
    cenario(corpo)
    posts = out["posts"]
    r.check(len(out["feitos"]) == 21 and out["repetido"] == [], "23.as_21_uma_vez",
            f"{len(out['feitos'])} {out['repetido']}")
    r.check(sorted(out["deletes"]) == sorted(posts) and out["status"] == {"ok"},
            "23.as_21_saem_do_principal", f"{sorted(out['deletes'])} {out['status']}")


def test_24_handler_do_canal_de_cupons(r):
    from types import SimpleNamespace
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca = _copia(pa)
        regs = []
        cliente = SimpleNamespace(add_event_handler=lambda fn, ev: regs.append((fn, ev)))
        post_apagado.instalar_cupons(cliente, "canal_cupons")
        out["filtro"] = [type(ev).__name__ for _fn, ev in regs]
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        with _Espelho():
            await regs[0][0](SimpleNamespace(deleted_ids=[ca]))
            out["so_agenda"] = (loop.time() - t0) < 0.05 and len(post_apagado._TAREFAS) == 1
            await _drenar()
            await _remocoes()
        out["fim"] = ((db_get_post(pa) or {}).get("fused_into"), pb, list(c.deletes), pa)
    cenario(corpo)
    r.check(out["filtro"] == ["MessageDeleted"], "24.um_handler_de_exclusao", str(out["filtro"]))
    r.check(out["so_agenda"], "24.handler_so_agenda")
    fused, pb, deletes, pa = out["fim"]
    r.check(fused == pb and deletes == [pa], "24.chega_a_remocao", str(out["fim"]))


def test_25_dono_apaga_nos_dois_canais(r):
    out = {}

    async def corpo(c):
        for ordem in ("cupons_depois_principal", "principal_depois_cupons"):
            a = msg(PROMOTOM, P_111543.replace("20%", "25%" if ordem[0] == "c" else "35%"),
                    urls_longas=TUTORIAL_P, plat=ML)
            await publicar(a)
            pa = _post_de(a)
            ca = _copia(pa)
            antes = len(c.deletes)
            with _Espelho():
                if ordem == "cupons_depois_principal":
                    um = await post_apagado.copias_apagadas([ca])
                    await _remocoes()
                    dois = await post_apagado.apagados([pa], "TELEGRAM")
                else:
                    um = await post_apagado.apagados([pa], "TELEGRAM")
                    dois = await post_apagado.copias_apagadas([ca])
                    await _remocoes()
            out[ordem] = (len(um), dois, c.deletes[antes:], pa,
                          (db_get_post(pa) or {}).get("delete_status"))
    cenario(corpo)
    n1, d1, del1, pa1, st1 = out["cupons_depois_principal"]
    r.check(n1 == 1 and d1 == [] and del1 == [pa1] and st1 == "ok",
            "25.cupons_depois_principal", str(out["cupons_depois_principal"]))
    n2, d2, del2, pa2, st2 = out["principal_depois_cupons"]
    r.check(n2 == 1 and d2 == [] and del2 == [] and st2 == "ok",
            "25.principal_depois_cupons", str(out["principal_depois_cupons"]))


def test_26_queda_antes_da_remocao_retoma_no_boot(r):
    import globals as g
    out = {}

    async def corpo(c):
        a = msg(PROMOTOM, P_111543, urls_longas=TUTORIAL_P, plat=ML)
        await publicar(a)
        pa = _post_de(a)
        ca = _copia(pa)
        orig = convergencia.agendar_remocao
        convergencia.agendar_remocao = lambda *a, **k: None      # o processo cai aqui
        try:
            with _Espelho():
                await post_apagado.copias_apagadas([ca])
        finally:
            convergencia.agendar_remocao = orig
        out["pendente"] = (pa in db_remocoes_pendentes(), list(c.deletes))
        g._encerrando = False
        with _Espelho():
            out["retomadas"] = convergencia.retomar_remocoes()
            await _remocoes()
        out["fim"] = (list(c.deletes), (db_get_post(pa) or {}).get("delete_status"), pa)
    cenario(corpo)
    r.check(out["pendente"] == (True, []), "26.fica_pendente", str(out["pendente"]))
    deletes, st, pa = out["fim"]
    r.check(out["retomadas"] >= 1 and deletes == [pa] and st == "ok", "26.boot_retoma",
            str(out["fim"]))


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
    r.check(i_esp < i_dest < i_cup, "27.depois_do_destino_e_do_espelho", str((i_esp, i_dest, i_cup)))
    r.check(i_cup >= 0 and corpo[i_cup].startswith("if espelho_cupons.canal() is not None:")
            and "await client.get_entity(espelho_cupons.canal())" in corpo[i_cup]
            and sum("instalar_cupons" in x for x in corpo) == 1,
            "27.so_com_o_canal_ligado_uma_vez", corpo[i_cup] if i_cup >= 0 else "ausente")
    # O boot nunca espera o Telegram pelas intenções pendentes: quem as
    # confere é a conferência periódica do destino, já no 1º ciclo.
    conferir = next(n for n in ast.walk(ast.parse(ler_fonte("pipeline/post_apagado.py")))
                    if isinstance(n, ast.AsyncFunctionDef) and n.name == "conferir")
    r.check(not any("reconciliar_intencoes" in x for x in corpo)
            and "await espelho_cupons.reconciliar_intencoes()" in ast.unparse(conferir)
            and post_apagado._PRIMEIRA_S <= 60,
            "27.o_boot_nao_espera_as_intencoes_o_1o_ciclo_confere",
            str([x[:80] for x in corpo if "reconciliar" in x]))


def test_28_queda_entre_o_delete_da_copia_e_o_banco(r):
    from database_conexao import _fechar_db, _init_db
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        # 1–2. o worker grava a intenção e o Telegram confirma a exclusão
        out["apagou"] = await espelho_cupons._apagar_copia(ca)
        # 3. o processo cai ANTES de tirar o vínculo (o _apagar o tiraria depois)
        out["vinculo"] = db_espelho_get(pa)
        # 4. reinício: o banco fecha e reabre (o mesmo arquivo) e a memória do
        #    módulo se perde (reload recria o estado do módulo do zero)
        import importlib
        _fechar_db()
        _init_db()
        importlib.reload(espelho_cupons)
        espelho_cupons.iniciar()
        # 5. o aviso atrasado da exclusão chega
        antes = len(c.deletes)
        with _Espelho():
            out["feitos"] = await post_apagado.copias_apagadas([ca])
            await _remocoes()
        out["deletes"] = c.deletes[antes:]
        out["fim"] = (_vivo(pa), db_espelho_get(pa), pa)
    cenario(corpo)
    vivo, vinculo, pa = out["fim"]
    r.check(out["apagou"] == "apagada" and out["vinculo"] is not None, "28.cenario_montado",
            f"{out['apagou']} {out['vinculo']}")
    r.check(out["feitos"] == [] and out["deletes"] == [], "28.principal_nao_e_apagado",
            f"{out['feitos']} {out['deletes']}")
    r.check(vivo and vinculo == out["vinculo"], "28.post_e_vinculo_intactos", f"{vivo} {vinculo}")


def test_29_intencao_esquecida_depois_de_30_dias(r):
    import database_espelho as de
    from database_conexao import _db

    async def corpo(c):
        de.db_espelho_apagando(7001)
        with _db() as db:
            db.execute("UPDATE espelho_apagando SET ts = ts - ? WHERE msg_id_espelho=7001",
                       (de._GUARDAR_S + 1,))
        de.db_espelho_apagando(7002)
        with _db() as db:
            ids = [x for (x,) in db.execute(
                "SELECT msg_id_espelho FROM espelho_apagando ORDER BY 1")]
        estados = [de.db_espelho_apagando(7003), de.db_espelho_apagando(7003)]
        de.db_espelho_apagou(7003)
        estados.append(de.db_espelho_apagando(7003))       # nova tentativa do worker
        return ids, estados, 7003 in de.db_espelho_apagando_pendentes()
    out = {}

    async def run(c):
        out["ids"], out["estados"], out["voltou_pendente"] = await corpo(c)
    cenario(run)
    r.check(out["ids"] == [7002], "29.velha_sai_nova_fica", str(out["ids"]))
    r.check(out["estados"] == ["nova", "pendente", "feita"] and not out["voltou_pendente"],
            "29.estado_anterior_e_feita_nunca_rebaixa", str(out))


def test_30_sem_intencao_gravada_nao_apaga(r):
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        antes = len(c.deletes)
        orig = espelho_cupons.db_espelho_apagando
        espelho_cupons.db_espelho_apagando = lambda _mid: False   # o banco recusou
        try:
            try:
                await espelho_cupons._apagar_copia(ca)
                out["levantou"] = False
            except RuntimeError:
                out["levantou"] = True
            await espelho_cupons._apagar_mensagem(ca)
        finally:
            espelho_cupons.db_espelho_apagando = orig
        out["deletes"] = c.deletes[antes:]
    cenario(corpo)
    r.check(out["levantou"] and out["deletes"] == [], "30.nao_apaga_sem_intencao",
            f"{out['levantou']} {out['deletes']}")


def _reiniciar():
    """O processo cai e volta: o banco fecha e reabre (o mesmo arquivo) e
    a memória do módulo se perde."""
    import importlib
    from database_conexao import _fechar_db, _init_db
    _fechar_db()
    _init_db()
    importlib.reload(espelho_cupons)
    espelho_cupons.iniciar()


class _Canal:
    """get_messages do canal de cupons: devolve as `no_ar` pedidas."""
    def __init__(self, no_ar=(), falha=False):
        self.no_ar, self.falha, self.perguntas = set(no_ar), falha, []

    async def __call__(self, dest, ids=None):
        self.perguntas.append(ids)
        if self.falha:
            raise ConnectionError("rede")
        if isinstance(ids, list):
            return [_M(i) if i in self.no_ar else None for i in ids]
        return _M(ids) if ids in self.no_ar else None


def test_31_queda_antes_do_delete_o_boot_confere(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        de.db_espelho_apagando(ca)          # 1. intenção gravada; 2. cai ANTES do delete
        _reiniciar()                        # 3. reinício
        c.get_messages = _Canal(no_ar=[ca])
        out["boot"] = await espelho_cupons.reconciliar_intencoes()   # 4. a cópia está no ar
        antes = len(c.deletes)
        with _Espelho():                    # 5. o DONO apaga a cópia; o aviso chega
            out["feitos"] = await post_apagado.copias_apagadas([ca])
            await _remocoes()
        out["deletes"] = c.deletes[antes:]
        out["pa"] = pa
    cenario(corpo)
    pa = out["pa"]
    r.check(out["boot"] == (1, 0), "31.boot_acha_a_copia_no_ar", str(out["boot"]))
    r.check(len(out["feitos"]) == 1 and out["deletes"] == [pa],
            "31.a_exclusao_do_dono_conta", f"{out['feitos']} {out['deletes']}")


def test_32_pendente_e_sumiu_nada_sai_do_principal(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        de.db_espelho_apagando(ca)
        _reiniciar()
        c.get_messages = _Canal(no_ar=[])   # sumiu: worker ou dono, não dá para saber
        out["boot"] = await espelho_cupons.reconciliar_intencoes()
        antes = len(c.deletes)
        with _Espelho():
            out["feitos"] = await post_apagado.copias_apagadas([ca])
            await _remocoes()
        out["deletes"] = c.deletes[antes:]
        out["vivo"] = _vivo(pa)
    cenario(corpo)
    r.check(out["boot"] == (0, 1) and out["feitos"] == [] and out["deletes"] == []
            and out["vivo"], "32.lado_seguro", str(out))


def test_33_delete_sem_resposta_a_leitura_decide(r):
    import database_espelho as de
    from database_conexao import _db
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        orig = c.delete_messages

        async def sem_resposta(dest, ids):
            raise ConnectionError("rede caiu no meio do delete")
        c.delete_messages = sem_resposta
        try:
            c.get_messages = _Canal(no_ar=[ca])          # ca segue no ar
            for cx in (ca, cb):
                try:
                    await espelho_cupons._apagar_copia(cx)
                except Exception:                         # noqa: BLE001
                    pass
        finally:
            c.delete_messages = orig
        with _db() as db:
            out["intencoes"] = sorted(db.execute(
                "SELECT msg_id_espelho, feito FROM espelho_apagando").fetchall())
        antes = len(c.deletes)
        with _Espelho():
            out["a"] = await post_apagado.copias_apagadas([ca])   # o dono apaga ca depois
            out["b"] = await post_apagado.copias_apagadas([cb])   # cb sumiu no delete sem resposta
            await _remocoes()
        out["deletes"] = c.deletes[antes:]
        # resposta malformada no boot: nada muda
        de.db_espelho_apagando(9999001)
        c.get_messages = lambda dest, ids=None: _ret("isto não é lista")
        out["malformada"] = await espelho_cupons.reconciliar_intencoes()
        with _db() as db:
            out["pendente"] = db.execute(
                "SELECT feito FROM espelho_apagando WHERE msg_id_espelho=9999001").fetchone()
        out["ids"] = (pa, pb, ca, cb)
    cenario(corpo)
    pa, pb, ca, cb = out["ids"]
    r.check(out["intencoes"] == [(cb, 1)], "33.no_ar_sai_sumiu_feita", str(out["intencoes"]))
    r.check(len(out["a"]) == 1 and out["b"] == [] and out["deletes"] == [pa],
            "33.so_a_do_dono_conta", f"{out['a']} {out['b']} {out['deletes']}")
    r.check(out["malformada"] == (0, 0) and out["pendente"] == (0,),
            "33.malformada_nao_muda", f"{out['malformada']} {out['pendente']}")


async def _ret(v):
    return v


class _Canais:
    """get_messages dos DOIS canais: o principal sempre no ar; o de cupons
    conforme `roteiro` — uma lista de conjuntos "no ar", um por pergunta
    (a última vale para as seguintes); `falha` = quantas perguntas ao canal
    de cupons levantam antes."""
    def __init__(self, roteiro=(set(),), falha=0):
        self.roteiro, self.falha, self.cupons = list(roteiro), falha, []

    async def __call__(self, dest, ids=None):
        import config
        if dest == config.GRUPO_DESTINO:
            return [_M(i) for i in ids] if isinstance(ids, list) else _M(ids)
        self.cupons.append(ids)
        if self.falha:
            self.falha -= 1
            raise ConnectionError("rede")
        no_ar = self.roteiro.pop(0) if len(self.roteiro) > 1 else self.roteiro[0]
        if isinstance(ids, list):
            return [_M(i) for i in ids if i in no_ar]           # omite o resto (truncada)
        return _M(ids) if ids in no_ar else None


class _CanalLigado:
    """O canal de cupons ligado no processo do teste (a conferência só
    confere as intenções com ele ligado)."""
    def __enter__(self):
        self.antes = (espelho_cupons._canal, espelho_cupons._aberto)
        espelho_cupons._canal, espelho_cupons._aberto = "cupons_teste", True
        espelho_cupons._CONFIRMAR_S = 0.0
        return self

    def __exit__(self, *_):
        espelho_cupons._canal, espelho_cupons._aberto = self.antes


def test_34_boot_falha_o_ciclo_seguinte_resolve(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        de.db_espelho_apagando(ca)                      # queda antes do delete
        _reiniciar()
        with _CanalLigado():
            # a leitura falha em TODAS as tentativas do saida.operar (3)
            c.get_messages = _Canais(roteiro=[{ca}], falha=3)
            out["boot"] = await espelho_cupons.reconciliar_intencoes()   # o boot falha
            out["pendente_depois_do_boot"] = de.db_espelho_apagando_pendentes()
            with _Espelho():
                await post_apagado.conferir()           # o ciclo seguinte
            out["pendente_depois_do_ciclo"] = de.db_espelho_apagando_pendentes()
            antes = len(c.deletes)
            with _Espelho():
                out["feitos"] = await post_apagado.copias_apagadas([ca])
                await _remocoes()
            out["deletes"] = c.deletes[antes:]
        out["ids"] = (pa, ca)
    cenario(corpo)
    pa, ca = out["ids"]
    r.check(out["boot"] == (0, 0) and out["pendente_depois_do_boot"] == [ca],
            "34.boot_falhou_e_ficou_pendente", str(out))
    r.check(out["pendente_depois_do_ciclo"] == [], "34.o_ciclo_resolve",
            str(out["pendente_depois_do_ciclo"]))
    r.check(len(out["feitos"]) == 1 and out["deletes"] == [pa], "34.a_exclusao_do_dono_conta",
            f"{out['feitos']} {out['deletes']}")


def test_35_resposta_truncada_nao_prova_ausencia(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        with _CanalLigado():
            de.db_espelho_apagando(7101)
            c.get_messages = _Canais(roteiro=[set(), {7101}])   # omitida, depois no ar
            out["uma"] = await espelho_cupons.reconciliar_intencoes()
            de.db_espelho_apagando(7102)
            c.get_messages = _Canais(roteiro=[set(), set()])    # omitida duas vezes
            out["duas"] = await espelho_cupons.reconciliar_intencoes()
            de.db_espelho_apagando(7103)
            c.get_messages = lambda dest, ids=None: _ret([_M(424242)])   # id não pedido
            out["estranha"] = await espelho_cupons.reconciliar_intencoes()
            out["pendentes"] = de.db_espelho_apagando_pendentes()
    cenario(corpo)
    r.check(out["uma"] == (1, 0), "35.omitida_uma_vez_esta_no_ar", str(out["uma"]))
    r.check(out["duas"] == (0, 1), "35.omitida_duas_vezes_sumiu", str(out["duas"]))
    r.check(out["estranha"] == (0, 0) and out["pendentes"] == [7103],
            "35.malformada_nao_muda", f"{out['estranha']} {out['pendentes']}")


def test_36_sem_teto_de_100(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        ids = [7200 + i for i in range(250)]
        for i in ids:
            de.db_espelho_apagando(i)
        with _CanalLigado():
            canais = _Canais(roteiro=[set(ids)])
            c.get_messages = canais
            out["res"] = await espelho_cupons.reconciliar_intencoes()
            out["perguntas"] = [len(x) for x in canais.cupons]
        out["pendentes"] = de.db_espelho_apagando_pendentes()
    cenario(corpo)
    r.check(out["res"] == (250, 0) and out["pendentes"] == [], "36.as_250", str(out["res"]))
    r.check(out["perguntas"] == [100, 100, 50], "36.lotes_de_100", str(out["perguntas"]))


class _PorLote:
    """get_messages do canal de cupons por id: `ruins` → resposta malformada
    (um id não pedido); `levanta` → exceção; `flood` → FloodWait longo; o
    resto, no ar."""
    def __init__(self, ruins=(), levanta=(), flood=()):
        self.ruins, self.levanta, self.flood = set(ruins), set(levanta), set(flood)
        self.perguntas = []

    async def __call__(self, dest, ids=None):
        from telethon import errors
        lote = ids if isinstance(ids, list) else [ids]
        self.perguntas.append(list(lote))
        if self.flood & set(lote):
            raise errors.FloodWaitError(seconds=999999)    # o FloodWait do harness
        if self.levanta & set(lote):
            raise RuntimeError("leitura falhou")
        if self.ruins & set(lote):
            return [_M(10 ** 9)]                         # id que ninguém pediu
        return [_M(i) for i in lote]


def test_38_sem_teto_e_sem_inanicao(r):
    import database_espelho as de
    out = {}

    async def corpo(c):
        ids = [70000 + i for i in range(1200)]
        for i in ids:
            de.db_espelho_apagando(i)
        with _CanalLigado():
            fake = _PorLote(ruins=ids[:1000])
            c.get_messages = fake
            out["1"] = await espelho_cupons.reconciliar_intencoes()
            out["perguntas_1"] = len(fake.perguntas)
            out["pendentes_1"] = de.db_espelho_apagando_pendentes()
            c.get_messages = _PorLote()                   # o ciclo seguinte, resposta boa
            out["2"] = await espelho_cupons.reconciliar_intencoes()
            out["pendentes_2"] = de.db_espelho_apagando_pendentes()
        out["ids"] = ids
    cenario(corpo)
    ids = out["ids"]
    r.check(out["1"] == (200, 0) and out["pendentes_1"] == ids[:1000],
            "38.as_200_seguintes_na_mesma_chamada", f"{out['1']} {len(out['pendentes_1'])}")
    r.check(out["perguntas_1"] == 12, "38.os_12_lotes_perguntados", str(out["perguntas_1"]))
    r.check(out["2"] == (1000, 0) and out["pendentes_2"] == [], "38.ciclo_seguinte_resolve_as_1000",
            f"{out['2']} {len(out['pendentes_2'])}")


def test_39_lote_com_falha_nao_para_os_outros_e_floodwait_da_a_volta(r):
    import database_espelho as de
    from database_conexao import _db
    out = {}

    def limpar():
        with _db() as db:
            db.execute("DELETE FROM espelho_apagando")

    async def corpo(c):
        a = [80000 + i for i in range(300)]
        with _CanalLigado():
            # (1) a leitura do 1º lote falha: os outros dois seguem
            limpar()
            for i in a:
                de.db_espelho_apagando(i)
            espelho_cupons._CURSOR_INTENCOES["apos"] = None
            c.get_messages = _PorLote(levanta=a[:100])
            out["falha"] = await espelho_cupons.reconciliar_intencoes()
            out["pend_falha"] = de.db_espelho_apagando_pendentes()
            # (2) FloodWait no 1º lote, com os TRÊS pendentes: a chamada para...
            limpar()
            for i in a:
                de.db_espelho_apagando(i)
            flood = _PorLote(flood=a[:100])
            c.get_messages = flood
            out["flood"] = await espelho_cupons.reconciliar_intencoes()
            out["flood_lotes"] = [p[0] for p in flood.perguntas]
            # ...e a próxima começa DEPOIS do lote tentado, dando a volta (aqui
            # todas as respostas vêm malformadas: a volta fica completa, nada sai)
            depois = _PorLote(ruins=a)
            c.get_messages = depois
            out["volta"] = await espelho_cupons.reconciliar_intencoes()
            out["volta_lotes"] = [p[0] for p in depois.perguntas]
            # (3) volta completa, sem FloodWait: a seguinte recomeça do começo
            recomeco = _PorLote()
            c.get_messages = recomeco
            out["recomeco"] = await espelho_cupons.reconciliar_intencoes()
            out["recomeco_lotes"] = [p[0] for p in recomeco.perguntas]
            out["pend_fim"] = de.db_espelho_apagando_pendentes()
        out["a"] = a
    cenario(corpo)
    a = out["a"]
    r.check(out["falha"] == (200, 0) and out["pend_falha"] == a[:100],
            "39.falha_num_lote_os_outros_seguem", f"{out['falha']} {len(out['pend_falha'])}")
    r.check(out["flood"] == (0, 0) and out["flood_lotes"] == [a[0]],
            "39.floodwait_para_a_chamada", str(out["flood_lotes"]))
    r.check(out["volta_lotes"] == [a[100], a[200], a[0]] and out["volta"] == (0, 0),
            "39.a_proxima_comeca_depois_e_da_a_volta", f"{out['volta_lotes']} {out['volta']}")
    r.check(out["recomeco_lotes"] == [a[0], a[100], a[200]] and out["recomeco"] == (300, 0)
            and out["pend_fim"] == [], "39.volta_completa_recomeca_do_comeco",
            f"{out['recomeco_lotes']} {out['recomeco']}")


def test_37_copia_some_no_meio_do_delete_lado_seguro(r):
    """A cópia some ENQUANTO o delete do worker está em curso e o delete
    responde pts 0. Duas leituras, com as MESMAS entradas para o código:
    (a) o dono a apagou no meio; (b) o próprio delete já tinha sido executado
    numa transmissão anterior e a resposta se perdeu — o Telethon 1.45.0
    reenvia os pedidos pendentes depois de reconectar
    (MTProtoSender._reconnect: _send_queue.extend(_pending_state.values())),
    e o reenvio acha a cópia já apagada (pts 0). O aviso do Telegram não diz
    quem apagou (e é a mesma conta). Sem prova de autoria: o lado seguro —
    a intenção vira FEITA, o principal FICA, a cópia não volta, e o log diz
    qual cópia foi (o dono decide à mão)."""
    from _telethon_fakes import afetadas
    from types import SimpleNamespace
    import database_espelho as de
    from database_conexao import _db
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        post_apagado.instalar_cupons(SimpleNamespace(add_event_handler=lambda *a: None),
                                     "canal_cupons")
        orig_del = c.delete_messages
        avisos = []

        import config

        async def some_no_meio(dest, ids):
            if dest == config.GRUPO_DESTINO:            # o principal: o de sempre
                return await orig_del(dest, ids)
            avisos.append(await post_apagado.copias_apagadas([ids]))   # chega em curso
            return afetadas(ids, 0)                     # esta resposta não apagou nada
        c.get_messages = _Canais(roteiro=[set()])       # a cópia sumiu
        c.delete_messages = some_no_meio
        antes = len(c.deletes)
        try:
            with _Log("SISTEMA") as log, _Espelho():
                out["a_res"] = await espelho_cupons._apagar_copia(ca)
                await _drenar()
                await _remocoes()
                # o aviso atrasado (o vínculo ainda existe): também não conta
                avisos.append(await post_apagado.copias_apagadas([ca]))
                await _remocoes()
        finally:
            c.delete_messages = orig_del
        with _db() as db:
            out["a_feito"] = db.execute("SELECT feito FROM espelho_apagando"
                                        " WHERE msg_id_espelho=?", (ca,)).fetchone()
        out["a"] = (avisos, c.deletes[antes:], _vivo(pa),
                    len(log.com(f"[CUPONS_AUTORIA_INCERTA] cópia:{ca}")))
        # o lado seguro: tentativa anterior do worker ficou sem resposta
        async def sem_resposta(dest, ids):
            raise ConnectionError("rede")
        c.get_messages = _Canais(roteiro=[set()], falha=1)   # nem a leitura respondeu
        c.delete_messages = sem_resposta
        try:
            await espelho_cupons._apagar_copia(cb)
        except ConnectionError:
            pass
        async def ja_sumiu(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            return afetadas(ids, 0)
        c.delete_messages = ja_sumiu
        antes = len(c.deletes)
        with _Espelho():
            out["b_res"] = await espelho_cupons._apagar_copia(cb)
            await _drenar()
            await _remocoes()
        c.delete_messages = orig_del
        out["b"] = (c.deletes[antes:], _vivo(pb))
    cenario(corpo)
    avisos, deletes, vivo, logs = out["a"]
    r.check(avisos == [[], []], "37.os_avisos_nao_contam", str(avisos))
    r.check(out["a_res"] == "ausente" and deletes == [] and vivo and out["a_feito"] == (1,),
            "37.sem_prova_de_autoria_o_principal_fica",
            f"{out['a_res']} {deletes} {vivo} {out['a_feito']}")
    r.check(logs == 1, "37.o_log_diz_qual_copia", str(logs))
    r.check(out["b_res"] == "ausente" and out["b"] == ([], True), "37.tentativa_anterior_lado_seguro",
            f"{out['b_res']} {out['b']}")


def test_40_conferencia_no_meio_do_delete_do_worker(r):
    """5ª revisão. O worker grava PENDENTE e fica esperando o Telegram
    (FloodWait, semáforo, reconexão). A conferência periódica começa no
    meio, lê a cópia AINDA no ar — e não pode tirar a intenção. O worker
    retoma e apaga; o aviso chega (antes e depois da resposta): é do
    worker, o principal fica. O inverso, na mesma janela: o DONO apaga
    OUTRA cópia — essa conta (a proteção é por cópia, não trava o resto)."""
    from _telethon_fakes import afetadas
    import database_espelho as de
    from database_conexao import _db
    import config
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        orig_del = c.delete_messages
        portao, esperando = asyncio.Event(), asyncio.Event()
        avisos = []

        async def delete_que_espera(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            esperando.set()
            await portao.wait()                          # o Telegram ainda não respondeu
            avisos.append(await post_apagado.copias_apagadas([ids]))   # aviso antes da resposta
            return afetadas(ids, 1)                      # o worker apagou
        with _CanalLigado():
            c.delete_messages = delete_que_espera
            c.get_messages = _Canais(roteiro=[{ca, cb}])  # as duas cópias ainda no ar
            try:
                with _Espelho():
                    worker = asyncio.ensure_future(espelho_cupons._apagar_copia(ca))
                    await esperando.wait()
                    out["conferencia"] = await espelho_cupons.reconciliar_intencoes()
                    out["pendentes_no_meio"] = de.db_espelho_apagando_pendentes()
                    antes = len(c.deletes)
                    out["dono_outra"] = await post_apagado.copias_apagadas([cb])
                    await _remocoes()
                    out["deletes_outra"] = c.deletes[antes:]
                    portao.set()
                    out["res"] = await worker
                    avisos.append(await post_apagado.copias_apagadas([ca]))   # aviso atrasado
                    antes = len(c.deletes)
                    await _drenar()
                    await _remocoes()
                    out["deletes_fim"] = c.deletes[antes:]
            finally:
                c.delete_messages = orig_del
        with _db() as db:
            out["feito"] = db.execute("SELECT feito FROM espelho_apagando"
                                      " WHERE msg_id_espelho=?", (ca,)).fetchone()
        out["avisos"], out["vivo"], out["ids"] = avisos, _vivo(pa), (pa, pb, ca)
    cenario(corpo)
    pa, pb, ca = out["ids"]
    r.check(out["conferencia"] == (0, 0) and out["pendentes_no_meio"] == [ca],
            "40.a_conferencia_nao_tira_a_intencao_em_curso",
            f"{out['conferencia']} {out['pendentes_no_meio']}")
    r.check(len(out["dono_outra"]) == 1 and out["deletes_outra"] == [pb],
            "40.o_dono_apaga_outra_copia_e_conta", f"{out['dono_outra']} {out['deletes_outra']}")
    r.check(out["res"] == "apagada" and out["avisos"] == [[], []] and out["vivo"]
            and out["deletes_fim"] == [] and out["feito"] == (1,),
            "40.o_aviso_e_do_worker_o_principal_fica",
            f"{out['res']} {out['avisos']} {out['vivo']} {out['deletes_fim']} {out['feito']}")


def test_41_resultado_obsoleto_da_conferencia_nao_vale(r):
    """5ª revisão. A conferência OBSERVA a cópia no ar; antes de ela gravar,
    o worker começa (e termina) uma tentativa nova. A transição da
    conferência vale só para a GERAÇÃO da intenção que ela observou:
    (a) o worker provou o delete → FEITA fica; (b) o worker falhou sem
    resposta e sem leitura → a PENDENTE dele fica (não se sabe se apagou).
    Em ambos o aviso que chega depois é do worker: o principal fica."""
    from _telethon_fakes import afetadas
    import database_espelho as de
    from database_conexao import _db
    import config
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        orig_del, orig_lote = c.delete_messages, espelho_cupons._conferir_lote

        async def apaga_com_prova(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            return afetadas(ids, 1)

        async def falha_sem_resposta(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            raise RuntimeError("sem resposta")       # não é de rede: o operar não repete

        async def rodar(copia, delete, leitura_falha):
            async def lote_e_worker(ids):
                res = await orig_lote(ids)           # 1. a conferência observa: no ar
                c.delete_messages = delete           # 2. o worker começa DEPOIS e termina
                if leitura_falha:
                    c.get_messages = _Canal(falha=True)
                try:
                    await espelho_cupons._apagar_copia(copia)
                except Exception:                     # noqa: BLE001
                    pass
                finally:
                    c.delete_messages = orig_del
                return res                            # 3. a conferência grava o que viu
            de.db_espelho_apagando(copia)             # sobra de uma queda: PENDENTE
            c.get_messages = _Canais(roteiro=[{copia}])
            espelho_cupons._conferir_lote = lote_e_worker
            try:
                conf = await espelho_cupons.reconciliar_intencoes()
            finally:
                espelho_cupons._conferir_lote = orig_lote
            with _db() as db:
                linha = db.execute("SELECT feito FROM espelho_apagando"
                                   " WHERE msg_id_espelho=?", (copia,)).fetchone()
            antes = len(c.deletes)
            with _Espelho():
                aviso = await post_apagado.copias_apagadas([copia])   # o aviso do worker
                await _remocoes()
            return conf, linha, aviso, c.deletes[antes:]

        with _CanalLigado():
            out["a"] = await rodar(ca, apaga_com_prova, False)
            out["b"] = await rodar(cb, falha_sem_resposta, True)
        out["vivos"] = (_vivo(pa), _vivo(pb))
    cenario(corpo)
    r.check(out["a"] == ((0, 0), (1,), [], []), "41.prova_do_worker_vence_a_observacao_velha",
            str(out["a"]))
    r.check(out["b"] == ((0, 0), (0,), [], []), "41.tentativa_nova_sem_resposta_fica_pendente",
            str(out["b"]))
    r.check(out["vivos"] == (True, True), "41.o_principal_fica", str(out["vivos"]))


def test_42_em_curso_na_leitura_da_conferencia_nem_e_perguntada(r):
    """5ª revisão. O delete do worker JÁ está em curso quando a conferência
    lê as pendentes. A cópia ainda está no ar; depois o delete do worker
    falha sem resposta e nem a leitura dele responde — a intenção dele fica
    PENDENTE, com a MESMA geração que a conferência teria lido. Por isso a
    intenção em curso nem entra na conferência: se entrasse, a observação
    "no ar" (de antes do delete) a tiraria, e o aviso do delete — que pode
    ter sido executado — contaria como do dono."""
    import database_espelho as de
    from database_conexao import _db
    import config
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        orig_del, orig_lote = c.delete_messages, espelho_cupons._conferir_lote
        portao, esperando = asyncio.Event(), asyncio.Event()

        async def delete_que_falha(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            esperando.set()
            await portao.wait()
            c.get_messages = _Canal(falha=True)      # nem a leitura do worker responde
            raise RuntimeError("sem resposta")

        perguntadas = []

        async def lote_e_solta_o_worker(ids):
            perguntadas.extend(ids)
            res = await orig_lote(ids)               # a conferência viu: no ar
            portao.set()                             # o worker falha e termina
            with contextlib.suppress(Exception):
                await worker
            return res
        with _CanalLigado():
            c.delete_messages = delete_que_falha
            c.get_messages = _Canais(roteiro=[{ca}])
            espelho_cupons._conferir_lote = lote_e_solta_o_worker
            try:
                worker = asyncio.ensure_future(espelho_cupons._apagar_copia(ca))
                await esperando.wait()
                out["conferencia"] = await espelho_cupons.reconciliar_intencoes()
                portao.set()
                with contextlib.suppress(Exception):
                    await worker
            finally:
                espelho_cupons._conferir_lote = orig_lote
                c.delete_messages = orig_del
            with _db() as db:
                out["linha"] = db.execute("SELECT feito FROM espelho_apagando"
                                          " WHERE msg_id_espelho=?", (ca,)).fetchone()
            antes = len(c.deletes)
            with _Espelho():
                out["aviso"] = await post_apagado.copias_apagadas([ca])
                await _remocoes()
            out["deletes"] = c.deletes[antes:]
        out["perguntadas"], out["vivo"] = perguntadas, _vivo(pa)
    cenario(corpo)
    r.check(out["perguntadas"] == [] and out["conferencia"] == (0, 0),
            "42.em_curso_nem_e_perguntada", f"{out['perguntadas']} {out['conferencia']}")
    r.check(out["linha"] == (0,) and out["aviso"] == [] and out["deletes"] == [] and out["vivo"],
            "42.a_pendente_do_worker_fica_e_o_aviso_nao_conta",
            f"{out['linha']} {out['aviso']} {out['deletes']} {out['vivo']}")


def test_43_intencao_vencida_nao_bloqueia_o_dono(r):
    """5ª revisão. A intenção vale 30 dias (_GUARDAR_S) — também na decisão
    de autoria, não só na limpeza que roda quando outra é gravada. PENDENTE
    ou FEITA com mais de 30 dias: a exclusão do dono conta (e a conferência
    não pergunta por ela). Com 29 dias ainda bloqueia."""
    import database_espelho as de
    from database_conexao import _db
    out = {}

    async def corpo(c):
        pa, pb = await _dois_posts(out)()
        ca, cb = _copia(pa), _copia(pb)
        de.db_espelho_apagando(ca)                       # PENDENTE (o worker nunca concluiu)
        de.db_espelho_apagando(cb)
        de.db_espelho_apagou(cb)                         # FEITA
        with _db() as db:
            db.execute("UPDATE espelho_apagando SET ts = ts - ?", (de._GUARDAR_S + 3600,))
        out["pendentes"] = de.db_espelho_apagando_pendentes()
        antes = len(c.deletes)
        with _Espelho():
            out["feitos"] = await post_apagado.copias_apagadas([ca, cb])
            await _remocoes()
        out["deletes"] = sorted(c.deletes[antes:])
        # 29 dias: ainda vale
        pc, _pd = await _dois_posts(out)()
        cc = _copia(pc)
        de.db_espelho_apagando(cc)
        with _db() as db:
            db.execute("UPDATE espelho_apagando SET ts = ts - ? WHERE msg_id_espelho=?",
                       (de._GUARDAR_S - 86400, cc))
        antes = len(c.deletes)
        with _Espelho():
            out["feitos_29"] = await post_apagado.copias_apagadas([cc])
            await _remocoes()
        out["deletes_29"] = c.deletes[antes:]
        out["ids"] = (pa, pb)
    cenario(corpo)
    pa, pb = out["ids"]
    r.check(out["pendentes"] == [], "43.a_conferencia_nao_pergunta_pela_vencida",
            str(out["pendentes"]))
    r.check(len(out["feitos"]) == 2 and out["deletes"] == sorted([pa, pb]),
            "43.vencida_nao_bloqueia_o_dono", f"{out['feitos']} {out['deletes']}")
    r.check(out["feitos_29"] == [] and out["deletes_29"] == [], "43.com_29_dias_ainda_vale",
            f"{out['feitos_29']} {out['deletes_29']}")


def test_44_delete_em_curso_nunca_e_do_dono(r):
    """Defesa em profundidade. Mesmo que a linha da intenção se perca no
    meio (qualquer falha de banco), o aviso de uma cópia com delete do
    worker EM CURSO não conta como do dono; e a prova do worker grava a
    FEITA mesmo sem a linha — o aviso atrasado também não conta."""
    from _telethon_fakes import afetadas
    from database_conexao import _db
    import config
    out = {}

    async def corpo(c):
        pa, _pb = await _dois_posts(out)()
        ca = _copia(pa)
        orig_del = c.delete_messages
        portao, esperando = asyncio.Event(), asyncio.Event()

        async def delete_que_espera(dest, ids):
            if dest == config.GRUPO_DESTINO:
                return await orig_del(dest, ids)
            esperando.set()
            await portao.wait()
            return afetadas(ids, 1)
        c.delete_messages = delete_que_espera
        try:
            with _Espelho():
                worker = asyncio.ensure_future(espelho_cupons._apagar_copia(ca))
                await esperando.wait()
                with _db() as db:
                    db.execute("DELETE FROM espelho_apagando")     # a linha se perdeu
                antes = len(c.deletes)
                out["no_meio"] = await post_apagado.copias_apagadas([ca])
                portao.set()
                out["res"] = await worker
                out["depois"] = await post_apagado.copias_apagadas([ca])
                await _remocoes()
                out["deletes"] = c.deletes[antes:]
        finally:
            c.delete_messages = orig_del
        with _db() as db:
            out["feito"] = db.execute("SELECT feito FROM espelho_apagando"
                                      " WHERE msg_id_espelho=?", (ca,)).fetchone()
        out["vivo"] = _vivo(pa)
    cenario(corpo)
    r.check(out["no_meio"] == [], "44.em_curso_nao_e_do_dono", str(out["no_meio"]))
    r.check(out["res"] == "apagada" and out["feito"] == (1,) and out["depois"] == []
            and out["deletes"] == [] and out["vivo"], "44.a_prova_grava_feita_sem_a_linha",
            f"{out['res']} {out['feito']} {out['depois']} {out['deletes']} {out['vivo']}")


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
