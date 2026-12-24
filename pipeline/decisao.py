"""
Módulo 2 — Decisão de evolução.

Responsabilidade ÚNICA: dado o candidato (norm/montada/score) e o estado
atual da identidade, DECIDIR — ignorar, evoluir o post existente, ou (sem
estado) publicar novo. NÃO aplica nada no destino: publicar/editar/
substituir é o Módulo 3 (publicação).

Camada PURA: não toca Telegram, não toca banco, não loga. Recebe fatos e
devolve uma Decisao. O chamador registra os logs e executa a ação.

Política (APRENDER ≠ EVOLUIR, ratificada):
  - mesma fonte manda o mesmo produto de NOVO com conteúdo diferente
    do que está no ar → post NOVO (MESMA_FONTE_REPOSTOU);
  - score MAIOR → evolui;
  - fora da janela, outro grupo com score <= líder → ignora (LIDER_TRAVADO);
  - teto de edições → ignora SOMENTE o ramo de evolução (Frente 0 §5):
    não encerra a família, não bloqueia sincronização/reativação/renascimento;
  - score igual e texto quase idêntico → ignora (DUP_SILENCIOSO);
  - resto → ignora (SCORE_NAO_EVOLUI).

[FASE 2] SEPARAÇÃO CONTEÚDO × MÍDIA
------------------------------------
A decisão de MÍDIA deixou de morar aqui. Este módulo decide o CONTEÚDO;
pipeline.midia_politica decide a IMAGEM. As duas são calculadas em
paralelo e viajam juntas na mesma Decisao, mas nenhuma manda na outra:

  - `acao`/`motivo`      → o que acontece com o TEXTO
  - `trocar_midia`       → o que acontece com a IMAGEM
  - IGNORAR + trocar_midia=True é um resultado VÁLIDO e frequente
    (o texto não evolui, mas a imagem sobe de classe).

[F5] APRENDER ≠ EVOLUIR
------------------------
O ramo CUPOM_ENRIQUECIDO foi REMOVIDO. Ele ficava ACIMA da comparação
de score e deixava um código inédito comprar a vitória textual: um
texto de score 11 derrubava um de 17 só por trazer um código novo. Pior,
gravava `max(score, score_atual)` — o post passava a afirmar um score
herdado de um texto que não estava mais no ar, e candidatos MAIS RICOS
que o texto publicado eram rejeitados até o fim do ciclo.

Descobrir uma nova forma de reconhecer a oferta não dá a essa mensagem
o direito de substituir o texto vencedor. O código inédito continua
alimentando memória (memoria_cupom), família (familia.absorver) e
identidade — mas a evolução TEXTUAL é decidida só por score, e a
sincronização continua pertencendo ao líder textual.

INVARIANTE: post_estado.score descreve SEMPRE o texto publicado.

O antigo `TROCA_IMG_BOA` foi REMOVIDO. Ele era um EVOLUIR, e evolução
grava o texto novo — trocar a imagem sobrescrevia o texto vencedor.
Agora é TROCA/upgrade na política de mídia, sem consumir edit_count e
sem depender de janela temporal de reenvio (uma imagem boa que
chega 45s depois precisa poder substituir uma ruim).
INVARIANTE: nenhum caminho de publicação pode alterar a mídia publicada
contra politica_midia(). Por isso `permite_substituir` e
`exigir_imagem` são REBAIXADOS por _com_midia() quando a política diz
PRESERVA — senão o fallback de substituição (delete+repost) reintroduzia
a imagem nova pela porta dos fundos, e de forma irrecuperável: guardamos
midia_chat, não os bytes da imagem publicada.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from config import _MAX_EDITS
from pipeline.midia_politica import (DESCONHECIDA, PRESERVA_COMPOSICAO,
                                     PRESERVA_MIDIA_IGUAL, PRESERVA_NATUREZA,
                                     SEM_MIDIA, TROCA_NATUREZA, politica_midia)
from pipeline.score_escala import V_LEGADO, score_na_escala
from pipeline.vida_oferta import viva
from pipeline.reativacao import eh_reativacao

# Ações possíveis
IGNORAR  = "IGNORAR"
EVOLUIR  = "EVOLUIR"
PUBLICAR = "PUBLICAR"   # sem estado: não há post parente vivo
RENASCER = "RENASCER"   # reativação em ciclo vivo → post NOVO (novo ciclo)
SINCRONIZAR = "SINCRONIZAR"   # edição do líder → espelha conteúdo (sem edit_count)


@dataclass
class Decisao:
    acao: str                      # IGNORAR | EVOLUIR | PUBLICAR
    motivo: str = ""               # rótulo p/ log
    novo_score: int = 0
    exigir_imagem: bool = False
    permite_substituir: bool = False
    # [FASE 2] decisão de MÍDIA — independente da de conteúdo.
    # Governa TODOS os caminhos que podem tocar a imagem publicada:
    # edição, fallback de substituição e sincronização.
    trocar_midia: bool = False
    motivo_midia: str = ""
    # contexto p/ logs fiéis no chamador:
    na_janela: bool = False
    score_atual: int = 0
    delta: int = 0
    sim: float = 0.0
    # [E4.0] FATO, não ação: o texto do candidato é IDÊNTICO ao texto
    # publicado. Só é preenchido no ramo SINCRONIZAR. A ação continua
    # sendo SINCRONIZAR — trocá-la por IGNORAR mudaria a operação de
    # família de unir() para absorver() e perderia o reapontamento de
    # âncoras. Quem consome decide não fazer I/O; ninguém pula domínio.
    texto_igual: bool = False
    # [Caso 47696] FATO, não ação: a escrita transforma o post de cupom em
    # produto. Os aplicadores o leem para só mudar o post de canal com a
    # imagem do produto no ar.
    muda_natureza: bool = False


def decidir(norm, montada, score: int, estado: dict | None,
            agora: float, is_edit: bool = False,
            *, midia_key_aceita: str = "",
            midia_candidata: bool | None = None,
            destino_candidato: bool | None = None,
            destino_post: bool | None = None,
            composicao: str | None = None,
            retencao: bool = False,
            mesma_fonte: bool | None = None,
            so_imagem: bool = False,
            cupom_com_destino: bool = False,
            muda_natureza: bool = False) -> Decisao:
    """Decide a ação para um candidato: PUBLICAR (sem estado vivo),
    EVOLUIR ou IGNORAR (com estado). Não executa nada.

    [E4.0] `midia_key_aceita` é um FATO fornecido pelo orquestrador (a
    mídia efetivamente publicada naquele post). Keyword-only e com
    default: quem não se pronuncia recebe o comportamento anterior.
    Esta camada continua PURA — não lê globals, não lê banco.

    [E5.0] `midia_candidata` é o FATO de PRESENÇA de mídia candidata,
    entregue pelo orquestrador quando os bytes ainda não foram
    materializados. Mesmo idioma da E4.0: aditivo, keyword-only, e
    `None` preserva byte a byte o comportamento anterior — o fato volta
    a ser derivado de `montada.imagem`.

    A E5.0 muda QUANDO os bytes existem, nunca a REGRA: a autoridade de
    mídia continua sendo `politica_midia`, que recebe o mesmo fato de
    veracidade que sempre recebeu.

    `destino_candidato` / `destino_post` são FATOS de família: o
    candidato declara destino? a família do post já tem destino? Mesmo
    idioma: keyword-only, e `None` preserva o comportamento anterior.

    [Frente 8b] `composicao` é o FATO estrutural entregue pelo
    orquestrador: a composição forte do candidato em relação ao que o
    post EXIBE (familia.relacao_composicao) — IGUAL | AMPLIA | REDUZ |
    PARCIAL. `None` preserva byte a byte o comportamento anterior.

    [ML lista] `retencao` é FATO do orquestrador: a composição só cobre
    o que o post exibe porque o texto composto mantém no ar cupons de
    OUTRA fonte (pipeline.retencao_cupons). O texto evolui; a imagem
    publicada fica — quem não cobre o post sozinho não fala pela mídia
    dele (a mesma regra do REDUZ/PARCIAL abaixo), e a edição é no lugar,
    nunca apagar+reenviar. False preserva byte a byte o anterior.

    [Mesma fonte] `mesma_fonte` é FATO do orquestrador: o candidato é
    produto, é mensagem NOVA, outra mensagem da MESMA fonte já está
    ligada a este post (esta ainda não) e o texto novo difere do de
    todas elas. `None`/False preserva byte a byte o comportamento
    anterior.

    [Fontes] `so_imagem` é FATO do orquestrador: o candidato vem de uma
    fonte SÓ IMAGEM (config.FONTES_SO_IMAGEM — regra do dono, 12/12/2026).
    O texto dela nunca entra no post (nem evolução, nem sincronização, nem
    renascimento): a decisão é IGNORAR, e só a imagem segue a política de
    mídia, com a trava de composição de [24423]. Ciclo morto não muda
    (edição → IGNORAR; mensagem nova → PUBLICAR, que o portão de criação
    da publicação barra). False preserva byte a byte o comportamento
    anterior.

    [ML lista] `cupom_com_destino` é FATO do orquestrador: o candidato é
    CUPOM e DECLARA destino (a lista de cada cupom). Só age com `so_imagem`
    — a ÚNICA exceção à fonte só imagem (decisão do dono, 14/12/2026: "se
    tiver lista, eu preciso do link da lista"): cupom com destino sobre post
    que NÃO exibe destino, sem perder o que o post exibe → DESTINO_PREVALECE,
    a mesma regra de qualquer fonte. False preserva byte a byte o
    comportamento anterior.

    [Caso 47696] `muda_natureza` é FATO do orquestrador: o candidato é
    PRODUTO e o post é da linha de cupons. A política troca a imagem pela
    do produto (TROCA/natureza) quando o texto dele entra (EVOLUIR,
    SINCRONIZAR); no descarte, nenhuma imagem dele entra no post de cupom
    (PRESERVA/natureza). False preserva byte a byte o comportamento
    anterior."""
    if not estado:
        return Decisao(PUBLICAR, "SEM_ESTADO")

    na_janela   = viva(estado.get("janela_fim", 0) or 0, agora)
    lider_atual = estado.get("lider", "") or ""
    edit_count  = estado.get("edit_count", 0) or 0
    texto_atual = estado.get("texto", "") or ""
    ts_anterior = estado.get("ts", 0) or 0
    score_atual = estado["score"]

    # [FASE 4] Toda comparacao acontece na ESCALA DO POST. Posts
    # anteriores ao deploy (score_versao NULL) estao em v1; o candidato
    # e projetado para v1 antes de comparar. Nunca cruzamos escalas.
    versao_post = estado.get("score_versao") or V_LEGADO
    score_cmp = score_na_escala(score, norm.chat, norm.tem_midia,
                                versao_post)

    # [E5.0] FATO de presença de mídia candidata. `None` ⇒ derivado dos
    # bytes, exatamente como antes desta frente. Fornecido ⇒ o
    # orquestrador sabe que há mídia no Telegram mas ainda NÃO
    # materializou os bytes. É o ÚNICO ponto onde a origem do fato
    # muda; as duas leituras abaixo consomem daqui.
    fato_midia = (bool(montada.imagem) if midia_candidata is None
                  else bool(midia_candidata))

    # ══ [FASE 2] POLÍTICA DE MÍDIA ══
    # Calculada UMA vez, no topo, e anexada a toda Decisao que sair
    # daqui. É independente de score, texto, líder, edit_count e
    # janela — só olha a classe da imagem publicada contra a nova.
    # [E4.0] As duas chaves entram como fatos. A chave do candidato vem
    # da ingestão (norm.midia_key); a aceita vem do orquestrador. Vazio
    # em qualquer lado ⇒ a política decide sozinha, como antes.
    trocar_midia, motivo_midia = politica_midia(
        fato_midia, norm.chat, estado, is_edit,
        chave_nova=getattr(norm, "midia_key", "") or "",
        chave_aceita=midia_key_aceita or "",
        msg_novo=norm.msg_id, muda_natureza=muda_natureza)

    def _com_midia(d: Decisao) -> Decisao:
        """Anexa a decisão de mídia e faz a política GOVERNAR os
        caminhos de escrita de imagem. Sob PRESERVA, nem edit_message
        (file=) nem o fallback de substituição podem entrar."""
        troca, motivo = trocar_midia, motivo_midia
        conteudo = d.acao in (EVOLUIR, SINCRONIZAR)
        if (muda_natureza and conteudo and not troca
                and motivo != PRESERVA_MIDIA_IGUAL
                and estado.get("midia_chat", DESCONHECIDA) != SEM_MIDIA):
            # [Caso 47696] O post tem uma imagem que não é a do produto e
            # a dele não vem (sem imagem, ou o download falhou no Portão
            # A): o texto NÃO vira produto sozinho — nunca texto de
            # produto sobre a imagem do cupom, em canal nenhum.
            d = Decisao(IGNORAR, "NATUREZA_SEM_IMAGEM", na_janela=d.na_janela,
                        score_atual=d.score_atual)
            conteudo = False
        if muda_natureza and troca and not conteudo:
            # [Caso 47696] O texto do produto não entra: a imagem dele
            # também não — o post de cupom nunca fica com ela.
            troca, motivo = False, PRESERVA_NATUREZA
        d.trocar_midia = troca
        d.motivo_midia = motivo
        d.muda_natureza = muda_natureza
        d.permite_substituir = d.permite_substituir and troca
        # [Caso 47696] A troca de natureza é ATÔMICA também na
        # sincronização: o texto do produto só sai junto com a imagem dele
        # (a edição sem a imagem não acontece). Na evolução, já era.
        d.exigir_imagem = troca and (
            d.exigir_imagem or (conteudo and motivo == TROCA_NATUREZA))
        return d

    # ══ VIDA DA OFERTA — a autoridade é vida_oferta.viva() ══
    # Fora da vida do ciclo: estado FINAL, congelado — nada mais evolui
    # (nem score, nem imagem, nem cupom). O valor mora no dono, não aqui.
    # Mensagem NOVA que casa em ciclo morto nasce como CICLO NOVO
    # (Frente 0 §6 / Fase 3: fora da vida não há veto — há renascimento
    # por novo envio). Edição não cria ciclo: mantém o veto.
    #
    # [FASE 2] Ciclo morto NÃO recebe upgrade de mídia: a Doutrina diz
    # "estado FINAL, congelado — nem score, nem imagem". Estas duas
    # saídas são as ÚNICAS que não passam por _com_midia(), e é
    # deliberado: trocar_midia fica False.
    if not na_janela:
        if is_edit:
            return Decisao(IGNORAR, "JANELA_ENCERRADA",
                           na_janela=na_janela, score_atual=score_atual)
        return Decisao(PUBLICAR, "JANELA_ENCERRADA_NOVO_CICLO",
                       na_janela=na_janela, score_atual=score_atual)

    # ══ FONTE SÓ IMAGEM — regra do dono (12/12/2026) ══
    # O TEXTO dela nunca entra no post: nem evolução, nem sincronização,
    # nem renascimento. A IMAGEM segue a política, com a mesma trava de
    # composição de [24423]: quem não representa o que o post exibe não
    # fala pela mídia dele. Ciclo morto saiu acima, congelado.
    if so_imagem:
        if composicao in ("REDUZ", "PARCIAL") or retencao:
            trocar_midia, motivo_midia = False, PRESERVA_COMPOSICAO
        # [ML lista] A ÚNICA exceção (dono, 14/12/2026): a LISTA de cupom
        # que o post ainda não exibe — a mesma regra DESTINO > MECANISMO da
        # DECISÃO 0 abaixo, nas mesmas travas (composição, teto). Caso real
        # 14/12 18:00: o post 47326 seguiu com o `/sec/` enquanto as listas
        # do Samuel 133298 já estavam convertidas. Renascimento,
        # sincronização, evolução por score: nunca, como antes.
        if (cupom_com_destino and destino_candidato and destino_post is False
                and composicao not in ("REDUZ", "PARCIAL")):
            # fora do teto de edições, como a DECISÃO 0 (dono, 15/12/2026)
            return _com_midia(Decisao(
                EVOLUIR, "DESTINO_PREVALECE", novo_score=score,
                exigir_imagem=fato_midia, permite_substituir=True,
                na_janela=na_janela, score_atual=score_atual))
        return _com_midia(Decisao(IGNORAR, "FONTE_SO_IMAGEM",
                                  na_janela=na_janela,
                                  score_atual=score_atual))

    # ══ RENASCIMENTO — regra de negócio F-R (#1) ══
    # Ciclo vivo + sinal explícito de retorno ("voltou", "restock"...):
    # a oferta voltou a ficar disponível → publica post NOVO (novo ciclo),
    # sem evoluir o atual. Fica ACIMA da evolução: o teto (§5) não o afeta.
    # Cupom novo SOZINHO não dispara (regra #2): sem sinal de retorno, segue
    # para o ramo de cupom abaixo. Frequência (1 por identidade/janela) é do
    # throttle da dedup — esta camada é pura e só reconhece o evento.
    # Só em mensagem NOVA (not is_edit): edição é sincronização (F‑S), não retorno.
    #
    # [FASE 2] RENASCER cria post NOVO: a mídia dele é a da própria
    # mensagem, não uma troca no post antigo. trocar_midia fica False.
    if not is_edit and eh_reativacao(norm.texto_limpo):
        return Decisao(RENASCER, "RENASCIMENTO",
                       na_janela=na_janela, score_atual=score_atual)

    # ══ MESMA FONTE REPOSTOU — regra do dono (23/11) ══
    # A fonte não duplica a própria oferta: quando o MESMO grupo manda de
    # NOVO o mesmo produto (mensagem nova, não edição) com o post vivo, é
    # um momento novo da oferta — o preço caiu, subiu ou bugou, ou a
    # própria fonte reforçou ("liberou", "ainda tem"). Sai como post NOVO,
    # pelo mesmo caminho do renascimento (convergência, família unida, o
    # post antigo fica no canal como histórico). Medido no corpus
    # 01/10–21/11: 34 reenvios assim; 14 com preço novo, 6 reforços.
    #
    # Sem regra de preço (o centavo muda de grupo para grupo): a única
    # guarda é "nada mudou", e ela é da FONTE contra ELA MESMA — o fato
    # `mesma_fonte` só vem verdadeiro quando o texto novo difere (impressao)
    # de toda mensagem anterior dessa fonte no post (no corpus, ~1 em 5
    # reenvios é cópia exata). Comparar com o texto NO AR não serve: no ar
    # pode estar outra fonte (a cadeira do Samuel, 05/10, sob o texto da
    # fumotom).
    #
    # Só com a composição IGUAL (o mesmo produto, nada a mais nem a
    # menos): lista que cresce ou encolhe segue as regras de composição
    # abaixo. Outra fonte não entra aqui. Edição não entra: é
    # sincronização (líder) ou candidata.
    if not is_edit and mesma_fonte and composicao == "IGUAL":
        return Decisao(RENASCER, "MESMA_FONTE_REPOSTOU",
                       na_janela=na_janela, score_atual=score_atual)

    # ══ SINCRONIZAÇÃO — regra de negócio F-S ══
    # Edição vinda do LÍDER (dono do conteúdo no ar) → espelha o conteúdo
    # completo no post, SEM consumir edit_count e SEM limite de vezes no
    # ciclo. Não é disputa por score (isso é evolução, entre candidatos):
    # é o espelho do vencedor editando a própria mensagem. Só edição
    # (is_edit); mensagem nova segue para evolução abaixo. Se a edição mudou
    # a identidade a ponto de não casar, o overlap nem trouxe este post →
    # vira post novo pelo fluxo normal (regra #6), não aqui.
    #
    # [FASE 2] A sincronização espelha o TEXTO do líder — a imagem
    # continua governada pela política. Um líder de mídia ruim editando
    # a própria mensagem NÃO rebaixa mais a imagem boa publicada.
    #
    # [E4.0] `texto_igual` é comparação EXATA contra o texto publicado.
    # NÃO usa _alma/_sim: aquilo é similaridade semântica de dedup e
    # normaliza preço (R$ → VALOR), então suprimiria uma queda de preço
    # legítima. Guarda de I/O exige igualdade byte a byte.
    #
    # [Live/24262] Líder é a MENSAGEM cujo texto está no ar, não o canal:
    # outra mensagem do mesmo canal que só foi vinculada ao post (casou
    # a família e foi ignorada) NÃO o espelha ao ser editada — ela segue
    # como candidata (composição/score). `lider_msg` None = post legado:
    # regra antiga, por chat.
    lider_msg = estado.get("lider_msg")
    if (is_edit and lider_atual and norm.chat == lider_atual
            and (lider_msg is None or norm.msg_id == lider_msg)):
        return _com_midia(Decisao(SINCRONIZAR, "SINCRONIZACAO",
                                  na_janela=na_janela,
                                  score_atual=score_atual,
                                  texto_igual=(montada.texto == texto_atual)))

    # ══ TETO DE EVOLUÇÃO — Doutrina Frente 0 §5 ══
    # O teto trava SOMENTE o ramo de evolução; NÃO encerra a família.
    # A família só termina na fronteira do histórico (janela_fim <= agora),
    # já tratada acima (JANELA_ENCERRADA). Reativação, sincronização e
    # renascimento, quando existirem, entram ACIMA deste ponto e não são
    # afetados pelo teto. Por isso a verificação vive DENTRO de cada saída
    # de evolução — nunca como um portão acima de todas elas.
    #
    # [FASE 2] O teto é orçamento de EVOLUÇÃO TEXTUAL. Upgrade de mídia
    # não o consome e não é bloqueado por ele: as saídas de
    # EVOLUCAO_LIMITE_ATINGIDO passam por _com_midia() e podem sair com
    # trocar_midia=True.
    tem_orcamento = edit_count < _MAX_EDITS

    # ── DECISÃO 0: DESTINO > MECANISMO ─────────────────────────────
    # Semântica, não pontuação. Na mesma família, a versão que DECLARA
    # destino (a lista) prevalece sobre a que só traz o mecanismo
    # (`/sec/`, código solto) — nas duas ordens de chegada:
    #   · o destino chega depois  → EVOLUI, mesmo com score menor;
    #   · o mecanismo chega depois → não substitui, mesmo com score maior.
    # O score não é tocado. Entre dois candidatos do mesmo lado (dois
    # com destino, ou dois sem), segue valendo a regra de score abaixo.
    #
    # Fatos entregues pelo orquestrador; `None` em qualquer um deles
    # preserva byte a byte o comportamento anterior (mesmo idioma de
    # `midia_candidata`).
    #
    # [Frente 8b] Outra fonte NUNCA faz produto/cupom/destino exibido
    # sumir: um candidato que REDUZ ou é PARCIAL em relação ao que o
    # post exibe não pode substituir o texto — nem por destino, nem por
    # score. (A edição do LÍDER já saiu acima, em SINCRONIZAR: a fonte
    # retirar o próprio produto é legítimo e não passa por aqui.)
    perde_identidade = composicao in ("REDUZ", "PARCIAL")
    if perde_identidade or retencao:
        # [24423] ...e não troca a IMAGEM: quem não representa o que o post
        # exibe não fala por ele, nem no texto nem na mídia (a foto do
        # Samuel 118773, PARCIAL, subiu no post do Promotom 110373 por
        # TROCA/post_sem_midia). Toda saída daqui para baixo passa por
        # _com_midia, que rebaixa também permite_substituir/exigir_imagem.
        # SINCRONIZAR (líder), RENASCER e ciclo morto saíram acima:
        # intocados. A política (politica_midia) segue intocada.
        trocar_midia, motivo_midia = False, PRESERVA_COMPOSICAO
    if destino_candidato is not None and destino_post is not None:
        if destino_candidato and not destino_post:
            if perde_identidade:
                return _com_midia(Decisao(IGNORAR, "COMPOSICAO_PERDERIA_IDENTIDADE",
                                          na_janela=na_janela,
                                          score_atual=score_atual))
            # [ML lista] FORA do teto de edições (decisão do dono, 15/12/2026:
            # "se tiver lista, eu preciso do link da lista"): enquanto o post
            # vive, a lista que ele ainda não exibe sempre entra. Não há vaivém:
            # depois dela o post exibe destino, e o mecanismo não a substitui
            # (abaixo). Medido 08–15/12: o teto barrou 2 evoluções, nenhuma de
            # lista. Score e composição seguem com o teto.
            return _com_midia(Decisao(
                EVOLUIR, "DESTINO_PREVALECE", novo_score=score,
                exigir_imagem=fato_midia, permite_substituir=True,
                na_janela=na_janela, score_atual=score_atual))
        if destino_post and not destino_candidato:
            return _com_midia(Decisao(IGNORAR, "MECANISMO_NAO_SUBSTITUI_DESTINO",
                                      na_janela=na_janela,
                                      score_atual=score_atual))

    # ── DECISÃO 0b: COMPOSIÇÃO ─────────────────────────────────────
    # [Frente 8b] Score é autoridade de TEXTO entre conteúdos que
    # representam a MESMA composição — e só entre eles.
    #   · AMPLIA: o candidato continua exibindo toda a ESTRUTURA do
    #     post e traz estrutura nova real (lista/container, código novo
    #     junto dos antigos; em lista o código é atributo, 7B). A oferta cresce mesmo com score menor: descartar
    #     o candidato jogaria produtos reais para a memória. O score
    #     gravado é o do texto que vai ao ar (post_estado.score descreve
    #     o texto publicado). Teto de edições respeitado.
    #   · REDUZ / PARCIAL: substituir apagaria identidade exibida → não
    #     evolui, qualquer que seja o score.
    #   · IGUAL / None: regras de score abaixo, intocadas (F5).
    # F5 continua valendo: o que ela barrou — texto de score menor que
    # vencia só por trazer um código novo SEM conter o post — é PARCIAL
    # aqui e não vence. O que muda é só o caso AMPLIA (cobre e cresce).
    if composicao == "AMPLIA":
        if not tem_orcamento:
            return _com_midia(Decisao(IGNORAR, "EVOLUCAO_LIMITE_ATINGIDO",
                                      na_janela=na_janela,
                                      score_atual=score_atual))
        return _com_midia(Decisao(
            EVOLUIR, "COMPOSICAO_AMPLIADA", novo_score=score,
            exigir_imagem=fato_midia, permite_substituir=True,
            na_janela=na_janela, score_atual=score_atual))
    if perde_identidade:
        return _com_midia(Decisao(IGNORAR, "COMPOSICAO_PERDERIA_IDENTIDADE",
                                  na_janela=na_janela, score_atual=score_atual))

    # ── DECISÃO 1: score MAIOR → evolui (edita; fallback substitui) ──
    if score_cmp > score_atual:
        if not tem_orcamento:
            return _com_midia(Decisao(IGNORAR, "EVOLUCAO_LIMITE_ATINGIDO",
                                      na_janela=na_janela,
                                      score_atual=score_atual))
        return _com_midia(Decisao(
            EVOLUIR, "EVOLUI", novo_score=score,
            exigir_imagem=fato_midia, permite_substituir=True,
            na_janela=na_janela, score_atual=score_atual))

    # ── DECISÃO 2: score IGUAL ──
    # [FASE 2] O ramo TROCA_IMG_BOA foi REMOVIDO daqui. Ele era um
    # EVOLUIR — e evolução grava o texto novo, então trocar a imagem
    # sobrescrevia o texto vencedor por um texto que não venceu.
    # A troca virou TROCA/upgrade na política de mídia: acontece via
    # IGNORAR + trocar_midia=True, sem tocar texto/score/líder/orçamento
    # IGNORAR + trocar_midia=True, sem tocar texto/score/líder/orçamento.
    # e sem janela temporal de reenvio.
    if score_cmp == score_atual:
        delta = int(agora - ts_anterior)

        from utils.textos import _alma, _sim
        sim_v = _sim(_alma(montada.texto), _alma(texto_atual))
        if sim_v > 0.85:
            # DUP_SILENCIOSO ignora o TEXTO — mas a mídia segue
            # governada pela política: uma imagem boa chegando num
            # texto duplicado ainda pode fazer upgrade.
            return _com_midia(Decisao(IGNORAR, "DUP_SILENCIOSO",
                                      na_janela=na_janela,
                                      score_atual=score_atual,
                                      sim=sim_v, delta=delta))

    # ── DECISÃO 3: resto → ignora ──
    return _com_midia(Decisao(IGNORAR, "SCORE_NAO_EVOLUI",
                              na_janela=na_janela, score_atual=score_atual))
              


_URL = re.compile(r"https?://\S+")


def impressao(texto: str) -> str:
    """O CONTEÚDO de um texto para dizer se "nada mudou": só letras e
    números, sem caixa — sem links (o encurtado muda a cada envio),
    emojis, pontuação e espaços. Diferente de _alma/_sim, o número FICA:
    "R$ 80" ≠ "R$ 76", "R$ 0" ≠ "R$ 0,01"; "PlayStation 5" = "PlayStation®5"."""
    return "".join(c for c in _URL.sub(" ", texto or "").casefold() if c.isalnum())
