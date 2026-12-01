"""
Mutações da lista própria do Mercado Livre — relatório reproduzível.

Cada mutação SABOTA uma garantia do código (lista_propria, lista_origem,
cliente_listas, links, núcleo) e roda tests/test_ml_lista_propria.py.
A mutação tem de MORRER (o teste falha). Uma mutação VIVA é uma garantia
que nenhum teste protege.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode
(uma mutação do mesmo tamanho, gravada no mesmo segundo, faria o Python
reaproveitar o .pyc da versão errada).

Não faz parte de scripts/testes.sh (leva minutos). Uso:

    python tests/mutacoes_ml_lista_propria.py

Saída 0 = base verde e todas mortas; 1 = alguma viva ou âncora que não
existe mais; 2 = base vermelha (sem mutação os testes já falham — nada
do relatório valeria).
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import FALHA, PASSA, executar  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LP = "plataformas/mercadolivre/lista_propria.py"
LO = "plataformas/mercadolivre/lista_origem.py"
CL = "plataformas/mercadolivre/cliente_listas.py"
AF = "plataformas/mercadolivre/afiliacao.py"
LK = "plataformas/mercadolivre/links.py"
NL = "pipeline/normalizacao_links.py"
NZ = "pipeline/normalizacao.py"
DB = "database_lista_ml.py"
TR = "transitorio.py"
RJ = "pipeline/reinjecao.py"
OP = "pipeline/orchestrator_pipeline.py"

# (arquivo, trecho original, sabotagem, garantia que cai)
MUTACOES = [
    # a NOSSA lista tem de ser PÚBLICA (produção, 27/11/2026)
    (LP, '            if not reg.get("publica"):', "            if False:",
     "nunca torna pública (o defeito de 27/11)"),
    (LP, "                if not await _tornar_publica(origem, lista, credencial, geracao, validar,\n"
         "                                             recem=bool(pre.aceitos)):\n"
         "                    return AUSENTE",
         "                await _tornar_publica(origem, lista, credencial, geracao, validar,\n"
         "                                      recem=bool(pre.aceitos))",
     "segue (compartilha e publica) mesmo sem ficar pública"),
    (LP, "    if not banco.db_lista_marcar_publica(origem, lista):\n        log_nrm.warning(\"🛒 ML lista própria: tornada pública",
         "    if False:\n        log_nrm.warning(\"🛒 ML lista própria: tornada pública",
     "o fato nunca é registrado (PUT a cada passagem)"),
    (LP, "        if not banco.db_lista_marcar_publica(origem, lista):\n            log_nrm.warning(\"🛒 ML lista própria: já é pública",
         "        if False:\n            log_nrm.warning(\"🛒 ML lista própria: já é pública",
     "já pública e o fato não é registrado"),
    (LP, "        if validar:\n            log_nrm.info(f\"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou \"",
         "        if False:\n            log_nrm.info(f\"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | a nossa lista não ficou \"",
     "validar cala a lista que não ficou pública"),
    (CL, '    corpo = {"type": "affiliate", "site_id": _SITE, "privacy": valor}',
         '    corpo = {"type": "affiliate", "site_id": _SITE, "privacy": "private"}',
     "PUT pede privada"),
    (CL, '_SITE = "MLB"', '_SITE = "MLA"', "site errado no PUT"),
    (CL, '    if dados.get("error"):\n        raise ListaNaoPublica', '    if False:\n        raise ListaNaoPublica',
     "resposta com error tratada como pública"),
    (CL, '    if not _RE_UUID.match(str(lista_id or "")):\n        raise ErroListas("tornar pública',
         '    if False:\n        raise ErroListas("tornar pública', "PUT com id que não é de lista"),
    (DB, "            publica = 1 if (antigo and antigo[1] == str(lista) and antigo[2]) else 0",
         "            publica = 0", "gravar apaga o fato (PUT de novo e desfaz o dono)"),
    (LP, "        if desabilitada:\n            raise cliente_listas.ListaNaoPublica(",
         "        if False:\n            raise cliente_listas.ListaNaoPublica(",
     "tenta o PUT com a opção pública desabilitada"),
    (LP, '        await cliente_listas.tornar_publica(lista, credencial, geracao, valor=valor)',
         '        await cliente_listas.tornar_publica(lista, credencial, geracao)',
     "ignora o value declarado pelo servidor"),
    (CL, '        raise ListaNaoPublica(f"o Mercado Livre recusou — {texto_do_componente(dados)}")',
         '        raise ListaNaoPublica("o Mercado Livre recusou")', "joga fora a mensagem do servidor"),
    (CL, '            if isinstance(op, dict) and str(op.get("value") or "").lower() == "public":',
         '            if isinstance(op, dict) and str(op.get("value") or "") == "public":',
     "não reconhece o value PUBLIC do servidor"),
    (LP, "    if det is not None and cliente_listas.ja_publica(det):",
         "    if False:", "pede de novo o que o dono já tornou público"),
    (CL, '    if isinstance(lista, dict) and str(lista.get("privacy") or "").strip():',
         '    if False:', "não lê list.privacy"),
    (CL, '        return str(lista.get("privacy")).strip().lower() == "public"',
         '        return True', "privacy PRIVATE tratada como pública"),
    (CL, '        return str(lista.get("privacy")).strip().lower() == "public"',
         '        return str(lista.get("privacy")).strip() == "public"', "PUBLIC maiúsculo não reconhecido"),
    (CL, '        return str(lista.get("privacy")).strip().lower() == "public"',
         '        return any(str(c.get("value") or "").strip().lower() == "public"\n'
         '                   for c in _componentes(detalhes or {}, ("PRIVACY",)))',
     "o menu vence list.privacy"),
    (CL, '    if str(valor or "").lower() != "public":\n        raise ErroListas',
         '    if False:\n        raise ErroListas', "PUT com valor que não é público"),
    (DB, "            publica = 1 if (antigo and antigo[1] == str(lista) and antigo[2]) else 0",
         "            publica = 1 if (antigo and antigo[2]) else 0", "outra lista herda o fato"),
    (DB, "\" WHERE origem=? AND lista=? AND lista<>''\",",
         "\" WHERE origem=? AND ?<>'' AND lista<>''\",", "marca o fato em outra lista"),
    # lista de UM produto → link do produto (produção, 27/11)
    (LP, "        if len(lida.itens) == 1:\n            return await _produto_unico(",
         "        if False:\n            return await _produto_unico(", "lista de 1 produto tenta virar lista"),
    (LP, "    if not isinstance(res, Afiliacao):\n        if validar:\n            log_nrm.info(f\"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | lista de 1 produto",
         "    if False:\n        if validar:\n            log_nrm.info(f\"🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | lista de 1 produto",
     "produto que não converteu passa adiante"),
    (AF, "    if links.lista_de(url) is not None:\n        return AUSENTE\n    return await afilia(url, sessao_http)",
         "    return await afilia(url, sessao_http)", "conversor do produto volta ao ramo da lista"),
    (LP, "        if det is None:\n            raise cliente_listas.ListaNaoPublica(",
         "        if False:\n            raise cliente_listas.ListaNaoPublica(", "PUT às cegas sem detalhes"),
    (LP, "        if valor is None:\n            raise cliente_listas.ListaNaoPublica(",
         "        if False:\n            raise cliente_listas.ListaNaoPublica(", "PUT sem a opção declarada"),
    (LP, '        falha = ("a nossa lista não existe mais no Mercado Livre (HTTP 404)" if exc.status == 404',
         '        falha = ("a nossa lista não existe mais no Mercado Livre (HTTP 404)" if False',
     "404 não diz que a lista sumiu"),
    (LP, "                confirmados = set(reg[\"itens\"])\n"
         "                antes = [i for i in lida.itens if i.item_id not in confirmados]",
         "                confirmados = set(reg[\"itens\"])\n"
         "                antes = []", "pede pública antes de incluir (trava lista de vários produtos)"),
    (LP, "                    if len(efetivos) == 1 and not pre.pendentes:", "                    if False:",
     "lista efetiva de 1 produto tenta ser pública"),
    (LP, "                        if not anunciado or anunciado.item_id != unico.item_id:",
         "                        if False:", "publica outro produto quando o anunciado foi recusado"),
    (LP, "                        if not anunciado or anunciado.item_id != unico.item_id:",
         "                        if anunciado and anunciado.item_id != unico.item_id:",
     "lista encolhida por recusas vira produto sem a mensagem dizer qual"),
    # lista apagada pelo dono no app (produção, 27/11)
    (LP, "                reg = await _recriar_se_sumiu(origem, reg, lida, anunciado, credencial, geracao)",
         "                pass", "presa à lista apagada para sempre"),
    (LP, "            if exc.status != 404:\n                return False",
         "            if False:\n                return False", "qualquer erro conta como lista apagada"),
    (LP, "    for tentativa in (1, 2):", "    for tentativa in (1,):", "um 404 solto apaga o registro"),
    (LP, '    if reg.get("nova") or not await _sumiu(reg["lista"], credencial, geracao):',
         '    if not await _sumiu(reg["lista"], credencial, geracao):', "confere a lista recém-criada"),
    (LP, "            if reg.get(\"publica\") and not reg.get(\"nova\"):\n                try:",
         "            if False:\n                try:", "lista pública apagada prende a origem"),
    (DB, "\"DELETE FROM ml_lista_propria WHERE origem=? AND lista=? AND lista<>''\",",
         "\"DELETE FROM ml_lista_propria WHERE origem=? AND ?<>'' AND lista<>''\",",
     "esquecer apaga registro de outra lista"),
    (LP, "                    if pre.aceitos:\n                        reg = dict(reg, itens=",
         "                    if False:\n                        reg = dict(reg, itens=",
     "aceitos antes de pública não são gravados (reenvio)"),
    # identidade
    (LP, "    if anunciado:\n        canonica, ident = links.sanitizar(anunciado.url)",
         "    if False:\n        canonica, ident = links.sanitizar(anunciado.url)",
     "identidade nunca é o produto"),
    (LO, '        if f" {titulo} " in alvo:', "        if titulo.split()[0] in alvo:",
     "casamento de título frouxo"),
    (LP, '        marca = lista_origem.oferta_individual(texto) or ""', '        marca = ""',
     "oferta não reconhecida vira a lista"),
    (LO, "    base = \" \".join(p for p in base.split() if not p.isdigit() and not any(c.isdigit() for c in p))",
         "    base = base", "marca da oferta muda com o preço"),
    (LO, "    if len(precos(texto)) != 1:", "    if not precos(texto):",
     "mensagem com vários preços vira oferta"),
    (LK, '            chave += f":oferta:{oferta}"', "            pass",
     "identidade ignora a marca da oferta"),
    (NL, 'afiliada = await com_texto(url, sessao, texto or "")',
         'afiliada = await com_texto(url, sessao, "")', "núcleo não repassa o texto"),
    (NZ, "        converter, bruta.msg_id, texto_limpo)", "        converter, bruta.msg_id)",
     "normalizar não passa o texto"),
    # conta e segurança
    (CL, '"wishlist/elements/add", credencial', '"wishlist/elements/override", credencial',
     "usa override (tiraria o item de outras listas)"),
    (LP, "    if par is None or not tag or par[0].lower() != tag or par[1] != lista_id:",
         "    if par is None:", "prova aceita link de outro perfil"),
    (LP, "    if not tag or perfil.lower() == tag.lower():", "    if not tag:",
     "espelha a própria lista"),
    (AF, "            and lista_propria.ativo()):", "            ):", "ignora a chave"),
    (LP, '    if modo() == "validar":', "    if False:", "validar publica"),
    (CL, "            if not tentou_pagina:", "            if False:", "sem token da página no 403"),
    (CL, "            raise ErroListas(f\"HTTP {status}\", status)\n        if not 200",
         "            _falhou('x'); raise ErroListas(f\"HTTP {status}\", status)\n        if not 200",
     "4xx abre o disjuntor"),
    # leitura
    (LO, "            log_nrm.warning(f\"🛒 ML lista: página {pagina} falhou ({type(exc).__name__})\")\n            return None",
         "            continue", "página seguinte que cai é ignorada"),
    # reserva e persistência
    (LP, "    async with _lock(origem):", "    if True:", "sem lock"),
    (LP, "    if not banco.db_lista_reservar(origem):", "    if False:", "cria sem reserva"),
    (LP, "        medicao_desempenho.motivo(\"lista_banco\")\n        log_nrm.error(\"🛒 ML lista própria: banco indisponível → não cria\")\n        return None",
         "        reg = None", "cria sem saber do banco"),
    (LP, '    if not await _gravar(origem, nossa, "", [primeiro.item_id]):', "    if False:",
     "publica com o id não gravado"),
    (LP, "        _PENDENTES[origem] = nossa\n", "", "esquece o id criado"),
    (LP, "        if _definitiva(exc):", "        if True:", "criação ambígua libera a reserva"),
    (LP, '    return cliente_listas.recusa_definitiva(getattr(exc, "status", 0))',
         "    return False", "recusa definitiva mantém a reserva"),
    (LP, '    return cliente_listas.recusa_definitiva(getattr(exc, "status", 0))',
         '    return 400 <= getattr(exc, "status", 0) < 500', "429 na criação libera a reserva"),
    (LP, "            link = await cliente_listas.link(adotar, credencial, geracao)",
         '            link = ""', "adota sem o servidor confirmar"),
    (DB, "\"UPDATE ml_lista_propria SET lista=?, ts_sync=? WHERE origem=? AND lista=''\"",
         "\"UPDATE ml_lista_propria SET lista=?, ts_sync=? WHERE origem=?\"",
     "adoção sobrescreve lista existente"),
    # cópia completa
    (LP, "    primeiro = anunciado or lida.itens[0]", "    primeiro = lida.itens[0]",
     "cria sem o item anunciado"),
    (LP, "    for codigo in _liberar_pedido().get(origem, ()):", "    for codigo in ():",
     "ML_LISTA_LIBERAR ignorado (o dono não destrava)"),
    (LP, "        if desfecho == \"liberada\":", "        if desfecho in (\"liberada\", \"consumida\"):",
     "autorização consumida libera de novo"),
    (DB, "                except sqlite3.IntegrityError:\n                    db.execute(\"ROLLBACK\")\n                    return \"consumida\"",
         "                except sqlite3.IntegrityError:\n                    pass",
     "liberação não é de uso único no banco"),
    (DB, "                if row is None:\n                    db.execute(\"ROLLBACK\")\n                    return \"sem_reserva\"",
         "                if False:\n                    pass",
     "autorização gasta sem reserva pendente"),
    (LP, "                faltam = [i for i in lida.itens\n"
         "                          if i.item_id not in vistos and i.item_id not in tentados]",
         "                faltam = [i for i in lida.itens\n"
         "                          if i.item_id not in tentados]", "inclui de novo o que já está"),
    (LP, "                    vistos = await _ler_vistos(tag, lista, sessao_http, esperar=aguardar)",
         "                    vistos = (vistos or set()) | set(aguardar)",
     "aceito pela API conta como confirmado"),
    (LP, "            log_nrm.warning(\"🛒 ML lista própria: lista pública ilegível → não publica\")\n            medicao_desempenho.motivo(\"lista_ilegivel\")\n            return AUSENTE",
         "            vistos = set(reg[\"itens\"])",
     "lista ilegível publica pelo banco"),
    (LP, "        if nao_confirmados:", "        if False:", "publica cópia não confirmada"),
    (LP, "        if anunciado and anunciado.item_id not in vistos:", "        if False:",
     "publica sem o item anunciado visto"),
    (LP, "_CONFIRMA_TENTATIVAS = 3", "_CONFIRMA_TENTATIVAS = 1", "não relê com o atraso do ML"),
    # teto de leitura (origem inteira ou nada)
    (LP, "        if not lida.integral:", "        if False:", "copia origem lida pela metade"),
    (LO, "        alem_do_teto=max(0, total - teto) if total is not None else 0,",
         "        alem_do_teto=0,", "páginas além do teto não marcam truncada"),
    # SEM mutação de `cortados`: é EQUIVALENTE para a integridade — com o
    # total conhecido, ou ele cabe no teto (nada a cortar) ou passa dele
    # (alem_do_teto já marca); sem total, a lista já não é integral.
    (LO, "        faltaram=(max(0, min(total, teto) - (len(itens) + ilegiveis))\n                  if total is not None else 0),",
         "        faltaram=0,", "declarado e não exibido passa"),
    (LO, "        if not _RE_ITEM.match(item_id) or links.cenario_de(url) != links.CENARIO_PRODUTO:\n            ilegiveis += 1",
         "        if not _RE_ITEM.match(item_id) or links.cenario_de(url) != links.CENARIO_PRODUTO:\n            pass",
     "item ilegível some calado"),
    (LP, "        elif not nossa.integral:",
         "        elif not nossa.contagem_confiavel:", "nossa lista lida pela metade prova"),
    (LP, "        elif not nossa.integral:",
         "        elif nossa.truncada or not nossa.contagem_confiavel:",
     "nossa lista prova sem ser integral (brecha do 13ce5f4)"),
    (LP, "        elif not nossa.integral:", "        elif False:", "nossa lista nunca é conferida"),
    (LP, "        elif not nossa.integral:",
         "        elif nossa.truncada or nossa.faltaram > 0 or nossa.ilegiveis > 0:",
     "nossa lista sem contagem confiável prova (total ausente, repetido, excedente)"),
    (LP, "        if nossa is None:\n            vistos, motivo = None, \"não abriu\"",
         "        if nossa is None:\n            motivo = \"não abriu\"",
     "leitura que falha mantém a anterior"),
    # contagem da origem (revisão do 2db329d)
    (LO, '    total = total_declarado(props.get("totalItems"))\n',
         '    total = total_declarado(props.get("totalItems")) or 0\n', "total ausente vira zero"),
    (LO, "        return valor if valor >= 0 else None", "        return valor", "total negativo aceito"),
    (LO, "    if total is None:\n        total = await _total_pelo_json(lista_id, perfil_real, dono, sessao_http)\n",
         "", "sem a 2ª fonte do total"),
    # SEM mutação de `paginas` para total desconhecido: 1 ou 0 dão o mesmo
    # range(2, …) vazio — só a 1ª página é lida, e a lista não é integral.
    (LO, "        return self.total is not None and self.repetidos == 0 and self.excedentes == 0",
         "        return self.repetidos == 0 and self.excedentes == 0", "total desconhecido conta como confiável"),
    (LO, "        return self.total is not None and self.repetidos == 0 and self.excedentes == 0",
         "        return self.total is not None and self.excedentes == 0", "repetido não bloqueia"),
    (LO, "        return self.total is not None and self.repetidos == 0 and self.excedentes == 0",
         "        return self.total is not None and self.repetidos == 0", "produto a mais não bloqueia"),
    (LO, "            repetidos += 1\n            continue", "            continue", "repetido some calado"),
    (LO, "        faltaram=(max(0, min(total, teto) - (len(itens) + ilegiveis))",
         "        faltaram=(max(0, min(total, teto) - (len(itens) + ilegiveis + repetidos))",
     "repetido conta como produto lido"),
    (LP, "        elif not nossa.integral:\n            vistos, motivo = None, nossa.motivo()",
         "        elif not nossa.integral:\n            motivo = nossa.motivo()",
     "leitura não integral mantém a anterior"),
    (LP, '        efeito = "não se publica" if esperar else "nada incluído nem publicado"',
         '        efeito = "nada incluído nem publicado"',
     "releitura diz \"nada incluído\" com itens já aceitos"),
    (LP, '                log_nrm.info("🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | origem vazia "',
         '                log_nrm.info("🛒 ML lista própria vazia "', "validar sem diagnóstico de origem vazia"),
    (LP, '                log_nrm.info("🛒 ML lista própria [VALIDAÇÃO] INCOMPLETA | origem ilegível "',
         '                log_nrm.info("🛒 ML lista própria ilegível "', "validar sem diagnóstico de origem ilegível"),
    (LP, '    estado = "COMPLETA" if (not faltam_ver and lida.integral) else "INCOMPLETA"',
         '    estado = "COMPLETA" if not faltam_ver else "INCOMPLETA"',
     "relatório diz COMPLETA de origem cortada"),
    (LP, "            if cliente_listas.recusa_definitiva(exc.status):\n                recusados.add(item.item_id)",
         "            if False:\n                recusados.add(item.item_id)",
     "item recusado pelo ML trava a lista"),
    (LP, "            if cliente_listas.recusa_definitiva(exc.status):\n                recusados.add(item.item_id)",
         "            if 400 <= exc.status < 500:\n                recusados.add(item.item_id)",
     "429/408/404 na inclusão viram produto recusado"),
    (LP, "                or not cliente_listas.recusa_definitiva(exc.status):",
         "                or not 400 <= exc.status < 500:", "429 na criação tenta outro nome"),
    (LP, "                if exc.status in cliente_listas.TRANSITORIOS:\n                    parou = True",
         "                if exc.status in cliente_listas.TRANSITORIOS:\n                    pass",
     "segue incluindo depois de um 429"),
    (LP, "                    if pre.pendentes:\n                        pend = sorted(pre.pendentes)",
         "                    if False:\n                        pend = sorted(pre.pendentes)",
     "item pendente: torna pública e reenvia na mesma passagem"),
    (LP, "                tentados = pre.aceitos | pre.recusados | pre.pendentes",
         "                tentados = frozenset()", "reenvia na mesma passagem o que já tentou"),
    (LP, "                aguardar = frozenset(i for i in inc.aceitos if i not in vistos)",
         "                aguardar = agora.aceitos", "aceito antes de pública não é esperado"),
    (CL, "RECUSA_DEFINITIVA = frozenset({400, 409, 410, 422})",
         "RECUSA_DEFINITIVA = frozenset({400, 409, 410, 422, 429})", "429 é recusa definitiva"),
    (CL, "        if status in TRANSITORIOS:\n            # O servidor não processou",
         "        if False:\n            # O servidor não processou", "429 não conta para o disjuntor"),
    (LP, "    confirmados = [i for i in esperados if vistos is not None and i in vistos]",
         "    confirmados = list(esperados)", "validação completa sem ver os itens"),
    (LP, "_PROVA_TENTATIVAS = 2", "_PROVA_TENTATIVAS = 1", "prova sem segunda leitura"),
    # atraso do Mercado Livre (produção, 27–28/11)
    (LP, '_PUBLICA_ESPERAS = _esperas_crescentes(0.5, ajustes.numero("ML_LISTA_PUBLICA_TETO_S", 10))',
         "_PUBLICA_ESPERAS = ()", "desiste da 'pública' atrasada sem esperar (19:16:14)"),
    (LP, "    if recem:\n        det = await _aguardar_publica(lista, det, credencial, geracao)",
         "    if False:\n        det = await _aguardar_publica(lista, det, credencial, geracao)",
     "não espera a 'pública' depois de incluir"),
    (LP, "                                             recem=bool(pre.aceitos)):",
         "                                             recem=True):", "espera a 'pública' sem ter incluído"),
    (LP, "        if not _publica_bloqueada(det):\n            break",
         "        if False:\n            break", "continua esperando depois de liberar"),
    (LP, "    return valor is not None and desabilitada",
         "    return valor is not None", "espera com a 'pública' habilitada"),
    (LP, '_CONFIRMA_ESPERAS = _esperas_crescentes(1, ajustes.numero("ML_LISTA_CONFIRMA_TETO_S", 30))',
         "_CONFIRMA_ESPERAS = (2, 2)", "recém-aceito volta a 3 leituras de 2 s (00:17:06)"),
    (LP, "    esperas = (_CONFIRMA_ESPERAS if esperar\n"
         "               else (_CONFIRMA_ESPERA_S,) * (_CONFIRMA_TENTATIVAS - 1))",
         "    esperas = _CONFIRMA_ESPERAS", "lista que não abre espera 30 s"),
    (LP, '    if vistos is not None and esperar:\n        transitorio.pedir("nao_visto")',
         '    if False:\n        transitorio.pedir("nao_visto")', "não visto não pede reinjeção"),
    (LP, '        if atrasada:\n            transitorio.pedir("publica_desabilitada")',
         '        if False:\n            transitorio.pedir("publica_desabilitada")',
     "'pública' atrasada não pede reinjeção"),
    (LP, "                    parou = True                # o ML pediu para esperar: nada mais agora\n"
         '                    transitorio.pedir("http_transitorio")',
         "                    parou = True                # o ML pediu para esperar: nada mais agora",
     "429 na inclusão não pede reinjeção"),
    (LP, '        elif (falha_status or exc.status) in cliente_listas.TRANSITORIOS:\n'
         '            transitorio.pedir("http_transitorio")',
         '        elif False:\n            transitorio.pedir("http_transitorio")',
     "429 nos detalhes não pede reinjeção"),
    (TR, "        if pedido is not None and pedido.motivo is None and motivo in MOTIVOS:",
         "        if pedido is not None and pedido.motivo is None:",
     "motivo fora da lista fechada pede reinjeção"),
    (RJ, "    if chave in _FEITAS:", "    if False:", "reinjeta a mesma mensagem mais de uma vez"),
    (RJ, '        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=True)',
         '        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=False)',
     "reinjeta como mensagem nova (a idempotência barra)"),
    (RJ, '        await _estado["despachar"](EventoRecuperado(m, via=VIA), is_edit=True)',
         '        await _estado["despachar"](EventoRecuperado(m), is_edit=True)',
     "reinjeção com a via da recuperação"),
    (RJ, '        if m is None or getattr(m, "action", None) is not None:',
         "        if False:", "reinjeta mensagem apagada na fonte"),
    (RJ, '    if _estado["cliente"] is None or g._encerrando:',
         '    if _estado["cliente"] is None:', "reinjeta durante o encerramento"),
    (RJ, "    while len(_FEITAS) > _MAX_LEMBRADAS:", "    while False:", "memória da reinjeção sem limite"),
    (RJ, "        _reinjetar(chave, motivo), context=contextvars.Context())",
         "        _reinjetar(chave, motivo))", "a reinjetada herda o contexto da que falhou"),
    (OP, "        if pedido.motivo:\n            reinjecao.agendar(bruta.chat, msg_id, pedido.motivo)",
         "        reinjecao.agendar(bruta.chat, msg_id, pedido.motivo)",
     "agenda reinjeção sem pedido transitório"),
    (OP, "    pedido = transitorio.abrir()", "    pedido = transitorio.Pedido()",
     "o pedido não chega à plataforma"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    vivas = 0
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_lista_") as tmp:
        _copiar(tmp)
        # BASE: sem mutação, os testes têm de passar. Base vermelha faria
        # TODA mutação "morrer" — e o relatório mentiria.
        base = executar("tests/test_ml_lista_propria.py", tmp, env, 600)
        if base.desfecho != PASSA:
            print(f"BASE VERMELHA ({base.desfecho}) — mutações não rodam: "
                  f"{base.resumo or base.saida[-300:]}")
            return 2
        print(f"BASE VERDE  {base.resumo}\n")
        for arquivo, original, sabotagem, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            if fonte.count(original) != 1:
                print(f"ÂNCORA?  {garantia} — o trecho não existe (ou repete) em {arquivo}")
                contagem["ÂNCORA?"] = contagem.get("ÂNCORA?", 0) + 1
                vivas += 1
                continue
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = executar("tests/test_ml_lista_propria.py", tmp, env, 600)
                rotulo = {FALHA: "MORTA", PASSA: "VIVA!"}.get(e.desfecho, e.desfecho)
                contagem[rotulo] = contagem.get(rotulo, 0) + 1
                vivas += 0 if rotulo == "MORTA" else 1
                print(f"{rotulo:7s}  {garantia:45s} {e.resumo}")
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
    print(f"\nMUTAÇÕES: {len(MUTACOES) - vivas}/{len(MUTACOES)} mortas por falha explícita | "
          f"vivas {contagem.get('VIVA!', 0)} | timeout {contagem.get('TIMEOUT', 0)} | "
          f"erro {contagem.get('ERRO', 0)} | âncora ausente {contagem.get('ÂNCORA?', 0)}")
    return 0 if vivas == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
