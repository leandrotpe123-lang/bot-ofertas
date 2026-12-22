"""
Mutações da PUBLICAÇÃO NOVA SEM DUPLICAR (PR #55, 22/12/2026) — relatório
reproduzível das sabotagens dos comportamentos novos.

Cada sabotagem quebra UMA regra — a identidade fixa do envio
(client.ClienteFoguetao, pipeline.saida), a classificação recusa × incerto,
a resposta aceita sem a mensagem, a última procura no canal (o que ela
exige, a candidata única, o post já registrado), os planos (foto direta,
plano B, só texto), o limite da legenda (caracteres, a ordem da
documentação, o guardado) ou o inventário da ContextVar nova — e roda o
arquivo de teste que a guarda, que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode. Os
testes com o Telethon real precisam dele instalado (requirements-dev.txt).

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_envio_sem_duplicar.py

Saída 0 = âncoras únicas, base verde e todas em GARANTIA; 1 = alguma
OUTRA_CHECAGEM, VIVA, TIMEOUT ou ERRO, ou âncora que não existe mais (ou
repete); 2 = base vermelha.
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _desfecho import GARANTIA, PASSA, executar, julgar, linha_resumo  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLI = "client.py"
SAI = "pipeline/saida.py"
APL = "pipeline/publicacao_aplicadores.py"
LIM = "pipeline/limites_telegram.py"
ES = "tests/test_envio_sem_duplicar.py"
FD = "tests/test_foto_direta.py"
LT = "tests/test_limites_telegram.py"
TF = "tests/test_tarefas_de_fundo.py"
_SEM_MAPA = "        envio.aceito_sem_id = True\n        passo.incerto = True\n"
_ULTIMA = "            sent = await conferir_envio(envio, canal=canal, excluir=_ja_e_post)"
_TAMANHO = "    return len(texto_final)"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── a identidade do envio
    (CLI, "            request.random_id = ident.random_id\n", "",
     ES, ":: E08.queda_nossa_tentativa_mesma_identidade ::", "o pedido sai com a identidade fixa"),
    (CLI, "            if ident.usada:\n                raise RuntimeError(",
     "            if False:\n                raise RuntimeError(",
     ES, ":: E16.um_pedido_por_contexto ::", "um pedido de envio por contexto"),
    (CLI, '_PEDIDOS_DE_ENVIO = frozenset({"SendMessageRequest", "SendMediaRequest"})',
     '_PEDIDOS_DE_ENVIO = frozenset({"SendMessageRequest"})',
     ES, ":: E08.queda_nossa_tentativa_mesma_identidade ::", "a identidade vale para a mídia"),
    (SAI, "    passo.transmissoes += 1\n    envio.transmissoes += 1\n",
     "    passo.random_id = _nova_identidade()\n    passo.transmissoes += 1\n    envio.transmissoes += 1\n",
     ES, ":: E08.queda_nossa_tentativa_mesma_identidade ::", "a mesma identidade em toda transmissão"),
    (SAI, "        with modulo_client.identidade_do_envio(passo.random_id):",
     "        with contextlib.nullcontext():",
     FD, ":: 01.com_identidade ::", "a transmissão roda no contexto da identidade"),
    (SAI, "    if passo is not None:\n        return await _executar_no_sem(client, destino, envio, passo)",
     "    if passo is not None:\n        passo.random_id = _nova_identidade()\n"
     "        return await _executar_no_sem(client, destino, envio, passo)",
     ES, ":: E08.queda_nossa_tentativa_mesma_identidade ::", "a nova tentativa repete a identidade"),
    (SAI, "    passo = envio.passo\n    if passo is not None:", "    passo = None\n    if passo is not None:",
     ES, ":: E08.queda_nossa_tentativa_mesma_identidade ::", "a nova tentativa não refaz o plano"),
    # ── recusa × incerto
    (SAI, '            and getattr(erro, "code", None) in _CODIGOS_RECUSA)', "            )",
     ES, ":: E17.nao_e_recusa_INTERNAL ::", "500/-503/401 não são recusa definitiva"),
    (SAI, '    return (isinstance(erro, RPCError) and not isinstance(erro, FloodWaitError)\n'
          '            and getattr(erro, "code", None) in _CODIGOS_RECUSA)',
     '    return isinstance(erro, (ValueError, TypeError)) or (isinstance(erro, RPCError)'
     ' and not isinstance(erro, FloodWaitError)\n'
     '            and getattr(erro, "code", None) in _CODIGOS_RECUSA)',
     ES, ":: E17.nao_e_recusa_ValueError ::", "ValueError/TypeError não são recusa"),
    (SAI, "        if _recusa_definitiva(e) and not passo.incerto:", "        if _recusa_definitiva(e):",
     FD, ":: 19.sem_plano_b_nem_texto ::", "recusa depois de incerto não troca de plano"),
    (SAI, '                                                parse_mode="md", link_preview=True)\n'
          '    except FloodWaitError:\n        raise\n',
     '                                                parse_mode="md", link_preview=True)\n',
     ES, ":: E13.longo_espera_uma_vez ::", "FloodWait sobe e repete o mesmo passo"),
    (SAI, _SEM_MAPA, '        return None, RuntimeError("sem mapa")\n',
     ES, ":: E10.sem_mapa_nunca_troca_de_plano ::", "resposta sem mapa não é recusa"),
    (SAI, _SEM_MAPA, "        envio.aceito_sem_id = True\n",
     ES, ":: E10.aceita_sem_mapa_nunca_troca_de_plano ::", "resposta sem mapa trava o plano"),
    # ── a última procura no canal
    (SAI, '        if getattr(m, "out", None) is not True:', '        if getattr(m, "out", True) is False:',
     FD, ":: 28e.sem_out_nao_e_a_nossa ::", "a procura exige out=True"),
    (SAI, "        if data is None or data < desde:\n            continue\n", "",
     FD, ":: 28a.antiga_nao_e_a_nossa ::", "a procura exige data ≥ a 1ª transmissão"),
    (SAI, "        if passo.foto_id is not None and _id_da_foto(m) != passo.foto_id:\n            continue\n", "",
     FD, ":: 28d.outra_foto_nao_e_a_nossa ::", "no plano A, o mesmo Photo"),
    (SAI, "        if _tem_midia(m) != passo.com_foto:\n            continue\n", "",
     FD, ":: 28f.texto_nao_e_a_foto ::", "o mesmo tipo de mídia"),
    (SAI, "            destino, limit=_CONFERE_N, reverse=True,\n"
          "            offset_date=desde - timedelta(seconds=_RECUO_LEITURA_S))",
     "            destino, limit=_CONFERE_N)",
     ES, ":: E11.achou_a_nossa_na_rajada ::", "a leitura começa na 1ª transmissão"),
    (SAI, "    if len(restam) == 1:\n        m = restam[0]", "    if restam:\n        m = restam[0]",
     FD, ":: 28h.duas_iguais_nenhuma_adotada ::", "duas candidatas: nenhuma é adotada"),
    (APL, _ULTIMA, "            sent = await conferir_envio(envio, canal=canal)",
     ES, ":: E12.plano_b.registrada_nao_conta_a_nossa_e_adotada ::", "post já registrado não é adotado"),
    (APL, _ULTIMA, "            sent = None",
     ES, ":: E15b.a_ultima_procura_acha ::", "a última procura depois das tentativas"),
    (SAI, "_FOLGA_RELOGIO_S = 2 ", "_FOLGA_RELOGIO_S = 30 ",
     FD, ":: 28a.antiga_nao_e_a_nossa ::", "a folga de relógio é curta"),
    # ── os planos
    (SAI, "        if _legenda_longa(recusa):\n            envio.foto = FOTO_OMITIDA",
     "        if False:\n            envio.foto = FOTO_OMITIDA",
     ES, ":: E05.foto_recusada_depois_texto ::", "legenda recusada → só texto"),
    (SAI, "                passo = Passo(FOTO_BAIXADA, passo.texto, passo.esperado, arquivo=arquivo)",
     "                rid = passo.random_id\n"
     "                passo = Passo(FOTO_BAIXADA, passo.texto, passo.esperado, arquivo=arquivo)\n"
     "                passo.random_id = rid",
     ES, ":: E02.plano_b_outra_identidade ::", "o plano B tem outra identidade"),
    (SAI, "        arquivo.seek(0)                  # os bytes do plano B, inteiros, a cada transmissão",
     "        pass",
     ES, ":: E02b.os_bytes_inteiros_na_repeticao ::", "os bytes repetidos voltam ao início"),
    (SAI, "    if envio.legenda_tam > lim.valor:\n        envio.foto = FOTO_OMITIDA",
     "    if envio.legenda_tam > lim.valor:\n        if isinstance(img, FotoDaFonte):\n"
     "            await img.baixar()\n        envio.foto = FOTO_OMITIDA",
     ES, ":: E03.1025.sem_foto_sem_download ::", "a imagem omitida não é baixada"),
    (SAI, "        return self.mensagem is not None and self.foto in (FOTO_DIRETA, FOTO_BAIXADA)",
     "        return self.mensagem is not None",
     ES, ":: E03.1025.banco_sem_midia ::", "midia só quando a foto foi aceita"),
    # ── o limite da legenda
    (LIM, _TAMANHO, '    return len(texto_final.encode("utf-8"))',
     LT, ":: 05.o_caso_real_cabe_na_legenda ::", "legenda em caracteres, não bytes"),
    (LIM, _TAMANHO, '    return len(texto_final.encode("utf-16-le")) // 2',
     LT, ":: 05.o_caso_real_cabe_na_legenda ::", "legenda em caracteres, não UTF-16"),
    (LIM, '    if anterior is not None and agora < _GUARDADO["ate"]:', "    if False:",
     LT, ":: 03.guardado ::", "o limite fica guardado"),
    (LIM, '    v = _inteiro_valido((app_config or {}).get("caption_length_limit_default"))',
     '    v = _inteiro_valido((app_config or {}).get("caption_length_limit_premium")'
     ' or (app_config or {}).get("caption_length_limit_default"))',
     LT, ":: 01.nunca_le_premium ::", "a chave de Premium nunca é lida"),
    (LIM, '    return Limite(LEGENDA_PADRAO, "padrao")', '    return Limite(4096, "padrao")',
     LT, ":: 01.padrao_1024 ::", "sem a chave: 1024, nunca 4096"),
    (LIM, '        if anterior is not None and anterior.fonte == "app_config":', "        if False:",
     LT, ":: 03.falha_com_guardado_mantem ::", "consulta falha: o guardado vale"),
    # ── a ContextVar nova no inventário
    (CLI, '"foguetao_identidade_do_envio"', '"foguetao_identidade"',
     TF, ":: T03.so_o_pedido_transitorio ::", "a ContextVar nova é inventariada"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_envio_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = executar(teste, tmp, env, 600)
            if e.desfecho != PASSA:
                print(f"BASE VERMELHA ({e.desfecho}) em {teste} — mutações não rodam: {e.resumo}")
                return 2
            print(f"BASE VERDE  {teste}  {e.resumo}")
        print()
        for arquivo, original, sabotagem, teste, marca, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                e = executar(teste, tmp, env, 600)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:44s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:120]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
