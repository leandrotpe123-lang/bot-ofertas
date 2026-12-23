"""
Mutações do CASO 47696 (23/12/2026) — relatório reproduzível das sabotagens
das regras novas: a página genérica que não identifica oferta, a identidade
pendente (conversão incompleta com nova passagem já agendada), o vínculo de
origem PROVISÓRIO, a natureza × imagem × canal e a origem da mídia só com
prova.

Cada sabotagem quebra UMA regra e roda o arquivo de teste que a guarda, que
tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_vinculo_fraco_47696.py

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
FAM = "pipeline/familia.py"
PUB = "pipeline/publicacao.py"
APL = "pipeline/publicacao_aplicadores.py"
DEC = "pipeline/decisao.py"
POL = "pipeline/midia_politica.py"
ORI = "pipeline/origem.py"
RJ = "pipeline/reinjecao.py"
NRM = "pipeline/normalizacao.py"
SHP = "plataformas/shopee/__init__.py"
SHA = "plataformas/shopee/afiliacao.py"
TR = "transitorio.py"
VF = "tests/test_vinculo_fraco_47696.py"
FD = "tests/test_foto_direta.py"
SU = "tests/test_shopee_um_salto.py"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── a página genérica não identifica oferta
    (FAM, "        candidatos = _filtrar_pagina_generica(candidatos, ofertas, completa)\n",
     "        pass\n",
     VF, ":: V02.post_proprio_nunca_o_da_pagina ::", "a página sozinha não junta (família)"),
    (FAM, "        if not completa:\n", "        if False:\n",
     VF, ":: V02.post_proprio_nunca_o_da_pagina ::", "conversão incompleta não junta pela página"),
    (FAM, "        elif not _so_pagina(ofs):\n", "        elif False:\n",
     VF, ":: V12.mais_que_a_pagina_nao_se_junta ::", "a mensagem tem de ser só a página"),
    (FAM, "        elif not _so_pagina(do_post):\n", "        elif False:\n",
     VF, ":: V03.a2_so_pagina_nao_entra_no_post_de_produto ::", "o post tem de ser só a página"),
    (PUB, '            completa=not getattr(norm, "links_sem_conversao", 0))',
     "            completa=True)",
     VF, ":: V02.post_proprio_nunca_o_da_pagina ::", "a publicação entrega a completude"),
    (SHP, '    "shopee.com.br/m/cupom-de-desconto",\n', "",
     VF, ":: V10.pagina_generica_so_a_declarada ::", "a Shopee declara a página geral"),
    (FAM, '    if host.startswith("www."):\n        host = host[4:]\n', "",
     VF, ":: V10.pagina_generica_so_a_declarada ::", "a página sem o www."),
    (NRM, "        links_sem_conversao=max(0, len(converter) - len(mapa_publicacao)),\n", "",
     VF, ":: V11.um_sem_conversao ::", "a normalização conta o que não converteu"),
    # ── identidade pendente: nada decide, nada vincula
    (PUB, '    return (getattr(norm, "links_sem_conversao", 0) > 0\n',
     "    return False and (getattr(norm, \"links_sem_conversao\", 0) > 0\n",
     VF, ":: V01.cadeira_sem_resposta_nada_decide_nada_vincula ::", "conversão pendente espera"),
    (PUB, "            and reinjecao.em_curso(norm.chat, norm.msg_id))", "            and True)",
     VF, ":: V02.post_proprio_nunca_o_da_pagina ::", "só espera com nova passagem agendada"),
    (PUB, "            and not familia.fortes(ofertas)\n", "",
     VF, ":: V12.forte_segue_agora_com_link_pendente ::", "identidade forte segue agora"),
    (RJ, "    return serie is not None and serie.tarefa is not None", "    return False",
     VF, ":: V01.cadeira_sem_resposta_nada_decide_nada_vincula ::", "a série em curso é lida"),
    (PUB, "                return True\n            if dest_fix and _vinculo_reavaliado(",
     "                pass\n            if dest_fix and _vinculo_reavaliado(",
     VF, ":: V08.post_intacto_esperando_a_nova_passagem ::", "a espera não escreve no post"),
    (SHA, '            transitorio.pedir("sem_resposta")\n', "",
     SU, ":: 11.timeout_pede ::", "sem resposta do encurtador pede nova passagem"),
    (TR, '"vitrine_sem_item", "sem_resposta"})', '"vitrine_sem_item"})',
     SU, ":: 11.timeout_pede ::", "o motivo está na lista fechada"),
    # ── vínculo de origem provisório
    (PUB, "    if d.acao != IGNORAR or pontes:\n        return False\n",
     "    if d.acao != IGNORAR or pontes:\n        return False\n    return False\n",
     VF, ":: V05.descarte_por_encontro_fraco_e_provisorio ::", "descarte fraco grava provisório"),
    (PUB, "    if d.acao != IGNORAR or pontes:\n", "    if d.acao != IGNORAR:\n",
     VF, ":: V12.ponte_com_prova_e_evolucao_nao_sao_fracas ::", "ponte com prova não é fraca"),
    (PUB, "    if not produtos or not origem.provisorio(norm.chat, norm.msg_id):\n",
     "    if True:\n",
     VF, ":: V05.post_de_cupom_intacto ::", "o provisório é reavaliado"),
    (PUB, "    if not produtos or not origem.provisorio(norm.chat, norm.msg_id):\n",
     "    if not produtos:\n",
     VF, ":: V05.lider_sincroniza_e_muda_com_a_imagem_dele ::", "o confirmado não é reavaliado"),
    (ORI, "    if provisorio and db_origem_get(chat, msg_id) == dest \\\n",
     "    if False and db_origem_get(chat, msg_id) == dest \\\n",
     VF, ":: V09.confirmado_nao_rebaixa_no_mesmo_post ::", "confirmado não rebaixa"),
    # ── natureza × imagem × canal
    (POL, "    if muda_natureza: return (True, TROCA_NATUREZA)\n", "",
     VF, ":: V07.evolucao_leva_a_imagem_do_produto ::", "o produto entra com a imagem dele"),
    (DEC, "        if muda_natureza and troca and d.acao not in (EVOLUIR, SINCRONIZAR):\n",
     "        if False:\n",
     VF, ":: V07.descarte_nao_poe_a_imagem_do_produto_no_cupom ::", "descarte não põe a imagem"),
    (PUB, "                muda_natureza = _muda_natureza(ofertas, exibida_rel, msg_id_rel)\n",
     "                muda_natureza = False\n",
     VF, ":: V05.lider_sincroniza_e_muda_com_a_imagem_dele ::", "a publicação entrega o fato"),
    (PUB, "            or canais.canal(msg_id_rel) == canais.CUPONS)", "            )",
     VF, ":: V06.com_a_imagem_aplicada_muda_com_a_foto_certa ::", "o post adiado ainda troca"),
    (APL, "    if (not midia_do_produto and alvo == canais.PRINCIPAL\n",
     "    if (False and alvo == canais.PRINCIPAL\n",
     VF, ":: V06.sem_a_imagem_nao_muda_de_canal ::", "sem a imagem do produto, não muda"),
    # ── a origem da mídia só com prova
    (APL, "        midia_chat=(norm.chat if midia_aplicada else None),\n",
     "        midia_chat=(norm.chat if d.trocar_midia else None),\n",
     VF, ":: V06.origem_da_midia_nao_gravada ::", "sincronização grava só com prova"),
    (APL, "        midia_chat=(norm.chat if res.midia_aplicada else None))",
     "        midia_chat=norm.chat)",
     FD, ":: 23a.origem_da_midia_so_com_prova ::", "upgrade grava só com prova"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_47696_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = executar(teste, tmp, env, 900)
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
                e = executar(teste, tmp, env, 900)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:48s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:120]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
