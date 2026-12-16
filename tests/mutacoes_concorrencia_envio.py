"""
Mutações da CONCORRÊNCIA DO ENVIO (saida.operar sob o Semaphore(3) real):
relatório reproduzível das garantias de tests/test_concorrencia_envio.py
(F20, cartão D do mapa: "provas fortes de concorrência").

Cada sabotagem quebra UMA garantia de concorrência da porta de envio: a op
passar pelo semáforo, rodar segurando a vaga, uma aquisição por tentativa,
a fila não ser furada, a vaga voltar na saída e no erro, a espera do
FloodWait e o recuo da falha de conexão serem FORA da vaga, a nova
tentativa voltar para a fila, a original tentar de novo, a capacidade dos
cenários ser a da produção. Cada uma roda tests/test_concorrencia_envio.py,
que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_concorrencia_envio.py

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
S = "pipeline/saida.py"
G = "globals.py"
T = "tests/test_concorrencia_envio.py"
_SEM = "        sem = config._SEM_ENVIO or contextlib.nullcontext()\n"
_COM = "            async with sem:\n"
_VAGA = ("            async with sem:\n"
         "                medicao_edicao.comecou()       # fim da fila da edição medida\n"
         "                return await op(client)\n")

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── a vaga
    (S, _SEM,
     "        sem = contextlib.nullcontext()\n",
     T, ":: V02.no_maximo_tres ::", "no máximo 3 dentro: a op passa pelo semáforo"),
    (S, _SEM,
     "        sem = config._SEM_ENVIO if not config._SEM_ENVIO.locked() else contextlib.nullcontext()\n",
     T, ":: V02.a_quarta_espera_na_fila_do_semaforo ::", "com as 3 vagas ocupadas, a 4ª espera na fila"),
    (S, "                medicao_edicao.comecou()       # fim da fila da edição medida\n"
        "                return await op(client)\n",
     "                medicao_edicao.comecou()       # fim da fila da edição medida\n"
     "            return await op(client)\n",
     T, ":: V02.cada_op_com_uma_vaga ::", "a op roda segurando a própria vaga"),
    (S, _COM,
     "            async with sem, sem:\n",
     T, ":: V02.sem_aquisicao_aninhada ::", "uma aquisição por tentativa, nunca aninhada"),
    (S, _VAGA,
     "            await sem.__aenter__()\n"
     "            medicao_edicao.comecou()       # fim da fila da edição medida\n"
     "            return await op(client)\n",
     T, ":: V02.cada_saida_deixa_entrar_uma ::", "a saída devolve a vaga e a fila anda"),
    (S, _VAGA,
     "            await sem.__aenter__()\n"
     "            medicao_edicao.comecou()       # fim da fila da edição medida\n"
     "            resultado = await op(client)\n"
     "            await sem.__aexit__(None, None, None)\n"
     "            return resultado\n",
     T, ":: V04.erro_libera_a_vaga ::", "erro que sobe devolve a vaga"),
    # ── FloodWait e falha de conexão sob concorrência
    (S, "        await asyncio.sleep(espera)\n",
     "        async with (config._SEM_ENVIO or contextlib.nullcontext()):\n"
     "            await asyncio.sleep(espera)\n",
     T, ":: V03.espera_fora_da_vaga ::", "a espera do FloodWait solta a vaga"),
    (S, _COM,
     "            async with (sem if tentativa == 1 else contextlib.nullcontext()):\n",
     T, ":: V03.nova_tentativa_espera_vaga ::", "a nova tentativa volta para a fila"),
    (S, "            espera = e.seconds\n",
     "            raise\n",
     T, ":: V03.a_original_tenta_de_novo ::", "depois do FloodWait, a original tenta de novo"),
    (S, "            espera = 2 ** tentativa\n",
     "            async with sem:\n"
     "                await asyncio.sleep(2 ** tentativa)\n"
     "            continue\n",
     T, ":: V05.esperas_fora_da_vaga ::", "o recuo da falha de conexão solta a vaga"),
    # ── os cenários medem a produção
    (G, "    _cfg._SEM_ENVIO = asyncio.Semaphore(3)\n",
     "    _cfg._SEM_ENVIO = asyncio.Semaphore(4)\n",
     T, ":: V01.capacidade_da_producao ::", "os cenários usam a capacidade da produção"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_concorrencia_") as tmp:
        _copiar(tmp)
        for arquivo, original, _, _, _, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                print(f"ÂNCORA?  {garantia} — o trecho aparece {n}x em {arquivo}")
                return 1
        print(f"ÂNCORAS  {len(MUTACOES)}/{len(MUTACOES)} únicas")
        for teste in sorted({m[3] for m in MUTACOES}):
            e = executar(teste, tmp, env, 300)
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
                e = executar(teste, tmp, env, 300)
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
            rotulo, prova = julgar([e], [marca])
            contagem[rotulo] = contagem.get(rotulo, 0) + 1
            print(f"{rotulo:14s}  {garantia:48s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:150]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
