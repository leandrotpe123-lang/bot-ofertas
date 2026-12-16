"""
Mutações do ORÇAMENTO DE ENVIO (saida.operar, dono único do _SEM_ENVIO) —
relatório reproduzível da MR-C (F20).

Cada sabotagem quebra UMA regra da porta de envio do canal de cupons — a
vaga por tentativa, a espera FORA da vaga, o limite do FloodWait, o recuo
da falha de conexão, o pedido de não repetir, a medição da fila — ou a
fronteira (o canal de cupons volta a adquirir, ganha porta ou I/O
próprio, ou política própria; outro módulo lê o semáforo) e roda
tests/test_orcamento_envio.py, que tem de falhar NA CHECAGEM DECLARADA.

Critério (tests/_desfecho.py, julgar): GARANTIA = falha explícita com
evidência completa E a checagem declarada ":: <nome> ::" na lista de
falhas; falha só em outra checagem é OUTRA_CHECAGEM (não prova a
garantia); TIMEOUT e ERRO à parte, nunca contam como detecção; VIVA =
passou. Saída 0 só com TODAS em GARANTIA.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_orcamento_envio.py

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
E = "pipeline/espelho_cupons.py"
M = "main.py"
T = "tests/test_orcamento_envio.py"
_EXC = "        except (ConnectionError, OSError, asyncio.TimeoutError):\n"
_FLOOD = "            if e.seconds > _FLOOD_MAX_S or tentativa == _TENTATIVAS:\n"

# (arquivo, trecho original, sabotagem, teste, marca da checagem, garantia)
MUTACOES = [
    # ── a vaga
    (S, "        sem = config._SEM_ENVIO or contextlib.nullcontext()\n",
     "        sem = contextlib.nullcontext()\n",
     T, ":: O03.op_com_a_vaga_tomada ::", "a op roda com a vaga do _SEM_ENVIO"),
    (S, "        await asyncio.sleep(espera)\n",
     "        async with (config._SEM_ENVIO or contextlib.nullcontext()):\n"
     "            await asyncio.sleep(espera)\n",
     T, ":: O04.espera_fora_da_vaga ::", "a espera não segura a vaga"),
    (S, "                medicao_edicao.comecou()       # fim da fila da edição medida\n",
     "                pass\n",
     T, ":: O03.comecou_dentro_da_vaga ::", "a fila da edição medida termina na vaga"),
    (S, "                return await op(client)\n",
     "                return await op(None)\n",
     T, ":: O03.op_recebe_client_client ::", "a op recebe o cliente do worker"),
    # ── FloodWait
    (S, _FLOOD,
     "            if e.seconds >= _FLOOD_MAX_S or tentativa == _TENTATIVAS:\n",
     T, ":: O04.limite_ainda_tenta ::", "FloodWait de _FLOOD_MAX_S ainda tenta"),
    (S, _FLOOD,
     "            if tentativa == _TENTATIVAS:\n",
     T, ":: O05.floodwait_longo_sobe ::", "FloodWait longo é abandonado"),
    (S, "            espera = e.seconds\n",
     "            espera = 2 ** tentativa\n",
     T, ":: O04.espera_os_segundos_do_flood ::", "espera o que o Telegram pediu"),
    (S, "    for tentativa in range(1, _TENTATIVAS + 1):\n",
     "    for tentativa in range(1, _TENTATIVAS):\n",
     T, ":: O06.exatas_tentativas ::", "exatas _TENTATIVAS tentativas"),
    # ── falha de conexão
    (S, "            espera = 2 ** tentativa\n",
     "            espera = 1\n",
     T, ":: O07.recuo_exponencial ::", "recuo 2**tentativa"),
    (S, _EXC,
     "        except (ConnectionError, asyncio.TimeoutError):\n",
     T, ":: O07.OSError_tenta_de_novo ::", "OSError é falha de conexão"),
    (S, "            if tentativa == _TENTATIVAS or not conexao:\n",
     "            if tentativa == _TENTATIVAS:\n",
     T, ":: O08.ConnectionError_sobe_na_hora ::", "conexao=False não repete"),
    (S, _EXC,
     "        except Exception:\n",
     T, ":: O09.ValueError_sobe ::", "outro erro não repete"),
    (S, "_TENTATIVAS = 3           # por operação, só para falha transitória\n",
     "_TENTATIVAS = 4           # por operação, só para falha transitória\n",
     T, ":: O11.constantes ::", "a política é a da main"),
    # ── fronteira da extração
    # [Limpeza, 16/12/2026] o espelho saiu: o canal de cupons só classifica
    (E, '_VARIAVEL = "CANAL_CUPONS"\n',
     '_VARIAVEL = "CANAL_CUPONS"\n\n\ndef _vaga():\n'
     "    import config\n"
     "    return config._SEM_ENVIO\n",
     T, ":: O01.so_saida_le_o_semaforo ::", "o canal de cupons não lê o semáforo"),
    (E, '_VARIAVEL = "CANAL_CUPONS"\n',
     '_VARIAVEL = "CANAL_CUPONS"\n_io = None\n',
     T, ":: O02.sem_porta_propria ::", "o canal de cupons não ganha porta própria"),
    (E, "from pipeline import canais, familia\n",
     "from pipeline import canais, familia, saida  # noqa: F401\n",
     T, ":: O02.nao_fala_com_o_telegram ::", "o canal de cupons não fala com o Telegram"),
    (E, '_VARIAVEL = "CANAL_CUPONS"\n',
     '_VARIAVEL = "CANAL_CUPONS"\n_TENTATIVAS = 3\n',
     T, ":: O02.sem_politica_propria ::", "o canal de cupons não guarda política própria"),
    (M, "        f\"sem_envio={id(config._SEM_ENVIO)} db={id_db} \"\n",
     "        f\"sem_envio={config._SEM_ENVIO} db={id_db} \"\n",
     T, ":: O01.so_saida_le_o_semaforo ::", "fora de saida, só id(...) no log"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    contagem = {}
    with tempfile.TemporaryDirectory(prefix="mutacoes_orcamento_") as tmp:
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
            print(f"{rotulo:14s}  {garantia:44s} rc={e.rc} {e.duracao_s:.1f}s")
            print(f"                {(prova or [e.motivo or e.resumo])[0][:120]}")
    print("\n" + linha_resumo(contagem, len(MUTACOES)))
    return 0 if contagem.get(GARANTIA, 0) == len(MUTACOES) else 1


if __name__ == "__main__":
    sys.exit(main())
