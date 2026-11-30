"""
Mutações dos comentários no canal de cupons — relatório reproduzível.

Cada mutação SABOTA uma garantia da frente "a resposta que sai no principal
sai também na cópia do post no canal de cupons" (pedido do dono,
29/11/2026) e roda os testes que a protegem. A mutação tem de MORRER (algum
teste falha). Uma mutação VIVA é uma garantia que nenhum teste protege.

Roda numa CÓPIA temporária do repositório: a árvore de trabalho nunca é
alterada, mesmo se o processo for interrompido. Sem cache de bytecode.

Não faz parte de scripts/testes.sh. Uso:

    python tests/mutacoes_comentarios_cupons.py

Saída 0 = base verde e todas mortas; 1 = alguma viva ou âncora que não
existe (ou repete); 2 = base vermelha (nada do relatório valeria).
"""
import os
import shutil
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TESTES = ("tests/test_comentarios_cupons.py",
          "tests/test_comentarios.py",
          "tests/test_espelho_cupons.py")
CM = "pipeline/comentarios.py"
EC = "pipeline/espelho_cupons.py"

# (arquivo, trecho original — exatamente uma ocorrência, sabotagem, garantia)
MUTACOES = [
    (CM, "        cupons = espelho_cupons.responder(dest, texto) is not None\n",
     "        cupons = False\n",
     "comentário não chega ao canal de cupons"),
    (CM, '''            db_comentario_desfecho(chat, msg_id, FALHOU, None, time.time())
            log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id} → post:{dest} "
                          f"{type(e).__name__}: {e}")
''',
     '''            db_comentario_desfecho(chat, msg_id, FALHOU, None, time.time())
            espelho_cupons.responder(dest, texto)
            log_out.error(f"❌ [COMENTARIO_FALHOU] {nome} id={msg_id} → post:{dest} "
                          f"{type(e).__name__}: {e}")
''',
     "responde no canal de cupons sem a do principal"),
    (EC, "    if not _aberto or not _tem_mensagem(msg_id_dest):\n        return None\n"
         "    return _encadear(msg_id_dest, lambda: _responder(msg_id_dest, texto))\n",
     "    if not _tem_mensagem(msg_id_dest):\n        return None\n"
     "    return _encadear(msg_id_dest, lambda: _responder(msg_id_dest, texto))\n",
     "canal desligado deixa de ser inerte"),
    (EC, "    return _encadear(msg_id_dest, lambda: _responder(msg_id_dest, texto))\n",
     "    return _tarefa(_responder(msg_id_dest, texto))\n",
     "fura a fila do post (não espera a cópia)"),
    (EC, "    esp = db_espelho_get(mid)\n    if esp is None or esp == _AUSENTE:\n        return\n"
         "    # Como a do principal",
     "    esp = db_espelho_get(mid)\n    if esp is None:\n        return\n"
     "    # Como a do principal",
     "responde a cópia AUSENTE"),
    (EC, "        _canal, texto, reply_to=int(esp), parse_mode=None, link_preview=False,\n"
         "        silent=False), conexao=False))\n",
     "        _canal, texto, reply_to=int(esp), parse_mode=None, link_preview=False,\n"
     "        silent=False)))\n",
     "falha de conexão repete (pode duplicar)"),
    (EC, "            if tentativa == _TENTATIVAS or not conexao:\n",
     "            if tentativa == _TENTATIVAS:\n",
     "_io ignora o pedido de não repetir"),
    (EC, "        _canal, texto, reply_to=int(esp), parse_mode=None, link_preview=False,\n",
     "        _canal, texto, reply_to=int(mid), parse_mode=None, link_preview=False,\n",
     "marca o id do principal, não a cópia"),
    (EC, "        silent=False), conexao=False))\n",
     "        silent=True), conexao=False))\n",
     "resposta silenciosa"),
    (EC, "        _canal, texto, reply_to=int(esp), parse_mode=None, link_preview=False,\n",
     "        _canal, texto, reply_to=int(esp), link_preview=False,\n",
     "texto da fonte interpretado como markdown"),
    (EC, '    await _medido("resposta", _io(lambda c: c.send_message(\n',
     '    await _medido("publicar", _io(lambda c: c.send_message(\n',
     "medição com a operação errada"),
]


def _copiar(destino: str) -> None:
    shutil.copytree(RAIZ, destino, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns(".git", "__pycache__", "*.pyc"))


def _rodar(tmp: str, env: dict) -> tuple:
    """(todos verdes?, resumo por arquivo)."""
    verdes, partes = True, []
    for t in TESTES:
        p = subprocess.run([sys.executable, t], cwd=tmp, capture_output=True,
                           text=True, timeout=600, env=env)
        linha = next((l.strip() for l in p.stdout.splitlines() if "TESTES:" in l), "")
        verdes = verdes and p.returncode == 0
        partes.append(f"{os.path.basename(t)[5:-3]}: {linha.replace('TESTES: ', '') or p.returncode}")
    return verdes, " | ".join(partes)


def main() -> int:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    vivas = 0
    with tempfile.TemporaryDirectory(prefix="mutacoes_coment_") as tmp:
        _copiar(tmp)
        # ÂNCORAS primeiro: todas existem e são únicas, ou nada roda.
        ruins = []
        for arquivo, original, _sab, garantia in MUTACOES:
            n = open(os.path.join(tmp, arquivo), encoding="utf-8").read().count(original)
            if n != 1:
                ruins.append(f"ÂNCORA {n}x  {garantia} ({arquivo})")
        print(f"ÂNCORAS: {len(MUTACOES) - len(ruins)}/{len(MUTACOES)} únicas")
        if ruins:
            print("\n".join(ruins))
            return 1
        # BASE: sem mutação, os testes têm de passar.
        verdes, resumo = _rodar(tmp, env)
        if not verdes:
            print(f"BASE VERMELHA — mutações não rodam: {resumo}")
            return 2
        print(f"BASE VERDE  {resumo}\n")
        for arquivo, original, sabotagem, garantia in MUTACOES:
            caminho = os.path.join(tmp, arquivo)
            fonte = open(caminho, encoding="utf-8").read()
            open(caminho, "w", encoding="utf-8").write(fonte.replace(original, sabotagem))
            try:
                verdes, resumo = _rodar(tmp, env)
                vivas += 1 if verdes else 0
                print(f"{'VIVA!' if verdes else 'MORTA'}  {garantia:45s} {resumo}")
            finally:
                open(caminho, "w", encoding="utf-8").write(fonte)
    print(f"\nMUTAÇÕES: {len(MUTACOES) - vivas}/{len(MUTACOES)} mortas")
    return 0 if vivas == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
