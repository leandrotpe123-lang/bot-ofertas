# FOGUETÃO — regras de arquitetura e operação

Lido automaticamente por toda sessão do Claude Code neste repositório.
Contém **somente regras**. O repositório é privado (GitLab), mas a regra não
muda: nenhum segredo, token, cookie, sessão ou valor de variável de ambiente
pode aparecer aqui — nem em código, commit, MR, issue, comentário ou log.

## 1. O sistema

- Userbot do Telegram (Telethon, MTProto — conta de usuário, não Bot API) que
  lê os canais-fonte (`config.GRUPOS_ORIGEM`), converte links em links de
  afiliado e publica, edita, funde e remove posts no canal de destino
  (`config.GRUPO_DESTINO`). Post de cupom sai também no canal de cupons
  (`CANAL_CUPONS`).
- Produção: serviço `worker` na Railway (`python main.py`, uma réplica), com
  volume persistente em `/data` onde vive o SQLite (`DB_PATH`). O mesmo
  processo serve o encurtador público (`web/redirect.py`).
- O código vive no GitLab: `gitlab.com/Leandro02/bot-ofertas` (privado), desde
  a suspensão da conta do GitHub (11/2026). A branch `main` é produção: o
  deploy do worker sai da `main` (§6).

## 2. Papéis — arquitetura aprovada

**Worker** — dono único da sessão do Telegram, do SQLite, dos locks e de toda
execução operacional (publicar, editar, sincronizar, fundir, remover).

**Brain** (futuro; ainda não existe) — serviço separado, de observação e
diagnóstico. Quando existir:

- nunca usa `TELEGRAM_SESSION` nem qualquer sessão MTProto da conta (a mesma
  sessão em dois processos pode ter a chave revogada pelo Telegram e derrubar
  o worker);
- nunca escreve no SQLite do worker, nem abre o arquivo;
- nunca chama o Telegram diretamente para ação operacional;
- qualquer ação é um **pedido ao worker**: o worker revalida o estado e
  adquire os locks normais (ORIGEM → IDENTIDADE → POST) antes de executar,
  pelos mesmos caminhos do pipeline;
- a IA do Brain só recomenda; quem decide é regra determinística, com lista
  fechada de ações e limites.

**Claude Code** — engenheiro. Muda código só por branch + merge request (MR) +
pipeline verde + aprovação humana. Não faz merge, não faz deploy, não altera
configuração de produção. Exceção única: o serviço `achador`, abaixo.

**Achador** (em construção; decisão do dono, 24/12/2026) — serviço separado na
Railway que consulta preços pela API oficial de afiliados. O Claude Code cria,
configura, implanta e executa este serviço, e nenhum outro. O achador:

- nunca recebe `TELEGRAM_SESSION`, `API_ID`, `API_HASH` nem cookie; recebe só
  `SHOPEE_APP_ID` e `SHOPEE_SECRET`, por referência (`${{worker.NOME}}`), sem
  ninguém ler o valor;
- nunca abre o SQLite nem o volume do worker, e não publica no Telegram;
- só roda código da `main`, que o dono aprovou no merge;
- tem teto de chamadas e para no primeiro aviso de limite, porque a chave é a
  mesma que o worker usa para gerar link.

**Dono (Léo)** — aprova e faz o merge dos MRs (o merge que muda a produção
dispara o deploy, §6); faz
os cliques de configuração no GitLab e na Railway.

## 3. Invariantes do worker (não quebrar)

- Ordem global de locks: ORIGEM → IDENTIDADE (ordenadas) → POST (msg_id
  crescente). São `asyncio.Lock` em memória do processo (`pipeline/origem.py`,
  `pipeline/exclusao.py`) — só existem dentro do worker.
- Uma conexão SQLite por processo, serializada por mutex
  (`database_conexao.py`); acesso só via `_db()`. Em WAL, o estado é o
  diretório inteiro (`.db`, `-wal`, `-shm`).
- `_SEM_ENVIO` não é reentrante: as funções públicas de `pipeline/saida.py`
  adquirem o semáforo e as `_no_sem` não; nunca chamar uma pública de dentro
  de outra.
- `pipeline/decisao.py` é pura (sem Telegram, banco ou log). A decisão roda
  em `pipeline/publicacao.py` sob o lock do post; a execução fica nos
  aplicadores.
- `post_estado.score` descreve sempre o texto publicado.
- Fato só é registrado depois do I/O e com prova (ex.: mídia aplicada).
- Vida da oferta: `pipeline/vida_oferta.py` é a autoridade única.
- Duplicidade estrutural: `pipeline/convergencia.py` é a autoridade única;
  nunca se apaga conteúdo exclusivo.
- Vínculo de origem: invariantes I1–I7 em `pipeline/origem.py`.
- Plataformas só via `plataformas.registry`; plataforma nova é arquivo novo em
  `plataformas/`, sem tocar o núcleo.
- `config.py` é folha do grafo de imports: sem I/O no import. Handlers e
  tarefas de fundo nascem uma vez por processo (`main._preparar_processo`).
- Correção de estado preferida: reinjetar a mensagem de origem no mesmo ponto
  de entrada (`EventoRecuperado` + `processar`), como fazem
  `pipeline/sucessao.py` e `pipeline/completude.py`. Nunca criar um segundo
  caminho de escrita no canal ou no banco.

## 4. Testes

- A suíte real são os arquivos standalone `tests/test_*.py` (runner próprio
  em `tests/_harness_e5.py`). Critério: código de saída 0 em todos.
- Rodar tudo (o mesmo comando do CI): `bash scripts/testes.sh`.
- Rodar um arquivo: `python tests/test_x.py`.
- **pytest não é critério de sucesso**: o `pytest.ini` existe, mas o pytest
  não representa a suíte (os testes recebem `r` do harness, não fixture).
- Produção e CI rodam Python 3.13.
- A suíte é hermética: não usa rede externa nem variáveis de produção
  (`scripts/testes.sh` remove essas variáveis antes de rodar).
- Nunca apagar, pular, desativar ou afrouxar um teste para ficar verde.
  Teste instável se corrige na causa, com evidência.

## 5. Como mudar código

- Começar do caso real (id de post ou de mensagem, linha de log) e de um teste
  que o reproduza.
- Mudança mínima, no módulo dono da responsabilidade; sem refactor de carona.
- Os módulos do núcleo — identidade, família, decisão, publicação,
  convergência e afiliação — só mudam em frente própria, com teste de
  reprodução; nunca de carona em outra mudança.
- Commit em português explicando causa, mudança e evidência.

## 6. Git, CI e deploy — as barreiras são técnicas

- Repositório: GitLab, `gitlab.com/Leandro02/bot-ofertas` (privado). Com a
  suspensão da conta do GitHub (11/2026), o repositório de lá, o
  `.github/workflows/ci.yml` e o vínculo da Railway com o GitHub ficaram sem
  efeito.
- A `main` é protegida no GitLab (*Protected branches*): ninguém faz push
  direto; merge só por MR, feito por Maintainer (o dono); force-push
  bloqueado. Nos MRs, *Pipelines must succeed* ligado.
- CI: `.gitlab-ci.yml` — o job `testes` roda `scripts/testes.sh` (Python
  3.13.18, o mesmo da produção: o Railpack da Railway lê o `.python-version`)
  em todo MR e em todo commit da `main`.
- Deploy: job `deploy` do pipeline da `main`, **automático** depois do
  `testes` verde (como o antigo *Wait for CI*: o merge do MR é a aprovação do
  dono), com `RAILWAY_TOKEN` (token de projeto da Railway) em variável
  protegida, mascarada e com escopo de ambiente `producao` — só o job
  `deploy` a enxerga.
- O deploy só nasce quando o push na `main` muda um caminho de produção
  (`.caminhos.producao` no `.gitlab-ci.yml`: o código que o worker importa,
  as dependências e o que a Railway lê para construir). MR só de testes,
  documentação ou governança (`.caminhos.fora_da_producao`) não reinicia o
  worker. `tests/test_ci_caminhos_deploy.py` exige que todo arquivo
  rastreado esteja em exatamente uma das duas listas: arquivo novo sem
  classificação deixa o MR vermelho. Pipeline da `main` vermelho: Retry nele
  antes do próximo merge, porque um merge seguinte só de testes ou docs não
  leva junto a produção que ficou para trás.
- O Claude Code age no GitLab com o token `claude-code`, da conta do dono, só
  com `write_repository` e `read_api`: envia branches e abre MR, mas não faz
  merge pela API nem muda configuração. O GitLab registra as ações como do
  dono (mesma situação de `docs/governanca/F0.md`). O GitLab Free não exige
  aprovação de MR, e o token, por agir como o dono, conseguiria pedir
  auto-merge por *push option*; por isso `.claude/settings.json` bloqueia, no
  Claude Code, push na `main`, *push options* de auto-merge e as ferramentas
  que alteram a Railway. As poucas liberadas para o `achador` passam antes por
  `.claude/hooks/trava_railway`, que recusa tudo o que não mire esse serviço
  (`tests/test_trava_railway.py`). Regra escrita aqui não é barreira; as
  barreiras são as desta seção.
- Deploy estrutural só depois que o dono aprova o MR.
- Histórico migrado do GitHub: cada commit tem o rodapé
  `GitHub-Commit: <sha>` com o id original. A linha da `main` começa em
  01/10/2026; o histórico anterior dela só existia no GitHub.
- Sessão nova do Claude Code: clonar
  `https://gitlab.com/Leandro02/bot-ofertas.git` (a credencial fica no ambiente
  da nuvem, nunca no código).
- Arquivos de governança — `CLAUDE.md`, `.claude/`, `.gitlab-ci.yml`,
  `.github/`, `scripts/testes.sh`, `docs/governanca/` — só mudam em MR
  próprio, pedido pelo dono; nunca junto de outra mudança.

## 7. Operação

- Investigar produção é leitura: logs, deploys, métricas e nomes de variáveis.
- Logs: o bot escreve em stderr, então na Railway **toda** linha aparece com
  severidade `error`; o nível real está no texto (`| INFO |`, `| ERROR |`).
  Marcadores estáveis: `🧭 TL`, `🚀 [OK]`, `[EDITADO_OK]`, `[SYNC_FALHOU]`,
  `[FUSAO]`, `[ORIGEM_APAGADA]`, `[SUCESSAO]`.
- Variáveis de ambiente: consultar só os **nomes**; nunca ler, imprimir ou
  copiar valores.
- Deploy de serviço com volume tem uma janela curta sem bot (a Railway não
  sobrepõe deploys com volume); updates e exclusões nesse intervalo podem se
  perder.
- Variável alterada na Railway só vale a partir de um deploy novo, porque o
  processo lê as variáveis ao iniciar. Os *Watch Paths* do serviço ficam
  vazios: com eles, a Railway compara o código, não acha mudança e pula
  (`SKIPPED`) o deploy que só troca variável (caso real: 18/11/2026).
- Ambientes de PR da Railway devem ficar **desligados**: copiariam o worker,
  com a sessão de produção, para um segundo processo. Pelo mesmo motivo,
  nunca fazer deploy "de teste" em outro serviço ou ambiente da Railway. O
  `achador` (§2) não é cópia do worker: nasce sem a sessão do Telegram.
- Antes da primeira escrita na Railway em cada sessão, provar que a trava está
  ativa: chamar `search-docs` com a busca `TESTE-DA-TRAVA`. Tem de vir recusada
  pela trava; se responder, não escrever nada e avisar o dono. Mudança na trava
  só vale com certeza em sessão nova.
- As funções Railway `sonda-sessao-e50` e `sonda-nav-e51` não devem ser
  tocadas (decisão do dono; a limpeza é tarefa separada).

## 8. Nunca

- usar ou copiar `TELEGRAM_SESSION`, nem rodar o bot com a sessão de produção
  fora do worker;
- push na `main`, merge, auto-merge, force-push, apagar branch protegida ou
  alterar a proteção da `main`;
- alterar a Railway de produção (deploy, redeploy, rollback, variáveis,
  serviços, volumes, domínios), fora do serviço `achador` (§2);
- ler, imprimir ou registrar segredo; colocar segredo em código, commit, MR,
  issue ou log;
- postar nos canais do Telegram;
- alterar a própria governança junto de outra mudança;
- desligar, pular ou afrouxar teste;
- fazer migração ou limpeza manual no banco de produção.

## 9. Requisitos arquiteturais registrados (ainda não implementados)

### 9.1 Elegibilidade de campanha e cupom

- Cupom detectado **não é** cupom elegível para o Léo. O Brain, e qualquer
  automação, não pode assumir elegibilidade a partir do texto da fonte.
- Será necessária uma fonte de verdade para: parceria, campanha, afiliado,
  cupom, link elegível e restrições.
- Hoje nenhum código verifica elegibilidade junto aos marketplaces. A
  "elegibilidade" em `plataformas/mercadolivre` trata de o link ser
  afiliável, não de o cupom valer para o Léo.

### 9.2 Contrato de eventos do Brain

- A F1 pode usar um grampo nos logs como **ponte temporária**.
- O contrato definitivo é evento estruturado e versionado, emitido pelo
  worker; nunca parsing permanente de texto ANSI/stderr.
