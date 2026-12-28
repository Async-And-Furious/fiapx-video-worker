# fiapx-video-worker

Worker da FIAP X (Fase 5): consome os jobs da fila SQS, baixa o vídeo do S3,
extrai 1 frame por segundo com ffmpeg, grava o zip no S3 e publica o resultado
para a `video-api`. Não tem banco nem endpoint de negócio.

- Arquitetura e fluxo: [`fiapx-video-api/docs`](https://github.com/Async-And-Furious/fiapx-video-api/tree/main/docs)
  (ADR-0003, `processing-flow.md`, `event-catalog.md`)
- Issues: épico [fiapx-video-api#20](https://github.com/Async-And-Furious/fiapx-video-api/issues/20)

## Estrutura

```
src/video_worker/
├── domain/        # regras puras, sem framework, AWS ou subprocesso
├── application/   # casos de uso e portas (typing.Protocol)
├── adapters/      # SQS, S3, ffmpeg, logs JSON, sinais, New Relic
├── configuracao.py
└── main.py        # composition root: monta os adaptadores e trata o SIGTERM
tests/
k8s/               # Namespace, ServiceAccount, ConfigMap e Deployment
```

## Desenvolvimento

Pré-requisitos: [uv](https://docs.astral.sh/uv/) e, para os testes de
integração do extrator, `ffmpeg` no `PATH`. O uv baixa o Python 3.14 sozinho.

```bash
uv sync                                   # dependências (uv.lock)
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest --cov                       # cobertura mínima: 80%
```

Rodar o worker localmente (as variáveis obrigatórias estão na tabela abaixo):

```bash
FILA_JOBS_URL=... FILA_JOBS_DLQ_URL=... FILA_RESULTADOS_URL=... BUCKET_ARQUIVOS=... \
  uv run video-worker
```

## Configuração

| Variável | Padrão | Descrição |
|---|---|---|
| `FILA_JOBS_URL` | obrigatória | URL da fila `fiapx-hml-video-jobs` |
| `FILA_JOBS_DLQ_URL` | obrigatória | URL da DLQ de jobs |
| `FILA_RESULTADOS_URL` | obrigatória | URL da fila `fiapx-hml-video-results` |
| `BUCKET_ARQUIVOS` | obrigatória | Bucket dos vídeos e zips |
| `AWS_REGION` | `us-east-2` | Região AWS |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` ou `CRITICAL` |
| `WORKER_CONCORRENCIA` | `2` | Jobs simultâneos por pod |
| `VISIBILIDADE_SEGUNDOS` | `300` | Visibilidade renovada durante o job |
| `INTERVALO_HEARTBEAT_SEGUNDOS` | `60` | Intervalo de renovação da visibilidade (menor que a visibilidade) |
| `ESPERA_LONG_POLLING_SEGUNDOS` | `20` | `WaitTimeSeconds` do `ReceiveMessage` (0 a 20) |
| `PRAZO_DESLIGAMENTO_SEGUNDOS` | `90` | Espera pelos jobs em andamento, contada a partir do SIGTERM (mais 10 s após cancelar) |
| `DURACAO_MAXIMA_VIDEO_SEGUNDOS` | `900` | Vídeo mais longo é erro permanente |
| `LARGURA_MAXIMA_VIDEO`, `ALTURA_MAXIMA_VIDEO` | `1920`, `1080` | Resolução acima disso é erro permanente. Vale também para vídeo em pé (1080x1920) |
| `TIMEOUT_FFMPEG_SEGUNDOS` | `600` | Timeout do ffmpeg |
| `DIRETORIO_TEMPORARIO` | diretório temporário do SO | Onde ficam vídeo, frames e zip de cada job |
| `PUBLICAR_PROCESSAMENTO_INICIADO` | `false` | Publica `VideoProcessamentoIniciado` ao aceitar um job (*best effort*). Desligado até o grupo decidir a pendência do épico fiapx-video-api#20 e a `video-api` (#18) tratar o evento |
| `CONSUMIR_DLQ` | `true` | Liga o consumidor da DLQ de jobs (`VideoFalhou` com `TENTATIVAS_ESGOTADAS`) |
| `NEW_RELIC_LICENSE_KEY` | — | Sem ela, o agente da New Relic fica desligado |
| `NEW_RELIC_APP_NAME` | — | `fiapx-video-worker-hml` em HML |

Configuração inválida: o processo registra o erro e sai com código `2`.

## Consumo da fila

- Cada job roda numa thread *daemon*, e no máximo `WORKER_CONCORRENCIA` ao mesmo
  tempo: o loop só chama o `ReceiveMessage` quando há vaga e pede no máximo as vagas
  livres (até 10). Sem `ThreadPoolExecutor`, que segura o fim do processo esperando
  um job que ignora o cancelamento (divergência registrada em relação à ADR-0003 §4).
- Long polling de 20 s. Com `PUBLICAR_PROCESSAMENTO_INICIADO=true`, ao aceitar um
  job publica `VideoProcessamentoIniciado` (*best effort*: se falhar, registra e segue).
- Um *heartbeat* renova a visibilidade da mensagem a cada
  `INTERVALO_HEARTBEAT_SEGUNDOS`, para outro pod não pegar o mesmo vídeo.
- A mensagem só é apagada depois de o processador retornar (resultado publicado).
  Falha no processamento: não apaga, e a mensagem volta à fila quando a
  visibilidade expira.
- Mensagem fora do contrato: não é apagada (catálogo de eventos). Ela volta a cada
  `VISIBILIDADE_SEGUNDOS` (300 s) e, com `maxReceiveCount=5` na redrive policy
  (fiapx-video-api#11), chega à DLQ depois de cerca de 25 min.
- **SIGTERM:** para de buscar; mensagens recebidas depois do sinal voltam na hora
  (visibilidade 0); espera os jobs até `PRAZO_DESLIGAMENTO_SEGUNDOS`; os que não
  terminam são cancelados e as mensagens deles voltam para a fila na hora
  (visibilidade 0), sem serem apagadas. Um job que ignora o cancelamento não
  segura o pod: depois de mais 10 s a mensagem dele também é devolvida e o
  processo sai (as threads de job são *daemon*).
  A thread da DLQ tem o que sobrar desse mesmo prazo (no mínimo 5 s) e também é *daemon*.
  O ffmpeg é encerrado com
  `terminate()` e o download do S3 é interrompido.
- Todo log emitido na thread do job e no heartbeat leva `video_id`, `user_id` e `event_id`
  (campos de correlação, sem precisar passar `extra=`, inclusive os logs do adapter do ffmpeg e
  os erros do S3, que voltam para a thread do job) e também `message_id`. Avisos internos das
  threads de transferência do boto3 (`s3transfer`) saem sem esses campos.

## Processamento do vídeo

Caso de uso `ProcessarVideo`, a regra do projeto base (`main.go`, `processVideo`):

1. Diretório temporário único por job (`TemporaryDirectory`), apagado ao final,
   com ou sem erro.
2. Baixa o vídeo do S3 em streaming (interrompido no SIGTERM). O arquivo local se chama sempre `video` (mais
   a extensão, se for uma das aceitas): o nome enviado pelo usuário nunca vira caminho.
3. `ffprobe` lê a duração e a resolução, antes de extrair; acima de
   `DURACAO_MAXIMA_VIDEO_SEGUNDOS` ou de 1080p é erro.
4. `ffmpeg -nostdin -hide_banner -loglevel error -i video -t <máximo + 2> -vf fps=1 -pix_fmt rgb24 -y frame_%04d.png`,
   por lista de argumentos (nunca `shell=True`), com timeout e `terminate()` no
   desligamento. Falha por disco cheio é passageira, não `VideoInvalido`.
5. Zero frames é falha. Os PNGs vão para um zip `ZIP_STORED` (cada frame é apagado
   ao entrar no zip, para economizar disco).
6. Envia `zips/<userId>/<videoId>.zip` em streaming, com `x-amz-meta-frames`, e
   publica `VideoProcessado` com a chave e a quantidade de frames.

### Disco por job

O pior caso de compressão é um frame 1080p de ruído: o PNG fica com cerca de
6,24 MB (medido com o ffmpeg na revisão da PR, a partir de `rawvideo rgb24` de
`/dev/urandom`). Com até 902 frames (duração desconhecida: `-t` de 900 s + 2 s),
os frames de um job somam cerca de 5,6 GB (5,2 GiB). O pico do job é na extração
(vídeo baixado + frames); no zip o vídeo já foi apagado e cada PNG sai do disco
ao entrar no zip, então o pico fica perto de uma cópia dos frames.

| | Valor | Conta |
|---|---|---|
| `emptyDir.sizeLimit` | `13Gi` | 2 jobs × (5,2 GiB de frames + vídeo de até 1 GiB) |
| `limits.ephemeral-storage` | `14Gi` | `sizeLimit` + logs e folga |
| `requests.ephemeral-storage` | `2Gi` | Caso comum: vídeo de câmera gera frames bem menores |

Passar do `sizeLimit` faz o kubelet despejar o pod com os dois jobs (as
mensagens voltam à fila pela visibilidade); não é o ENOSPC que o worker trata como
falha passageira. Por isso o limite cobre o pior caso, e não o caso comum.

Premissas e pendências:

- **Vídeo de até 1080p.** O worker recusa resolução maior (decisão do grupo): um
  frame 4K de ruído pesa quatro vezes mais e não caberia no `sizeLimit`.
- **PNG de 8 bits por cor.** Sem o `-pix_fmt rgb24`, um vídeo de 10 bits (HDR)
  geraria PNGs de 48 bits, com cerca de 10,3 MB por frame no pior caso medido.
- **Vídeo de até 1 GiB.** O worker ainda não confere o tamanho. O limite de tamanho do
  upload é pendência do épico fiapx-video-api#13; se ficar acima de 1 GiB, o
  `sizeLimit` e o `limits.ephemeral-storage` sobem junto.
- **Disco do nó.** Dois workers no mesmo nó podem ocupar **26 GiB** só nos
  volumes temporários (2 × `13Gi`). Para dimensionar o nó, reserve **28 GiB**
  para os dois pods (2 × `14Gi`, incluindo logs e folga), além do espaço para
  o sistema, imagens e demais pods. Só os volumes já excedem os 20 GiB do disco
  raiz padrão de um grupo EKS Linux. Disco insuficiente pode causar *DiskPressure*
  e despejo de pods.

#### Capacidade para o HPA

A [ADR-0003 §4](https://github.com/Async-And-Furious/fiapx-video-api/blob/7d7ca69784ec03084ba69749ad577ea7f515ae0c/docs/adr/0003-mensageria-e-processamento-assincrono.md#4-valores-iniciais)
estima 2 ou 3 workers **no cluster inteiro**, com dois nós `t3.medium`. O teto
do HPA por CPU ainda depende do número de nós disponíveis, do disco útil e
das folgas medidas em HML, além das decisões da
[#9](https://github.com/Async-And-Furious/fiapx-video-api/issues/9) e do
[#20](https://github.com/Async-And-Furious/fiapx-video-api/issues/20).

1. Em cada nó elegível, consulte `Allocatable` com `kubectl describe node`.
   As reservas configuradas do sistema já estão descontadas. Subtraia os
   requests dos outros pods, incluindo os componentes do cluster e as
   réplicas da API previstas no pico (mínimo de duas na #25).
2. Pegue o menor número inteiro de workers que cabe na CPU (`1000m` por pod),
   na RAM (`512Mi`), no disco de agendamento (`2Gi`) e nas vagas de pods.
   Confira também a folga real no pico, com pelo menos `1Gi` de RAM e `14Gi`
   de disco por worker acima dos limiares de despejo, após o uso dos demais
   serviços, do sistema e das imagens.
3. Reserve por nó espaço para pods extras de atualização (`maxSurge: 1` nos
   Deployments da API e do worker) e pods ainda encerrando. Some as vagas
   restantes se o agendamento respeitar a distribuição calculada e use a
   menor capacidade entre os cenários de HML exigidos. Valide com dois vídeos
   simultâneos por worker, no maior tamanho aceito e na maior concentração
   de workers por nó permitida.

Testes de integração (`-m integracao`) usam o ffmpeg real e o S3/SQS do `moto`;
os que precisam de ffmpeg são pulados se ele não estiver no `PATH`. No Windows,
rode a suíte num container:

```bash
docker run --rm -e UV_PROJECT_ENVIRONMENT=/tmp/venv -v "$PWD:/app" -w /app   ghcr.io/astral-sh/uv:python3.14-trixie-slim   sh -c "apt-get update -qq && apt-get install -y -qq ffmpeg >/dev/null && uv sync --frozen && uv run pytest --cov"
```

## Resiliência

Todo vídeo termina em `CONCLUIDO` ou `ERRO`. A decisão fica em uma função só,
`domain/erros.py::classificar_erro`:

| Situação | Classe | O que acontece |
|---|---|---|
| Zip do `videoId` já existe no S3 | — | Não reprocessa: lê `x-amz-meta-frames` e republica `VideoProcessado` |
| Vídeo corrompido, formato ilegível, > 15 min, > 1080p | permanente `VIDEO_INVALIDO` | `VideoFalhou` na hora, mensagem apagada |
| Zero frames | permanente `SEM_FRAMES` | idem |
| ffmpeg passou do timeout | passageiro na 1ª tentativa (pode ser CPU limitada); permanente `TEMPO_ESGOTADO` a partir da 2ª | idem, a partir da 2ª |
| `NoSuchKey` (404) no vídeo | permanente `ARQUIVO_AUSENTE` | idem |
| `403` no vídeo | passageiro: no HEAD não dá para separar "sem permissão" de credencial expirada | Volta à fila; se persistir, DLQ |
| ffmpeg morto por sinal (OOM) | passageiro | Volta à fila |
| S3/SQS fora, timeout de rede, erro inesperado | passageiro | Mensagem não é apagada; volta quando a visibilidade expira, até o `maxReceiveCount` |
| Mensagem na DLQ de jobs | `TENTATIVAS_ESGOTADAS` | O consumidor da DLQ publica `VideoFalhou` (ou `VideoProcessado`, se o zip existir) e apaga. Se falhar (inclusive a consulta ao zip), não publica nada e a mensagem volta com espera crescente (60 s, 120 s, ... até 12 h) |
| SIGTERM | cancelamento | Mensagem volta para a fila |

`VideoFalhou` leva `{codigo, motivo}`; `motivo` é texto curto para o usuário, e o
stderr do ffmpeg só vai para o log.

## Métricas de negócio

Eventos customizados na New Relic (fiapx-video-api#28), sem dado pessoal:

| Evento | Quando | Atributos |
|---|---|---|
| `VideoProcessadoMetric` | Zip gerado e `VideoProcessado` publicado. A republicação idempotente não conta | `video_id`, `duracao_ms` (do início do job à publicação), `qtd_frames`, `bytes_zip` |
| `VideoFalhouMetric` | `VideoFalhou` publicado, no job ou na DLQ | `video_id`, `codigo` |

Exemplo: `SELECT average(duracao_ms) FROM VideoProcessadoMetric SINCE 1 hour ago`.
Uma falha do agente ao registrar o evento só gera um aviso no log: o job segue.

## Imagem

Multi-stage, base `python:3.14-slim`, ffmpeg do Debian, usuário não-root
(`uid 10001`), sem pip no runtime. O Python é o PID 1 e recebe o SIGTERM direto.

```bash
docker build -t fiapx-video-worker .
docker run --rm --entrypoint ffmpeg fiapx-video-worker -version
bash scripts/ci/testar-desligamento.sh fiapx-video-worker   # SIGTERM encerra limpo
```

## Esteira

| Workflow | Quando | O que faz |
|---|---|---|
| `ci.yml` | todo PR e push na `main` | **tests**: ruff, mypy, pytest com cobertura ≥ 80% (com ffmpeg instalado). **sonar**: SonarCloud com Quality Gate bloqueante. **imagem**: build, `ffmpeg -version`, usuário não-root, SIGTERM e Trivy (HIGH/CRITICAL com correção reprovam). |
| [`deploy-hml.yml`](.github/workflows/deploy-hml.yml) | Push na `main` para os caminhos do filtro `paths` e disparo manual pela `main` | Publica ou reaproveita a imagem no ECR (tag = SHA do commit) e implanta no EKS. |

Exceções do Trivy vão em `.trivyignore`, com justificativa e data de revisão.

### Secrets e variáveis

| Nome | Tipo | Onde | Uso |
|---|---|---|---|
| `SONAR_TOKEN` | secret | repositório | Projeto `Async-And-Furious_fiapx-video-worker` no SonarCloud |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | secret | environment `hml` | Credenciais do workflow atual para ECR, consulta das filas no SQS e acesso ao EKS (session token só com credenciais temporárias) |
| `NEW_RELIC_LICENSE_KEY` | secret | environment `hml` | Agente da New Relic (opcional) |
| `EKS_CLUSTER_NAME` | variável | environment `hml` | Nome do cluster (fiapx-video-api#9) |
| `BUCKET_ARQUIVOS` | variável | environment `hml` | Bucket de vídeos e zips (fiapx-video-api#10) |
| `AWS_REGION`, `ECR_REPOSITORY`, `FILA_JOBS`, `FILA_JOBS_DLQ`, `FILA_RESULTADOS` | variável | environment `hml` | Opcionais; padrões: `us-east-2`, `fiapx-hml-video-worker` e os nomes de fila da fiapx-video-api#11 |

### Deploy em homologação

1. **Confirme a infraestrutura.** Siga a ordem `base` → `runtime` do [guia de infraestrutura](https://github.com/Async-And-Furious/fiapx-infra).
   Para implantar o worker, o repositório ECR e o cluster EKS precisam estar
   disponíveis ([#9](https://github.com/Async-And-Furious/fiapx-video-api/issues/9)),
   junto com o bucket S3 ([#10](https://github.com/Async-And-Furious/fiapx-video-api/issues/10))
   e as filas de jobs, DLQ de jobs e resultados ([#11](https://github.com/Async-And-Furious/fiapx-video-api/issues/11)).
   O runner do GitHub precisa alcançar o endpoint do EKS. A identidade de
   deploy usada pelo runner precisa de autorização no Kubernetes para
   aplicar o namespace `video-worker` e, nele, a ServiceAccount, o ConfigMap,
   o Secret da New Relic (quando configurado) e o Deployment, além de
   consultar e acompanhar o rollout. Para consumir as filas e acessar o
   bucket, o pod depende da associação do EKS Pod Identity
   para `video-worker/video-worker`, prevista na [#12](https://github.com/Async-And-Furious/fiapx-video-api/issues/12).
2. **Configure o environment `hml`.** Preencha `EKS_CLUSTER_NAME` e
   `BUCKET_ARQUIVOS` com os nomes provisionados e configure os secrets AWS
   da tabela. O workflow resolve as URLs das três filas pelos nomes e as
   grava no [ConfigMap](k8s/configmap.yaml). A definição da autenticação da
   esteira e do acesso do runner ao cluster segue na
   [#8](https://github.com/Async-And-Furious/fiapx-video-api/issues/8).
3. **Dispare pela `main`.** Em **Actions**, abra **Deploy HML**, clique em
   **Run workflow** e selecione `main`. Use o disparo manual após subir a
   infraestrutura ou alterar a configuração do environment. Uma alteração
   só no README fica fora do filtro de deploy automático.
4. **Confirme o rollout.** Procure o digest da imagem no resumo e a etapa
   **Rollout do worker** concluída no job **Deploy no EKS**. Uma execução
   verde pode ter pulado o deploy. Se `EKS_CLUSTER_NAME` ou `BUCKET_ARQUIVOS`
   estiverem vazias, o aviso vem antes do build. Se o EKS não retornar
   `ACTIVE` na consulta do cluster, a imagem pode estar no ECR mesmo sem
   rollout.

   Se apenas `NEW_RELIC_LICENSE_KEY` mudou e o deploy repetiu o mesmo commit
   com o mesmo ConfigMap, o workflow atualiza o Secret, mas o rollout pode
   terminar com o pod anterior. A chave entra como variável de ambiente na
   criação do pod. Após a etapa que aplica o Secret terminar com sucesso,
   um operador autorizado deve anotar o nome do pod atual e executar no
   contexto de HML:

   ```bash
   kubectl rollout restart deployment/video-worker --namespace video-worker
   kubectl rollout status deployment/video-worker --namespace video-worker --timeout=10m
   kubectl get pods --namespace video-worker --selector app=video-worker
   ```

   Confirme que há um pod com nome novo e que a nova réplica está pronta.

5. **Verifique o processamento.** Rode o teste quando as rotas de vídeo das
   issues [#15](https://github.com/Async-And-Furious/fiapx-video-api/issues/15) a
   [#17](https://github.com/Async-And-Furious/fiapx-video-api/issues/17) e o
   consumidor de resultados ([#18](https://github.com/Async-And-Furious/fiapx-video-api/issues/18))
   estiverem ativos em HML. Envie um vídeo curto e confirme o upload seguindo
   o [contrato de rotas aprovado na ADR-0005](https://github.com/Async-And-Furious/fiapx-video-api/blob/7d7ca69784ec03084ba69749ad577ea7f515ae0c/docs/adr/0005-autenticacao-cognito-e-borda.md#rotas).
   Com o contexto de HML configurado no `kubectl`, consulte
   `kubectl logs --namespace video-worker --selector app=video-worker --tail=200`.
   Procure `VideoProcessado publicado` pelo `video_id` do teste e confira
   o status `CONCLUIDO` e o download do ZIP na API.

O [Deployment](k8s/deployment.yaml) sobe uma réplica. A escala automática
e os ajustes de capacidade seguem na [#25](https://github.com/Async-And-Furious/fiapx-video-api/issues/25)
e dependem do cluster e do serviço de métricas da #9.
