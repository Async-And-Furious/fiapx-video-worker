#!/usr/bin/env bash
# Sobe o worker num container, envia SIGTERM (docker stop) e confere que ele
# encerra sozinho, com código 0, antes do prazo. Critério de aceite da #21.
set -euo pipefail

imagem="${1:?uso: $0 <imagem>}"
prazo="${PRAZO_SIGTERM_SEGUNDOS:-30}"
nome="video-worker-sigterm-$$"

docker run --detach --name "$nome" \
  --env FILA_JOBS_URL=https://sqs.us-east-2.amazonaws.com/000000000000/fila-falsa \
  --env FILA_JOBS_DLQ_URL=https://sqs.us-east-2.amazonaws.com/000000000000/fila-falsa-dlq \
  --env FILA_RESULTADOS_URL=https://sqs.us-east-2.amazonaws.com/000000000000/resultados-falsa \
  --env BUCKET_ARQUIVOS=bucket-falso \
  --env PRAZO_DESLIGAMENTO_SEGUNDOS=10 \
  --env AWS_ACCESS_KEY_ID=teste --env AWS_SECRET_ACCESS_KEY=teste \
  --read-only --tmpfs /tmp/video-worker:uid=10001,gid=10001 \
  "$imagem" >/dev/null
trap 'docker rm --force "$nome" >/dev/null 2>&1 || true' EXIT

# Os logs vão para uma variável antes do grep: com pipefail, `docker logs | grep -q`
# falha por SIGPIPE quando o grep sai no primeiro acerto.
logs=''
for _ in $(seq 1 30); do
  logs=$(docker logs "$nome" 2>&1)
  grep -q 'worker iniciado' <<<"$logs" && break
  sleep 1
done
grep -q 'worker iniciado' <<<"$logs" || {
  echo 'O worker não subiu.' >&2
  docker logs "$nome" >&2
  exit 1
}

inicio=$(date +%s)
# Se o processo não encerrar em $prazo segundos, o docker manda SIGKILL (código 137).
docker stop --time "$prazo" "$nome" >/dev/null
duracao=$(( $(date +%s) - inicio ))
codigo=$(docker inspect "$nome" --format '{{.State.ExitCode}}')
logs=$(docker logs "$nome" 2>&1)
echo "$logs"

echo "Encerrou em ${duracao}s com código ${codigo}."
[[ "$codigo" == '0' ]] || { echo "Código de saída ${codigo}: o worker não encerrou limpo." >&2; exit 1; }
grep -q 'worker encerrado' <<<"$logs" || { echo 'Log "worker encerrado" ausente.' >&2; exit 1; }
