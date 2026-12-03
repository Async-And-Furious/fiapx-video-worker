# syntax=docker/dockerfile:1

# ---- build: resolve as dependências com o uv a partir do uv.lock ----
FROM python:3.14-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# ---- runtime: python slim + ffmpeg, usuário não-root ----
FROM python:3.14-slim AS runtime
# upgrade: aplica as correções de segurança do Debian já publicadas (Trivy).
# pip removido: o runtime não instala pacotes, e o pip traz dependências vendorizadas
# (urllib3, msgpack...) que só aumentam a superfície de vulnerabilidades.
RUN apt-get update \
    && apt-get upgrade --yes \
    && apt-get install --yes --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && python -m pip uninstall --yes pip \
    && rm -rf /usr/local/bin/pip* \
    && useradd --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin worker \
    && mkdir -p /tmp/video-worker \
    && chown worker:worker /tmp/video-worker
COPY --from=builder /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TMPDIR=/tmp/video-worker \
    DIRETORIO_TEMPORARIO=/tmp/video-worker
WORKDIR /app
USER 10001:10001
# Python é o PID 1 e recebe o SIGTERM direto (sem shell no meio).
ENTRYPOINT ["python", "-m", "video_worker"]
