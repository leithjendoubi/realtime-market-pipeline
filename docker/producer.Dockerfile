# Producer image (FR-01..03): Python 3.12 + locked runtime deps only (no dev, no spark group).
FROM python:3.12.16-slim-trixie

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    TZ=UTC

WORKDIR /app

# Dependencies first (cached layer): exactly what uv.lock says, nothing else.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY common ./common
COPY producer ./producer
COPY treasury ./treasury
COPY scripts/__init__.py scripts/inject.py ./scripts/

RUN useradd --system --uid 10001 producer
USER producer

EXPOSE 8000
CMD ["python", "-m", "producer.main"]
