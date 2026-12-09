# syntax=docker/dockerfile:1

FROM ghcr.io/astral-sh/uv:0.13.13 AS uv

FROM python:3.15-slim

COPY --from=uv /uv /uvx /bin/

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PATH=/app/.venv/bin:$PATH

WORKDIR /app

# Keep dependency installation cached until their definitions change.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-default-groups --no-install-project

# The application has no need for root privileges at runtime.
RUN groupadd --system app && useradd --system --gid app --home-dir /app app \
    && mkdir /app/bulk && chown app:app /app/bulk
COPY --chown=app:app src/ ./src/
COPY --chown=app:app assets/ ./assets/

USER app

ENTRYPOINT ["python", "/app/src/entrypoint.py"]
