FROM ghcr.io/astral-sh/uv:0.14.0 AS uv
FROM python:3.12-slim-bookworm AS build
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
RUN uv sync --locked --no-dev --no-editable --no-cache

FROM python:3.12-slim-bookworm
WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" PYTHONUNBUFFERED=1
COPY --from=build /app/.venv .venv/
COPY sql/ sql/
USER 10001:10001
CMD ["python", "-m", "taxiflow.adapters.bootstrap"]
