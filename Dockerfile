FROM ghcr.io/astral-sh/uv:0.13.1 AS uv

FROM python:3.12-slim
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 UV_NO_CACHE=1

COPY --from=uv /uv /bin/uv
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

COPY *.py ./
COPY plans ./plans
RUN install -d -o 65532 -g 65532 .build-mcp
USER 65532:65532
CMD ["python", "server.py", "--http"]
