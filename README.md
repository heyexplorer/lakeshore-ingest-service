# lakeshore-ingest-service

FastAPI + PostgreSQL ingestion service scaffold.

## Quick start

```bash
cp .env.example .env
uv sync
docker compose up -d db
uv run uvicorn app.main:app --reload
```

## Run tests

```bash
uv run pytest
```
