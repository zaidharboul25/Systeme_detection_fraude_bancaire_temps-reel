# `api/` — Read-Only FastAPI Backend

Thin read-only FastAPI server wrapping `dashboard/data.py` (HBase Thrift, Hive, local `data/eval/`, `ml/model_v2_metadata.json`, `docs/model_metrics.md`). Also serves the built React app (`web/dist`) at `/` when present.

## Run

```bash
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

## Endpoints

- `GET /api/kpis`
- `GET /api/alerts?limit=50&severity=high` (`limit` clamped to `1..200`, `severity` in `high|all|alert`)
- `GET /api/clients/{id_client}/history?limit=50`
- `GET /api/indicators/daily|category|night|top-clients` (Hive, cached 30 s)
- `GET /api/model` & `GET /api/model/pr-curve`
- `GET /api/pipeline/status` (HDFS, Kafka, HBase, Hive, scorer)
- `GET /api/evaluation`
- `GET /api/stream/alerts` (SSE, 500 ms cursor poll, 15 s heartbeat, `Last-Event-ID` resume)
- `GET /api/meta/poll-cost`

## Tests

```bash
python -m pytest tests/test_api.py -v
```
