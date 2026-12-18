"""Read-only FastAPI backend reusing dashboard/data.py for HBase, Hive, and eval reads."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "streaming") not in sys.path:
    sys.path.insert(0, str(ROOT / "streaming"))

from api.schemas import (  # noqa: E402
    AlertItem,
    AlertsResponse,
    ClientHistoryResponse,
    ClientProfileSummary,
    EvaluationResponse,
    IndicatorResponse,
    KpisResponse,
    ModelInfoResponse,
    PipelineStatusResponse,
    ServiceStatus,
)
from dashboard import data as dash_data  # noqa: E402

HBASE_HOST = os.environ.get("HBASE_HOST", dash_data.HBASE_HOST)
HBASE_PORT = int(os.environ.get("HBASE_PORT", str(dash_data.HBASE_PORT)))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
NAMENODE_HTTP = os.environ.get("NAMENODE_HTTP", "http://localhost:9870")
PROD_PORT = int(os.environ.get("API_PORT", "8000"))

MAX_LIMIT = 200
DEFAULT_LIMIT = 50
HIVE_CACHE_TTL_S = 30.0
SSE_POLL_INTERVAL_S = 0.5
SSE_HEARTBEAT_INTERVAL_S = 15.0

MODEL_METADATA_PATH = ROOT / "ml" / "model_v2_metadata.json"
MODEL_METRICS_PATH = ROOT / "docs" / "model_metrics.md"
PR_CURVE_PATH = ROOT / "docs" / "pr_curve.png"
WEB_DIST_DIR = ROOT / "web" / "dist"

ALLOWED_ORIGINS = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
    f"http://localhost:{PROD_PORT}",
    f"http://127.0.0.1:{PROD_PORT}",
]

INDICATOR_SQL_MAP = {
    "daily": "volume_per_day",
    "category": "volume_per_category",
    "night": "night_share",
    "top-clients": "top_alert_clients",
}

app = FastAPI(
    title="Fraud Detection Ops API",
    version="1.0.0",
    description="Read-only API wrapping HBase, Hive, Kafka/HDFS status, and ML v2 metadata.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["Last-Event-ID", "Content-Type"],
)

_hbase_lock = threading.Lock()
_hbase_handle: dash_data.Hbase | None = None
_hive_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_hive_lock = threading.Lock()
_last_sse_poll_ms: float = 0.0


def get_hbase() -> dash_data.Hbase:
    global _hbase_handle
    with _hbase_lock:
        if _hbase_handle is None:
            _hbase_handle = dash_data.connect(HBASE_HOST, HBASE_PORT)
        return _hbase_handle


def clamp_limit(value: int, maximum: int = MAX_LIMIT) -> int:
    return max(1, min(int(value), maximum))


def service_error(service: str, exc: Exception) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        content={
            "error": "service_unavailable",
            "service": service,
            "detail": f"{service} unavailable: {exc}",
        },
    )


def _normalize_alert(raw: dict[str, Any]) -> AlertItem:
    return AlertItem(
        row_key=str(raw.get("row_key", "")),
        id_transaction=str(raw.get("id_transaction", "")),
        ts=raw.get("ts"),
        id_client=str(raw.get("id_client", "")),
        id_commercant=raw.get("id_commercant"),
        categorie=raw.get("categorie"),
        montant_cents=int(raw.get("montant_cents", 0) or 0),
        montant_mad=float(raw.get("montant_mad", 0.0) or 0.0),
        canal=raw.get("canal"),
        ville=raw.get("ville"),
        pays=raw.get("pays"),
        type_carte=raw.get("type_carte"),
        fraud_probability=float(raw.get("fraud_probability", 0.0) or 0.0),
        threshold=float(raw.get("threshold", 0.0) or 0.0),
        severity=str(raw.get("severity", "alert")),
        badge=str(raw.get("badge", "")),
        kafka_ts_ms=int(raw["kafka_ts_ms"]) if raw.get("kafka_ts_ms") is not None else None,
        scored_at_ms=int(raw.get("scored_at_ms", 0) or 0),
        latency_ms=int(raw.get("latency_ms", 0) or 0),
    )


def _read_client_profile(conn: dash_data.Hbase, id_client: str) -> ClientProfileSummary | None:
    cells = conn.table(dash_data.STATE_TABLE).row(id_client.encode("utf-8"))
    if not cells:
        return None

    def _str(key: bytes) -> str | None:
        val = cells.get(key)
        return val.decode("utf-8", errors="replace") if val is not None else None

    age_raw = _str(b"ref:age")
    tx_raw = _str(b"stats:tx_count")
    tot_raw = _str(b"stats:total_montant")
    last_ts_raw = _str(b"stats:last_ts_epoch")
    return ClientProfileSummary(
        id_client=id_client,
        ville=_str(b"ref:ville"),
        segment=_str(b"ref:segment"),
        date_inscription=_str(b"ref:date_inscription"),
        age=int(age_raw) if age_raw and age_raw.isdigit() else None,
        tx_count=int(tx_raw) if tx_raw and tx_raw.isdigit() else 0,
        total_montant=float(tot_raw) if tot_raw else 0.0,
        last_ts_epoch=int(last_ts_raw) if last_ts_raw and last_ts_raw.isdigit() else None,
        last_ville=_str(b"stats:last_ville"),
    )


def _parse_limits_and_op_points(metrics_md: str) -> tuple[list[dict[str, Any]], str]:
    op_points: list[dict[str, Any]] = []
    op_match = re.search(
        r"## 2\. Active Model `v2` Operating Points Table.*?\n(\|.*?)(?=\n### |\n---|\Z)",
        metrics_md,
        flags=re.S,
    )
    if op_match:
        for line in op_match.group(1).splitlines():
            if not line.startswith("|") or "---" in line or "Target val recall" in line:
                continue
            cols = [c.strip().strip("`*") for c in line.strip().strip("|").split("|")]
            if len(cols) >= 10:
                op_points.append(
                    {
                        "target_val_recall": cols[0],
                        "threshold": cols[1],
                        "val_precision": cols[2],
                        "val_recall": cols[3],
                        "val_alerts_per_1000": cols[4],
                        "test_precision": cols[5],
                        "test_recall": cols[6],
                        "test_f1": cols[7],
                        "test_alerts_per_1000": cols[8],
                        "test_fp": cols[9],
                        "test_cost": cols[10] if len(cols) > 10 else "",
                    }
                )
    limits_match = re.search(r"(## 4\. Limits.*)\Z", metrics_md, flags=re.S)
    limits_md = limits_match.group(1).strip() if limits_match else ""
    return op_points, limits_md


def _check_hdfs_safemode() -> ServiceStatus:
    t0 = time.perf_counter()
    try:
        url = f"{NAMENODE_HTTP}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"
        with urllib.request.urlopen(url, timeout=3) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        safemode = payload["beans"][0].get("Safemode", "")
        ok = safemode == ""
        return ServiceStatus(
            name="hdfs",
            status="ok" if ok else "failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail="safe mode OFF" if ok else f"safe mode ON: {safemode}",
        )
    except Exception as exc:
        return ServiceStatus(
            name="hdfs",
            status="failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail=str(exc),
        )


def _check_kafka() -> ServiceStatus:
    t0 = time.perf_counter()
    try:
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            request_timeout_ms=3000,
            api_version_auto_timeout_ms=3000,
        )
        try:
            topics = sorted(consumer.topics())
        finally:
            consumer.close()
        required = {"transactions", "alertes"}
        missing = sorted(required - set(topics))
        ok = not missing
        detail = f"topics={topics}" if ok else f"missing={missing}"
        return ServiceStatus(
            name="kafka",
            status="ok" if ok else "failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail=detail,
        )
    except Exception as exc:
        return ServiceStatus(
            name="kafka",
            status="failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail=str(exc),
        )


def _check_hbase() -> tuple[ServiceStatus, dict[str, Any]]:
    t0 = time.perf_counter()
    scorer_info: dict[str, Any] = {}
    try:
        conn = get_hbase()
        tables = [t.decode("utf-8") for t in conn.call(dash_data.LIVE_TABLE, "row", b"__noop__") or []]
    except Exception:
        pass
    try:
        import happybase

        raw_conn = happybase.Connection(host=HBASE_HOST, port=HBASE_PORT, timeout=3000)
        try:
            tables = sorted(t.decode("utf-8") for t in raw_conn.tables())
        finally:
            raw_conn.close()
        scorer_info = dash_data.scorer_metrics(get_hbase())
        required = {"alertes_live", "alertes", "profils"}
        missing = sorted(required - set(tables))
        ok = not missing
        return (
            ServiceStatus(
                name="hbase",
                status="ok" if ok else "failed",
                latency_ms=round((time.perf_counter() - t0) * 1000, 1),
                detail=f"tables={tables}" if ok else f"missing={missing}",
            ),
            scorer_info,
        )
    except Exception as exc:
        return (
            ServiceStatus(
                name="hbase",
                status="failed",
                latency_ms=round((time.perf_counter() - t0) * 1000, 1),
                detail=str(exc),
            ),
            scorer_info,
        )


def _check_hive() -> ServiceStatus:
    t0 = time.perf_counter()
    try:
        rows = dash_data.hive_query("SELECT 1 AS ok")
        ok = bool(rows)
        return ServiceStatus(
            name="hive",
            status="ok" if ok else "failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail="answering" if ok else "empty response",
        )
    except Exception as exc:
        return ServiceStatus(
            name="hive",
            status="failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail=str(exc),
        )


def _check_scorer(scorer_info: dict[str, Any]) -> ServiceStatus:
    t0 = time.perf_counter()
    updated_ms = int(scorer_info.get("updated_ms", 0) or 0)
    if updated_ms <= 0:
        return ServiceStatus(
            name="scorer",
            status="failed",
            latency_ms=round((time.perf_counter() - t0) * 1000, 1),
            detail="no batch marker in HBase",
        )
    age_s = max(0.0, (time.time() * 1000 - updated_ms) / 1000.0)
    return ServiceStatus(
        name="scorer",
        status="ok",
        latency_ms=round((time.perf_counter() - t0) * 1000, 1),
        detail=f"batches={scorer_info.get('batches', 0)}, last_batch_age_s={age_s:.1f}",
    )


def _fetch_alerts_after(
    conn: dash_data.Hbase,
    since_ms: int,
    limit: int = MAX_LIMIT,
) -> list[dict[str, Any]]:
    """Bounded poll of alertes_live for SSE: newest first, stops at since_ms boundary."""
    stop = f"{dash_data.reversed_ms(since_ms)}#".encode()
    raw_rows = conn.table(dash_data.LIVE_TABLE).scan(
        columns=dash_data.LIVE_COLUMNS,
        row_stop=stop,
        limit=limit,
    )
    items = [dash_data._alert_row(k, c) for k, c in raw_rows]
    # Return chronologically (oldest -> newest) so the client appends in arrival order
    items.sort(key=lambda r: (int(r.get("scored_at_ms", 0)), str(r.get("row_key", ""))))
    return items


@app.get("/api/kpis", response_model=KpisResponse)
def api_kpis() -> Any:
    try:
        conn = get_hbase()
        data = dash_data.kpis(conn)
        metrics = dash_data.scorer_metrics(conn)
        return KpisResponse(**data, updated_ms=int(metrics.get("updated_ms", 0) or 0))
    except Exception as exc:
        return service_error("hbase", exc)


@app.get("/api/alerts", response_model=AlertsResponse)
def api_alerts(
    limit: int = Query(default=DEFAULT_LIMIT),
    severity: str = Query(default="high", pattern="^(high|all|alert)$"),
) -> Any:
    clamped = clamp_limit(limit)
    try:
        rows = dash_data.latest_alerts(get_hbase(), limit=clamped, severity=severity)
        items = [_normalize_alert(r) for r in rows]
        return AlertsResponse(items=items, limit=clamped, severity=severity, count=len(items))
    except Exception as exc:
        return service_error("hbase", exc)


@app.get("/api/clients/{id_client}/history", response_model=ClientHistoryResponse)
def api_client_history(
    id_client: str,
    limit: int = Query(default=DEFAULT_LIMIT),
) -> Any:
    clamped = clamp_limit(limit)
    clean_id = id_client.strip()
    if not clean_id or len(clean_id) > 64:
        raise HTTPException(status_code=400, detail="Invalid id_client")
    try:
        conn = get_hbase()
        rows = dash_data.client_history(conn, clean_id, limit=clamped)
        profile = _read_client_profile(conn, clean_id)
        items = [_normalize_alert(r) for r in rows]
        return ClientHistoryResponse(
            id_client=clean_id,
            limit=clamped,
            count=len(items),
            profile=profile,
            alerts=items,
        )
    except Exception as exc:
        return service_error("hbase", exc)


@app.get("/api/indicators/{indicator}", response_model=IndicatorResponse)
def api_indicators(indicator: str) -> Any:
    sql_key = INDICATOR_SQL_MAP.get(indicator)
    if not sql_key:
        raise HTTPException(status_code=404, detail=f"Unknown indicator '{indicator}'")
    now = time.monotonic()
    with _hive_lock:
        entry = _hive_cache.get(sql_key)
        if entry is not None and (now - entry[0]) < HIVE_CACHE_TTL_S:
            rows = entry[1]
            return IndicatorResponse(
                name=indicator, cached=True, ttl_seconds=int(HIVE_CACHE_TTL_S), count=len(rows), rows=rows
            )
    try:
        rows = dash_data.hive_query(dash_data.HIVE_INDICATORS[sql_key])
        with _hive_lock:
            _hive_cache[sql_key] = (now, rows)
        return IndicatorResponse(
            name=indicator, cached=False, ttl_seconds=int(HIVE_CACHE_TTL_S), count=len(rows), rows=rows
        )
    except Exception as exc:
        return service_error("hive", exc)


@app.get("/api/model", response_model=ModelInfoResponse)
def api_model() -> Any:
    if not MODEL_METADATA_PATH.exists():
        raise HTTPException(status_code=404, detail="Model metadata not found")
    meta = json.loads(MODEL_METADATA_PATH.read_text(encoding="utf-8"))
    metrics_md = MODEL_METRICS_PATH.read_text(encoding="utf-8") if MODEL_METRICS_PATH.exists() else ""
    op_points, limits_md = _parse_limits_and_op_points(metrics_md)
    return ModelInfoResponse(
        model_version=str(meta.get("model_version", "v2")),
        model_family=str(meta.get("model_family", "RandomForest")),
        pipeline_hdfs_path=str(meta.get("pipeline_hdfs_path", "/models/v2")),
        active_model=bool(meta.get("active_model", True)),
        threshold=float(meta["threshold"]),
        high_severity_threshold=float(meta["high_severity_threshold"]),
        feature_count=int(meta.get("feature_count", len(meta.get("features", [])))),
        features=list(meta.get("features", [])),
        temporal_split=dict(meta.get("temporal_split", {})),
        validation_auc_pr=meta.get("validation_auc_pr"),
        test_metrics=dict(meta.get("test_metrics", {})),
        high_severity_test_metrics=dict(meta.get("high_severity_test_metrics", {})),
        operating_points=op_points,
        limits_markdown=limits_md,
        training_code_git_hash=meta.get("training_code_git_hash"),
    )


@app.get("/api/model/pr-curve")
def api_pr_curve() -> Any:
    if not PR_CURVE_PATH.exists():
        raise HTTPException(status_code=404, detail="PR curve image not found")
    return FileResponse(str(PR_CURVE_PATH), media_type="image/png")


@app.get("/api/pipeline/status", response_model=PipelineStatusResponse)
def api_pipeline_status() -> PipelineStatusResponse:
    hdfs = _check_hdfs_safemode()
    kafka = _check_kafka()
    hbase, scorer_info = _check_hbase()
    hive = _check_hive()
    scorer = _check_scorer(scorer_info)
    services = [hdfs, kafka, hbase, hive, scorer]
    overall = "ok" if all(s.status == "ok" for s in services) else "degraded"
    return PipelineStatusResponse(
        overall=overall,
        checked_at_ms=int(time.time() * 1000),
        services=services,
        scorer=scorer_info,
    )


@app.get("/api/evaluation", response_model=EvaluationResponse)
def api_evaluation() -> Any:
    try:
        conn = get_hbase()
        injected = dash_data.injected_frauds()
        detected_ids: set[str] = set()
        by_client: dict[str, set[str]] = {}
        for row in injected:
            by_client.setdefault(row["id_client"], set()).add(row["id_transaction"])
        table = conn.table(dash_data.ALERT_TABLE)
        for client, ids in by_client.items():
            found = {
                cells[b"tx:id_transaction"].decode()
                for _, cells in table.scan(
                    row_prefix=f"{client}#".encode(), columns=[b"tx:id_transaction"], limit=500
                )
                if b"tx:id_transaction" in cells
            }
            detected_ids.update(ids & found)
        missed = [row for row in injected if row["id_transaction"] not in detected_ids]
        total = len(injected)
        detected = len(detected_ids)
        return EvaluationResponse(
            detected=detected,
            total=total,
            detection_rate=(detected / total) if total else 0.0,
            missed=missed,
        )
    except Exception as exc:
        return service_error("hbase", exc)


@app.get("/api/stream/alerts")
async def api_stream_alerts(request: Request) -> StreamingResponse:
    """Server-Sent Events feed polling alertes_live every 500 ms using a time cursor."""
    last_event_id = request.headers.get("last-event-id") or request.query_params.get("last_event_id")
    cursor_ms = 0
    seen_at_cursor: set[str] = set()

    if last_event_id and ":" in last_event_id:
        ts_part, rk_part = last_event_id.split(":", 1)
        if ts_part.isdigit():
            cursor_ms = int(ts_part)
            seen_at_cursor.add(rk_part)
    elif last_event_id and last_event_id.isdigit():
        cursor_ms = int(last_event_id)
    else:
        # Start slightly behind now so immediate alerts are caught without replaying full history
        cursor_ms = int(time.time() * 1000) - 5_000

    async def event_generator():
        nonlocal cursor_ms, seen_at_cursor
        global _last_sse_poll_ms
        last_heartbeat = time.monotonic()

        while True:
            if await request.is_disconnected():
                break

            t0 = time.perf_counter()
            try:
                rows = await asyncio.to_thread(_fetch_alerts_after, get_hbase(), cursor_ms, MAX_LIMIT)
                _last_sse_poll_ms = (time.perf_counter() - t0) * 1000.0
            except Exception as exc:
                err_payload = json.dumps({"error": "service_unavailable", "service": "hbase", "detail": str(exc)})
                yield f"event: error\ndata: {err_payload}\n\n"
                await asyncio.sleep(SSE_POLL_INTERVAL_S * 2)
                continue

            emitted = 0
            for raw in rows:
                item = _normalize_alert(raw)
                if item.scored_at_ms < cursor_ms:
                    continue
                if item.scored_at_ms == cursor_ms and item.row_key in seen_at_cursor:
                    continue
                if item.scored_at_ms > cursor_ms:
                    cursor_ms = item.scored_at_ms
                    seen_at_cursor = {item.row_key}
                else:
                    seen_at_cursor.add(item.row_key)
                event_id = f"{item.scored_at_ms}:{item.row_key}"
                data_json = json.dumps(item.model_dump())
                yield f"id: {event_id}\nevent: alert\ndata: {data_json}\n\n"
                emitted += 1

            now_m = time.monotonic()
            if emitted == 0 and (now_m - last_heartbeat) >= SSE_HEARTBEAT_INTERVAL_S:
                yield f": heartbeat {int(time.time() * 1000)} poll_ms={_last_sse_poll_ms:.1f}\n\n"
                last_heartbeat = now_m
            elif emitted > 0:
                last_heartbeat = now_m

            await asyncio.sleep(SSE_POLL_INTERVAL_S)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/meta/poll-cost")
def api_poll_cost() -> dict[str, float]:
    return {"last_sse_poll_ms": round(_last_sse_poll_ms, 2)}


# Serve built React SPA at / if web/dist exists (single-process demo mode)
if (WEB_DIST_DIR / "assets").is_dir():
    app.mount("/assets", StaticFiles(directory=str(WEB_DIST_DIR / "assets")), name="assets")


@app.get("/{full_path:path}")
def serve_spa(full_path: str) -> Any:
    if full_path.startswith("api/"):
        raise HTTPException(status_code=404, detail="Not found")
    index_file = WEB_DIST_DIR / "index.html"
    if index_file.is_file():
        candidate = WEB_DIST_DIR / full_path
        if full_path and candidate.is_file():
            return FileResponse(str(candidate))
        return FileResponse(str(index_file))
    return {"status": "api_running", "ui": "web/dist not built yet"}
