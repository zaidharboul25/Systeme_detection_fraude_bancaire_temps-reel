"""Pydantic response schemas for the read-only fraud detection API."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class AlertItem(BaseModel):
    row_key: str
    id_transaction: str
    ts: str | None = None
    id_client: str
    id_commercant: str | None = None
    categorie: str | None = None
    montant_cents: int = 0
    montant_mad: float = 0.0
    canal: str | None = None
    ville: str | None = None
    pays: str | None = None
    type_carte: str | None = None
    fraud_probability: float = 0.0
    threshold: float = 0.0
    severity: str = "alert"
    badge: str = ""
    kafka_ts_ms: int | None = None
    scored_at_ms: int = 0
    latency_ms: int = 0


class AlertsResponse(BaseModel):
    items: list[AlertItem]
    limit: int
    severity: str
    count: int


class KpisResponse(BaseModel):
    alerts_per_min: int
    alerts_5min: int
    p50_ms: float | None = None
    p95_ms: float | None = None
    scored: int
    alerts_total: int
    rows_in: int
    rejects: dict[str, int]
    updated_ms: int = 0


class ClientProfileSummary(BaseModel):
    id_client: str
    ville: str | None = None
    segment: str | None = None
    date_inscription: str | None = None
    age: int | None = None
    tx_count: int = 0
    total_montant: float = 0.0
    last_ts_epoch: int | None = None
    last_ville: str | None = None


class ClientHistoryResponse(BaseModel):
    id_client: str
    limit: int
    count: int
    profile: ClientProfileSummary | None = None
    alerts: list[AlertItem]


class IndicatorResponse(BaseModel):
    name: str
    cached: bool
    ttl_seconds: int
    count: int
    rows: list[dict[str, Any]]


class ModelInfoResponse(BaseModel):
    model_version: str
    model_family: str
    pipeline_hdfs_path: str
    active_model: bool
    threshold: float
    high_severity_threshold: float
    feature_count: int
    features: list[str]
    temporal_split: dict[str, Any]
    validation_auc_pr: float | None = None
    test_metrics: dict[str, Any]
    high_severity_test_metrics: dict[str, Any]
    operating_points: list[dict[str, Any]] = Field(default_factory=list)
    limits_markdown: str = ""
    pr_curve_url: str = "/api/model/pr-curve"
    training_code_git_hash: str | None = None


class ServiceStatus(BaseModel):
    name: str
    status: str  # "ok" | "failed"
    latency_ms: float
    detail: str = ""


class PipelineStatusResponse(BaseModel):
    overall: str  # "ok" | "degraded"
    checked_at_ms: int
    services: list[ServiceStatus]
    scorer: dict[str, Any]


class EvaluationResponse(BaseModel):
    detected: int
    total: int
    detection_rate: float
    missed: list[dict[str, Any]]
    precision_summary: dict[str, int] | None = None
