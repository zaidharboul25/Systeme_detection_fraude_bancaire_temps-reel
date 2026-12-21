"""Unit and live-stack integration tests for the read-only FastAPI backend (Step R0)."""

from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

import api.main as api_main


def _sample_alert(tx_id: str, scored_at_ms: int, severity: str = "high") -> dict:
    return {
        "row_key": f"{9999999999999 - scored_at_ms:013d}#{tx_id}",
        "id_transaction": tx_id,
        "ts": "2026-06-15T12:00:00",
        "id_client": "C000123",
        "id_commercant": "M00010",
        "categorie": "electronique",
        "montant_cents": 150000,
        "montant_mad": 1500.0,
        "canal": "en_ligne",
        "ville": "Casablanca",
        "pays": "FR",
        "type_carte": "credit",
        "fraud_probability": 0.72,
        "threshold": 0.413553,
        "severity": severity,
        "badge": "🔴 HIGH" if severity == "high" else "🟠 ALERT",
        "kafka_ts_ms": scored_at_ms - 800,
        "scored_at_ms": scored_at_ms,
        "latency_ms": 800,
    }


class ApiUnitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = TestClient(api_main.app)
        api_main._hive_cache.clear()

    def test_alerts_clamps_limit_and_schema(self) -> None:
        sample = [_sample_alert("tx-1", 1700000001000)]
        with patch.object(api_main.dash_data, "latest_alerts", return_value=sample) as mock_fn:
            r_high = self.client.get("/api/alerts?limit=9999&severity=high")
            self.assertEqual(r_high.status_code, 200)
            body = r_high.json()
            self.assertEqual(body["limit"], 200)
            self.assertEqual(body["count"], 1)
            self.assertEqual(body["items"][0]["id_transaction"], "tx-1")
            mock_fn.assert_called_once()
            self.assertEqual(mock_fn.call_args.kwargs["limit"], 200)

            r_low = self.client.get("/api/alerts?limit=-5&severity=all")
            self.assertEqual(r_low.status_code, 200)
            self.assertEqual(r_low.json()["limit"], 1)

    def test_client_profile_decodes_binary_cells(self) -> None:
        from feature_engine import empty_state
        from profile_codec import encode_state

        ref = {"ville": "Tétouan", "segment": "jeune", "date_inscription": "2024-05-01", "age": 31}
        cells = encode_state({**empty_state(ref), "tx_count": 3, "total_montant": 301.5, "last_ts": 1780000000,
                              "last_ville": "Rabat", "last5": [100, 200, 300]})
        with patch.object(api_main.dash_data.Hbase, "call", return_value=cells):
            profile = api_main._read_client_profile(api_main.dash_data.connect(), "C000001")
        self.assertEqual((profile.ville, profile.age, profile.tx_count, profile.total_montant, profile.last_ts_epoch),
                         ("Tétouan", 31, 3, 301.5, 1780000000))

    def test_alerts_invalid_severity_rejected(self) -> None:
        resp = self.client.get("/api/alerts?severity=bogus")
        self.assertEqual(resp.status_code, 422)

    def test_kpis_schema(self) -> None:
        fake_kpis = {
            "alerts_per_min": 5,
            "alerts_5min": 20,
            "p50_ms": 950.0,
            "p95_ms": 1800.0,
            "scored": 1000,
            "alerts_total": 42,
            "rows_in": 1010,
            "rejects": {"invalid_json": 2, "bad_field": 1, "unknown_client": 0, "out_of_order": 0, "duplicate": 7},
        }
        with patch.object(api_main.dash_data, "kpis", return_value=fake_kpis), patch.object(
            api_main.dash_data, "scorer_metrics", return_value={"updated_ms": 1700000000000}
        ):
            resp = self.client.get("/api/kpis")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["alerts_per_min"], 5)
            self.assertEqual(body["p95_ms"], 1800.0)
            self.assertEqual(body["updated_ms"], 1700000000000)

    def test_hbase_down_returns_503_with_service_name(self) -> None:
        with patch.object(api_main.dash_data, "latest_alerts", side_effect=ConnectionRefusedError("down")):
            resp = self.client.get("/api/alerts")
            self.assertEqual(resp.status_code, 503)
            body = resp.json()
            self.assertEqual(body["service"], "hbase")
            self.assertIn("hbase", body["detail"].lower())

        with patch.object(api_main.dash_data, "kpis", side_effect=ConnectionRefusedError("down")):
            resp = self.client.get("/api/kpis")
            self.assertEqual(resp.status_code, 503)
            self.assertEqual(resp.json()["service"], "hbase")

    def test_client_history_and_limit_clamp(self) -> None:
        sample = [_sample_alert("tx-c1", 1700000002000)]
        with patch.object(api_main.dash_data, "client_history", return_value=sample), patch.object(
            api_main, "_read_client_profile", return_value=None
        ):
            resp = self.client.get("/api/clients/C000123/history?limit=5000")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["id_client"], "C000123")
            self.assertEqual(body["limit"], 200)
            self.assertEqual(body["count"], 1)

    def test_indicators_cache_ttl(self) -> None:
        fake_rows = [{"day": "2026-06-04", "tx_count": 200, "total_montant": 50000.0}]
        with patch.object(api_main.dash_data, "hive_query", return_value=fake_rows) as mock_hive:
            r1 = self.client.get("/api/indicators/daily")
            self.assertEqual(r1.status_code, 200)
            self.assertFalse(r1.json()["cached"])
            r2 = self.client.get("/api/indicators/daily")
            self.assertEqual(r2.status_code, 200)
            self.assertTrue(r2.json()["cached"])
            self.assertEqual(mock_hive.call_count, 1)

        r404 = self.client.get("/api/indicators/unknown")
        self.assertEqual(r404.status_code, 404)

    def test_model_endpoint_and_pr_curve(self) -> None:
        resp = self.client.get("/api/model")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["model_version"], "v2")
        self.assertTrue(body["active_model"])
        self.assertEqual(body["feature_count"], 25)
        self.assertIn("high_severity_threshold", body)
        self.assertIn("limits_markdown", body)

        img = self.client.get("/api/model/pr-curve")
        self.assertEqual(img.status_code, 200)
        self.assertEqual(img.headers["content-type"], "image/png")

    def test_evaluation_endpoint_mocked(self) -> None:
        injected = [
            {"id_client": "C1", "id_transaction": "tx-hit"},
            {"id_client": "C2", "id_transaction": "tx-miss"},
        ]

        class FakeTable:
            def scan(self, row_prefix=b"", columns=None, limit=500):
                if row_prefix == b"C1#":
                    return [(b"C1#1", {b"tx:id_transaction": b"tx-hit"})]
                return []

        class FakeConn:
            def table(self, name):
                return FakeTable()

        with patch.object(api_main.dash_data, "injected_frauds", return_value=injected), patch.object(
            api_main, "get_hbase", return_value=FakeConn()
        ):
            resp = self.client.get("/api/evaluation")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["detected"], 1)
            self.assertEqual(body["total"], 2)
            self.assertEqual(body["missed"][0]["id_transaction"], "tx-miss")

    def test_sse_dedup_on_last_event_id(self) -> None:
        a1 = _sample_alert("tx-1", 1700000001000)
        a2 = _sample_alert("tx-2", 1700000002000)
        cursor_id = f"{a1['scored_at_ms']}:{a1['row_key']}"
        calls = {"n": 0}

        async def _disconnect_after_one(self_req) -> bool:
            calls["n"] += 1
            return calls["n"] > 1

        with patch.object(api_main, "_fetch_alerts_after", return_value=[a1, a2]), patch(
            "starlette.requests.Request.is_disconnected", _disconnect_after_one
        ):
            resp = self.client.get("/api/stream/alerts", headers={"Last-Event-ID": cursor_id})
        self.assertEqual(resp.status_code, 200)
        data_lines = [line[6:] for line in resp.text.splitlines() if line.startswith("data: ")]
        self.assertEqual(len(data_lines), 1)
        self.assertEqual(json.loads(data_lines[0])["id_transaction"], "tx-2")


class ApiLiveIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = TestClient(api_main.app)

    def test_pipeline_status_live(self) -> None:
        resp = self.client.get("/api/pipeline/status")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        names = {s["name"] for s in body["services"]}
        self.assertEqual(names, {"hdfs", "kafka", "hbase", "hive", "scorer"})
        by_name = {s["name"]: s for s in body["services"]}
        self.assertEqual(by_name["hdfs"]["status"], "ok")
        self.assertEqual(by_name["kafka"]["status"], "ok")
        self.assertEqual(by_name["hbase"]["status"], "ok")


if __name__ == "__main__":
    unittest.main()
