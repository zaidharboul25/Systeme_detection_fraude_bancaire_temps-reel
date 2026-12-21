"""dashboard/app.py run headless with the HBase reads stubbed: overview and client lookup render without errors."""

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import data  # noqa: E402

ALERT = {"severity": "high", "ts": "2026-06-30T02:10:00", "id_client": "C000988", "categorie": "voyage", "canal": "en_ligne",
         "ville": "Tanger", "pays": "TR", "montant_mad": 450.0, "proba": 0.9, "id_transaction": "t1"}
PROFILE = {"home_city": "Rabat", "age": 40, "segment": "standard", "client_since": "2025-01-01", "payments": 8,
           "usual_amount": 100.0, "last_amounts": [90.0, 110.0], "last_city": "Tanger", "last_ts": 1782853194}
KPIS = {"alerts_per_min": 0, "scored": 200, "alerts_total": 1, "p50_ms": None, "p95_ms": None, "rejects": {}}


def stubs():
    return [patch.object(data, "latest_alerts", return_value=[ALERT]), patch.object(data, "kpis", return_value=KPIS),
            patch.object(data, "scorer_metrics", return_value={"updated_ms": 1797796486392}),
            patch.object(data, "client_profile", side_effect=lambda c, cid: PROFILE if cid == "C000988" else None),
            patch.object(data, "client_history", side_effect=lambda c, cid, n: [ALERT] if cid == "C000988" else [])]


class DashboardTest(unittest.TestCase):
    def setUp(self) -> None:
        for p in stubs():
            p.start()
            self.addCleanup(p.stop)

    def test_overview(self) -> None:
        app = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=30).run()
        self.assertEqual([e.value for e in app.exception], [])
        self.assertEqual([m.label for m in app.metric][:3], ["Payments checked", "Payments flagged", "Share flagged"])
        self.assertEqual(app.metric[2].value, "0.5%")

    def test_client_lookup(self) -> None:
        def client_page_only():
            import app as dashboard_app  # noqa: F401 (the test puts dashboard/ on sys.path)

            dashboard_app.client_page()

        app = AppTest.from_function(client_page_only, default_timeout=30).run()
        for typed, found in (("c000988", True), ("C999999", False)):
            app.text_input[0].set_value(typed).run()
            self.assertEqual([e.value for e in app.exception], [])
            infos = [i.value for i in app.info]
            self.assertEqual(any("No client" in i for i in infos), not found)
            if found:
                self.assertIn("Rabat", [m.value for m in app.metric])


if __name__ == "__main__":
    unittest.main()
