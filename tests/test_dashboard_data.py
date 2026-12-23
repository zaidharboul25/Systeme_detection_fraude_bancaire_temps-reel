"""Pure parts of dashboard/data.py (no HBase/Hive needed)."""

import sys
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
import data  # noqa: E402


class PercentileTest(unittest.TestCase):
    def test_empty(self):
        self.assertIsNone(data.percentile([], 0.5))

    def test_values(self):
        v = list(range(1, 101))
        self.assertEqual(data.percentile(v, 0.5), 51)
        self.assertEqual(data.percentile(v, 0.95), 95)
        self.assertEqual(data.percentile([7], 0.95), 7)


class RowTest(unittest.TestCase):
    def test_alert_row_badge_and_mad(self):
        from alert_codec import alert_cells

        tx = {"id_transaction": "t1", "id_client": "C1", "montant": 12.34, "categorie": "x", "canal": "c", "ville": "v",
              "pays": "MA", "ts": "2026-06-04T00:00:00"}
        cells = alert_cells(tx, 0.9, 0.4, 0.5, 1000, 2500)
        row = data._alert_row(b"k", cells)
        self.assertEqual(row["badge"], "🔴 HIGH")
        self.assertAlmostEqual(row["montant_mad"], 12.34)
        self.assertEqual(row["latency_ms"], 1500)



class WhyFlaggedTest(unittest.TestCase):
    PROFILE = {"home_city": "Rabat", "usual_amount": 100.0}

    def test_reasons(self):
        alert = {"pays": "TR", "ville": "Tanger", "ts": "2026-06-30T02:10:00", "montant_mad": 450.0, "canal": "en_ligne"}
        self.assertEqual(data.why_flagged(alert, self.PROFILE),
                         "Paid abroad (TR), away from home city Rabat, at night (02:00), 4x the usual amount, online")

    def test_no_simple_reason(self):
        alert = {"pays": "MA", "ville": "Rabat", "ts": "2026-06-30T14:00:00", "montant_mad": 120.0, "canal": "en_ligne"}
        self.assertEqual(data.why_flagged(alert, self.PROFILE), "Unusual mix of details (no single simple rule)")
        self.assertEqual(data.why_flagged(alert, None), "Unusual mix of details (no single simple rule)")


if __name__ == "__main__":
    unittest.main()


class RiskLevelTest(unittest.TestCase):
    def test_bands_follow_measured_fraud_rate(self):
        bands = [{"from": 0.0, "fraud_rate": 0.001}, {"from": 0.55, "fraud_rate": 0.155}, {"from": 0.65, "fraud_rate": 0.667}]
        with mock.patch.object(data, "calibration", lambda: bands):
            self.assertEqual(data.fraud_chance(0.53), 0.001)
            self.assertEqual(data.risk_level({"proba": 0.53, "severity": "high"}), "Low")
            self.assertEqual(data.risk_level({"proba": 0.6, "severity": "high"}), "Medium")
            self.assertEqual(data.risk_level({"proba": 0.7, "severity": "alert"}), "High")
        with mock.patch.object(data, "calibration", lambda: []):
            self.assertEqual(data.risk_level({"proba": 0.53, "severity": "high"}), "High")
