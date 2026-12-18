"""Pure parts of dashboard/data.py (no HBase/Hive needed)."""

import sys
import unittest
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


if __name__ == "__main__":
    unittest.main()
