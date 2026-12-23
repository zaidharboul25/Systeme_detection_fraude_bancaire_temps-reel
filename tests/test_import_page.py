"""Import page: file checks, time shift and the metrics computed from the scorer's answers."""

import sys
import unittest
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
import import_page as ip  # noqa: E402


class ImportPageTest(unittest.TestCase):
    def test_sample_validates_and_shifts_by_whole_weeks(self):
        df, problems = ip.validate(ip.SAMPLE.read_bytes())
        self.assertEqual(problems, [])
        msgs = ip.to_messages(df)
        first_in, first_out = df["ts_parsed"][0], datetime.fromisoformat(msgs[0]["ts"])
        self.assertEqual((first_out - first_in).total_seconds() % (7 * 86400), 0)
        self.assertLess(datetime.fromisoformat(msgs[-1]["ts"]), datetime.now())
        self.assertTrue(all(m["id_transaction"].startswith("SIM-IMP-") and m["simulated"] for m in msgs))

    def test_bad_rows_are_reported(self):
        raw = b"ts,id_client,categorie,montant,ville,is_fraud\nnope,C999999,toys,-3,X,2\n"
        df, problems = ip.validate(raw)
        self.assertIsNone(df)
        self.assertEqual(len(problems), 5)
        self.assertIn("Missing columns", ip.validate(b"a,b\n1,2\n")[1][0])

    def test_metrics(self):
        import pandas as pd
        df = pd.DataFrame({"is_fraud": ["1", "1", "0", "0", "0"]})
        msgs = [{"id_transaction": str(i)} for i in range(5)]
        got = {"0": {"proba": 0.9, "alert": True}, "1": {"proba": 0.2, "alert": False},
               "2": {"proba": 0.5, "alert": True}, "3": {"proba": 0.1, "alert": False}, "4": {"rejected": True}}
        e = ip.evaluate(df, msgs, got)
        self.assertEqual((e["tp"], e["fp"], e["fn"], e["tn"], e["rejected"], e["scored"]), (1, 1, 1, 1, 1, 4))
        self.assertAlmostEqual(e["auc_pr"], (1 + 2 / 3) / 2)  # fraud ranks 1st and 3rd
        self.assertAlmostEqual(e["per_1000"], 500)


if __name__ == "__main__":
    unittest.main()
