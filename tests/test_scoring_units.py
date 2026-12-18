import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "streaming"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import alert_codec  # noqa: E402
from feature_engine import empty_state, process_batch, process_batch_checked  # noqa: E402
from profile_codec import decode_state, encode_state  # noqa: E402
from test_feature_engine import FEATURES, REF, tx  # noqa: E402
from tx_validation import validate_message  # noqa: E402


def good(**over):
    base = {
        "id_transaction": "t1", "ts": "2026-06-04T10:00:00", "id_client": "C000001", "id_commercant": "M1",
        "categorie": "sante", "montant": 10.5, "canal": "mobile", "ville": "Fès", "pays": "MA", "type_carte": "debit",
    }
    base.update(over)
    return json.dumps(base)


class CheckedBatchTest(unittest.TestCase):
    def states(self):
        return {"C000001": empty_state(REF)}

    def test_same_rows_as_unchecked_engine_when_nothing_is_wrong(self):
        txs = [tx(i, i * 40, 10.0 + i) for i in range(12)]
        rows, new_states, rejects = process_batch_checked(self.states(), txs, FEATURES)
        ref_rows, ref_states = process_batch(self.states(), txs, FEATURES)
        self.assertEqual(rejects, [])
        self.assertEqual([r.features for r in rows], [r.features for r in ref_rows])
        self.assertEqual(new_states, ref_states)

    def test_reprocessing_the_same_batch_is_a_no_op(self):
        txs = [tx(i, i * 40, 10.0 + i) for i in range(12)]
        rows, state_once, _ = process_batch_checked(self.states(), txs, FEATURES)
        rows2, state_twice, rejects2 = process_batch_checked(state_once, txs, FEATURES)
        self.assertEqual(rows2, [])
        self.assertEqual([reason for _, reason in rejects2], ["duplicate"] * 12)
        self.assertEqual(state_twice, state_once)
        # and the HBase encoding of both states is byte-identical
        self.assertEqual(encode_state(state_twice["C000001"]), encode_state(state_once["C000001"]))
        self.assertEqual(decode_state(encode_state(state_once["C000001"])), state_once["C000001"])

    def test_duplicate_inside_one_batch_scores_once(self):
        rows, state, rejects = process_batch_checked(self.states(), [tx(1, 0), tx(1, 0), tx(2, 10)], FEATURES)
        self.assertEqual([r.id_transaction for r in rows], ["t0001", "t0002"])
        self.assertEqual([r for _, r in rejects], ["duplicate"])
        self.assertEqual(state["C000001"]["tx_count"], 2)

    def test_old_duplicate_after_newer_events_is_still_a_duplicate_not_out_of_order(self):
        _, state, _ = process_batch_checked(self.states(), [tx(1, 0), tx(2, 500)], FEATURES)
        _, _, rejects = process_batch_checked(state, [tx(1, 0)], FEATURES)
        self.assertEqual([r for _, r in rejects], ["duplicate"])

    def test_out_of_order_and_unknown_client_are_rejected_without_state_change(self):
        _, state, _ = process_batch_checked(self.states(), [tx(1, 1000)], FEATURES)
        rows, new_state, rejects = process_batch_checked(state, [tx(2, 10), tx(3, 20, client="C999999")], FEATURES)
        self.assertEqual(rows, [])
        self.assertEqual(sorted(r for _, r in rejects), ["out_of_order", "unknown_client"])
        self.assertEqual(new_state["C000001"], state["C000001"])

    def test_bad_field_is_a_reject_not_an_exception(self):
        bad = tx(1, 0)
        bad["ts"] = "not a date"
        bad2 = tx(2, 5, montant=-1.0)
        rows, _, rejects = process_batch_checked(self.states(), [bad, bad2, tx(3, 10)], FEATURES)
        self.assertEqual([r.id_transaction for r in rows], ["t0003"])
        self.assertEqual(sorted(r for _, r in rejects), ["bad_field", "bad_field"])

    def test_unknown_model_input_is_a_configuration_error(self):
        with self.assertRaises(KeyError):
            process_batch_checked(self.states(), [tx(1, 0)], FEATURES + ["mystery"])


class ValidationTest(unittest.TestCase):
    def test_valid_message(self):
        parsed, reason = validate_message(good())
        self.assertIsNone(reason)
        self.assertEqual((parsed["montant"], parsed["id_client"]), (10.5, "C000001"))

    def test_reasons(self):
        self.assertEqual(validate_message('{"id_transaction": "x", "ts": "2026-0')[1], "invalid_json")
        self.assertEqual(validate_message("[1, 2]")[1], "invalid_json")
        self.assertEqual(validate_message(good(montant=-239.65))[1], "bad_field")
        self.assertEqual(validate_message(good(montant=0))[1], "bad_field")
        self.assertEqual(validate_message(good(montant="12"))[1], "bad_field")
        self.assertEqual(validate_message(good(montant=True))[1], "bad_field")
        self.assertEqual(validate_message(good(ts="NOT_A_TIMESTAMP"))[1], "bad_field")
        self.assertEqual(validate_message(good(ville=""))[1], "bad_field")
        missing = json.loads(good())
        del missing["ville"]
        self.assertEqual(validate_message(json.dumps(missing))[1], "bad_field")
        self.assertIsNone(validate_message(good(ts="2026-06-04 10:00:00"))[1])


class AlertCodecTest(unittest.TestCase):
    def test_keys_sort_newest_first_and_are_fixed_width(self):
        a = alert_codec.alert_key("C000001", 1780271742, "x")
        b = alert_codec.alert_key("C000001", 1780271743, "x")
        self.assertLess(b, a)
        self.assertEqual(len(a.split(b"#")[1]), 13)
        self.assertLess(alert_codec.live_key(2000, "x"), alert_codec.live_key(1000, "x"))

    def test_cells_roundtrip(self):
        t = {"id_transaction": "t1", "id_client": "C000001", "montant": 166.5, "categorie": "sante", "canal": "mobile",
             "ville": "Fès", "pays": "MA", "ts": "2026-06-04T10:00:00"}
        cells = alert_codec.alert_cells(t, 0.5, 0.41, 0.52, 1000, 1700)
        out = alert_codec.decode_alert(cells)
        self.assertEqual((out["montant_cents"], out["latency_ms"], out["severity"], out["ville"]), (16650, 700, "alert", "Fès"))
        self.assertEqual(alert_codec.decode_alert(alert_codec.alert_cells(t, 0.6, 0.41, 0.52, 1000, 1700))["severity"], "high")


if __name__ == "__main__":
    unittest.main()
