import json
import os
import random
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "streaming"))

from feature_engine import (  # noqa: E402
    compute_client_features,
    empty_state,
    hive_round_float,
    load_feature_names,
    process_batch,
    round_fraction,
)
from profile_codec import decode_state, encode_state  # noqa: E402
from fractions import Fraction  # noqa: E402

with open(os.path.join(ROOT, "ml", "model_v2_metadata.json"), encoding="utf-8") as stream:
    FEATURES = load_feature_names(stream.read())

REF = {"ville": "Fès", "segment": "premium", "date_inscription": "2020-01-01", "age": 35}
BASE = "2026-06-04 10:00:00"


def ts_at(offset_s, base=BASE):
    from datetime import datetime, timedelta

    return (datetime.strptime(base, "%Y-%m-%d %H:%M:%S") + timedelta(seconds=offset_s)).strftime("%Y-%m-%d %H:%M:%S")


def tx(n, offset_s, montant=100.0, ville="Fès", client="C000001", pays="MA"):
    return {
        "id_transaction": f"t{n:04d}",
        "ts": ts_at(offset_s),
        "id_client": client,
        "montant": montant,
        "categorie": "sante",
        "canal": "mobile",
        "ville": ville,
        "pays": pays,
        "type_carte": "debit",
    }


def run(state, txs):
    return compute_client_features(state, txs, FEATURES)


class FeatureEngineTest(unittest.TestCase):
    def test_output_is_exactly_the_metadata_inputs(self):
        rows, _ = run(empty_state(REF), [tx(1, 0)])
        self.assertEqual(list(rows[0].features), FEATURES)
        self.assertEqual(len(FEATURES), 25)
        for forbidden in ("is_fraud", "label", "is_merchant_cat_mismatch", "burst_flag"):
            self.assertNotIn(forbidden, rows[0].features)

    def test_unknown_metadata_feature_is_an_error(self):
        with self.assertRaises(KeyError):
            compute_client_features(empty_state(REF), [tx(1, 0)], FEATURES + ["mystery"])

    def test_first_transaction_cold_start(self):
        rows, state = run(empty_state(REF), [tx(1, 0, montant=166.5, ville="Agadir")])
        f = rows[0].features
        self.assertEqual(f["prior_tx_count"], 0)
        self.assertEqual(f["prior_avg_amount"], 0.0)
        self.assertEqual(f["avg_amount_prev_5"], 0.0)
        self.assertEqual(f["max_amount_prev_5"], 0.0)
        self.assertEqual(f["amount_to_prev5_ratio"], 1.0)
        self.assertEqual(f["time_since_prev_tx_sec"], 999999)
        self.assertEqual(f["is_city_changed_vs_prev"], 0)
        self.assertEqual((f["tx_count_prev_1h"], f["tx_count_prev_24h"], f["distinct_cities_prev_24h"]), (0, 0, 0))
        self.assertEqual(f["is_away_from_home_city"], 1)
        self.assertEqual(f["account_tenure_days"], 2346)
        self.assertEqual((f["age_client"], f["segment_client"], f["hour_of_day"]), (35, "premium", 10))
        self.assertEqual(f["day_of_week"], 5)  # 2026-06-04 is a Thursday -> 5 (1=Sunday)
        self.assertEqual(f["log_montant"], hive_round_float(__import__("math").log(167.5), 6))
        self.assertEqual(state["tx_count"], 1)
        self.assertEqual(state["total_montant"], 166.5)
        self.assertEqual(state["last5"], [16650])

    def test_burst_of_eight_in_one_batch_sees_previous_ones(self):
        amounts = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0]
        cities = ["Fès", "Fès", "Rabat", "Rabat", "Fès", "Tanger", "Fès", "Fès"]
        txs = [tx(i, i * 10, amounts[i], cities[i]) for i in range(8)]
        rows, state = run(empty_state(REF), txs)
        f = [r.features for r in rows]
        self.assertEqual([x["prior_tx_count"] for x in f], list(range(8)))
        self.assertEqual([x["tx_count_prev_1h"] for x in f], list(range(8)))
        self.assertEqual([x["distinct_cities_prev_24h"] for x in f], [0, 1, 1, 2, 2, 2, 3, 3])
        self.assertEqual([x["time_since_prev_tx_sec"] for x in f], [999999] + [10] * 7)
        self.assertEqual([x["is_city_changed_vs_prev"] for x in f], [0, 0, 1, 0, 1, 1, 1, 0])
        # 7th tx (index 6): previous five are 20..60 -> avg 40, max 60 (index 1..5)
        self.assertEqual(f[6]["avg_amount_prev_5"], 40.0)
        self.assertEqual(f[6]["max_amount_prev_5"], 60.0)
        self.assertEqual(f[6]["amount_to_prev5_ratio"], 1.75)
        self.assertEqual(f[7]["prior_avg_amount"], round(sum(amounts[:7]) / 7, 4))
        self.assertEqual(state["last5"], [4000, 5000, 6000, 7000, 8000])

    def test_batch_split_invariance(self):
        rng = random.Random(7)
        txs = [tx(i, i * 37 + rng.randint(0, 30), round(rng.uniform(5, 900), 2), rng.choice(["Fès", "Rabat", "Oujda"]))
               for i in range(60)]
        whole_rows, whole_state = run(empty_state(REF), txs)
        state, split_rows, i = empty_state(REF), [], 0
        while i < len(txs):
            n = rng.randint(1, 9)
            rows, state = run(state, txs[i:i + n])
            split_rows += rows
            i += n
        self.assertEqual([r.features for r in whole_rows], [r.features for r in split_rows])
        self.assertEqual(whole_state, state)

    def test_state_roundtrips_through_hbase_codec_between_batches(self):
        txs = [tx(i, i * 500, 10.0 + i, "Fès" if i % 2 else "Rabat") for i in range(30)]
        whole_rows, _ = run(empty_state(REF), txs)
        state, rows = empty_state(REF), []
        for i in range(0, 30, 4):
            batch_rows, state = run(state, txs[i:i + 4])
            state = decode_state(encode_state(state))
            rows += batch_rows
        self.assertEqual([r.features for r in whole_rows], [r.features for r in rows])

    def test_two_clients_interleaved_in_one_batch(self):
        states = {"C000001": empty_state(REF), "C000002": empty_state(dict(REF, ville="Rabat"))}
        batch = [
            tx(1, 0, 10.0, client="C000001"),
            tx(2, 5, 500.0, "Rabat", client="C000002"),
            tx(3, 10, 20.0, client="C000001"),
            tx(4, 15, 600.0, "Rabat", client="C000002"),
            tx(5, 20, 30.0, client="C000001"),
        ]
        rows, new_states = process_batch(states, list(reversed(batch)), FEATURES)
        self.assertEqual([r.id_transaction for r in rows], ["t0001", "t0002", "t0003", "t0004", "t0005"])
        by_id = {r.id_transaction: r.features for r in rows}
        self.assertEqual(by_id["t0005"]["prior_tx_count"], 2)
        self.assertEqual(by_id["t0005"]["prior_avg_amount"], 15.0)
        self.assertEqual(by_id["t0004"]["prior_tx_count"], 1)
        self.assertEqual(by_id["t0004"]["prior_avg_amount"], 500.0)
        self.assertEqual(by_id["t0004"]["is_away_from_home_city"], 0)
        self.assertEqual(new_states["C000001"]["tx_count"], 3)
        self.assertEqual(new_states["C000002"]["tx_count"], 2)
        self.assertEqual(states["C000001"]["tx_count"], 0)  # inputs are not mutated

    def test_one_hour_window_boundaries(self):
        rows, _ = run(empty_state(REF), [tx(1, 0), tx(2, 3600), tx(3, 3600 + 3601)])
        self.assertEqual(rows[1].features["tx_count_prev_1h"], 1)  # exactly 3600 s ago still counts
        self.assertEqual(rows[2].features["tx_count_prev_1h"], 0)  # tx2 is exactly 3601 s old
        rows, _ = run(empty_state(REF), [tx(1, 0), tx(2, 3601)])
        self.assertEqual(rows[1].features["tx_count_prev_1h"], 0)
        self.assertEqual(rows[1].features["tx_count_prev_24h"], 1)
        self.assertEqual(rows[1].features["prior_tx_count"], 1)

    def test_twenty_four_hour_window_boundaries_and_expiry(self):
        rows, state = run(empty_state(REF), [tx(1, 0, ville="Rabat"), tx(2, 86400), tx(3, 86400 + 86401)])
        self.assertEqual(rows[1].features["tx_count_prev_24h"], 1)  # exactly 86400 s counts
        self.assertEqual(rows[1].features["distinct_cities_prev_24h"], 1)
        self.assertEqual(rows[2].features["tx_count_prev_24h"], 0)  # tx1 is 172801 s old, tx2 is 86401 s old
        self.assertEqual(rows[2].features["distinct_cities_prev_24h"], 0)
        self.assertEqual(rows[2].features["prior_tx_count"], 2)  # row-based features ignore age
        self.assertEqual(state["recent"], [(state["last_ts"], "Fès")])  # expired events pruned

    def test_same_second_events_are_excluded_from_time_windows_but_not_row_windows(self):
        rows, _ = run(empty_state(REF), [tx(1, 0, 10.0), tx(2, 0, 30.0)])
        f = rows[1].features
        self.assertEqual((f["tx_count_prev_1h"], f["tx_count_prev_24h"], f["distinct_cities_prev_24h"]), (0, 0, 0))
        self.assertEqual((f["prior_tx_count"], f["time_since_prev_tx_sec"], f["avg_amount_prev_5"]), (1, 0, 10.0))

    def test_last5_window_ignores_age_and_keeps_only_five(self):
        txs = [tx(i, i * 90000, float(i + 1)) for i in range(7)]  # one per 25 h
        rows, state = run(empty_state(REF), txs)
        self.assertEqual(rows[6].features["avg_amount_prev_5"], 4.0)  # amounts 2..6
        self.assertEqual(rows[6].features["max_amount_prev_5"], 6.0)
        self.assertEqual(rows[6].features["tx_count_prev_24h"], 0)
        self.assertEqual(state["last5"], [300, 400, 500, 600, 700])

    def test_empty_state_is_an_error_not_a_guess(self):
        with self.assertRaises(ValueError):
            run({}, [tx(1, 0)])
        with self.assertRaises(ValueError):
            run(None, [tx(1, 0)])

    def test_out_of_order_event_is_rejected(self):
        _, state = run(empty_state(REF), [tx(1, 100)])
        with self.assertRaises(ValueError):
            run(state, [tx(2, 50)])

    def test_invalid_amount_is_rejected(self):
        for bad in (0.0, -5.0, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                run(empty_state(REF), [tx(1, 0, montant=bad)])

    def test_hive_half_up_rounding(self):
        self.assertEqual(round_fraction(Fraction(12345125, 100000), 4), 123.4513)  # exact tie rounds up
        self.assertEqual(hive_round_float(0.00005, 4), 0.0001)
        self.assertEqual(hive_round_float(2.5e-05, 4), 0.0)

    def test_prior_avg_mirrors_hive_double_accumulation_on_exact_ties(self):
        # C000850 in the dataset: 8 prior amounts, exact mean 301.94125 (a tie at 4 decimals).
        # Hive accumulates doubles, gets 301.94124999999997 and rounds down to 301.9412.
        amounts = [23.48, 173.54, 60.66, 1416.56, 91.11, 277.97, 93.43, 278.78]
        rows, _ = run(empty_state(REF), [tx(i, i * 10, a) for i, a in enumerate(amounts)] + [tx(8, 100, 86.2)])
        self.assertEqual(rows[8].features["prior_avg_amount"], 301.9412)
        # an exact tie whose double sum is not below it rounds up: 100*7 + 287.61 -> 987.61 / 8
        amounts = [100.0] * 7 + [287.61]
        rows, _ = run(empty_state(REF), [tx(i, i * 10, a) for i, a in enumerate(amounts)] + [tx(8, 100, 5.0)])
        self.assertEqual(rows[8].features["prior_avg_amount"], hive_round_float(sum(amounts) / 8, 4))

    def test_codec_roundtrip_with_cold_start_and_accents(self):
        state = empty_state(dict(REF, ville="Fès"))
        self.assertEqual(decode_state({k: v for k, v in encode_state(state).items() if not k.startswith(b"stats")}), state)
        _, state = run(state, [tx(1, 0, 12.34, "Fès"), tx(2, 60, 56.78, "Marrakech")])
        self.assertEqual(decode_state(encode_state(state)), state)


if __name__ == "__main__":
    unittest.main()
