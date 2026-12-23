"""Plan check 2, latency: how long a payment takes from entering Kafka to being scored, stored and visible.

Sends simulated payments (ids SIM-..., so the main metrics never see them) at a steady rate, from the host to Kafka
localhost:9092, with a share of fraud-like ones so alerts are raised. Measures, per payment:
  - scored:      send -> the scorer's answer on Kafka sim_results (sent just before the HBase write)
  - stored:      latency_ms the scorer writes in the HBase alert row (Kafka timestamp -> alert row committed)
  - API visible: send -> the alert appears in GET /api/alerts (what the dashboard reads, refreshed every 2 s)
Run with the scorer idle (no replay), so the numbers are the steady-state path, not a backlog.

python experiments/plan_checks/latency_check.py [--n 300] [--rate 5] [--fraud-share 0.15] [--out data/eval/latency_check.json]
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from pathlib import Path

import httpx
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "generator"))
import simulate  # noqa: E402


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    return round(v[min(len(v) - 1, int(round(q * (len(v) - 1))))], 3)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=300)
    ap.add_argument("--rate", type=float, default=5)
    ap.add_argument("--fraud-share", type=float, default=0.15)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--out", default=str(ROOT / "data" / "eval" / "latency_check.json"))
    a = ap.parse_args()
    random.seed(7)
    world = simulate.load_world()
    producer = KafkaProducer(bootstrap_servers=["localhost:9092"], key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode(), linger_ms=0)
    consumer = KafkaConsumer(bootstrap_servers=["localhost:9092"], enable_auto_commit=False,
                             value_deserializer=lambda v: json.loads(v))
    tp = TopicPartition("sim_results", 0)
    consumer.assign([tp])
    consumer.seek(tp, consumer.end_offsets([tp])[tp])

    sent: dict[str, float] = {}
    answered: dict[str, tuple[float, dict]] = {}
    visible: dict[str, tuple[float, int]] = {}
    done = threading.Event()

    def read_results() -> None:
        while not done.is_set():
            for batch in consumer.poll(timeout_ms=200).values():
                now = time.time()
                for m in batch:
                    answered.setdefault(m.value.get("id_transaction"), (now, m.value))

    def poll_api() -> None:
        with httpx.Client(timeout=5) as c:
            while not done.is_set():
                try:
                    for it in c.get(f"{a.api}/api/alerts", params={"severity": "all", "limit": 100}).json()["items"]:
                        if it["id_transaction"] in sent and it["id_transaction"] not in visible:
                            visible[it["id_transaction"]] = (time.time(), it["latency_ms"])
                except Exception:
                    pass
                time.sleep(0.25)

    threads = [threading.Thread(target=read_results, daemon=True), threading.Thread(target=poll_api, daemon=True)]
    for t in threads:
        t.start()
    for _ in range(a.n):
        p = simulate.fraud_like_payment(world) if random.random() < a.fraud_share else simulate.normal_payment(world)
        sent[p["id_transaction"]] = time.time()
        producer.send("transactions", key=p["id_client"], value=p)
        producer.flush()
        time.sleep(1 / a.rate)
    end = time.time() + 30
    while time.time() < end and len(answered) < len(sent):
        time.sleep(1)
    time.sleep(5)  # last API poll for alerts scored at the end
    done.set()

    scored = [answered[i][0] - t for i, t in sent.items() if i in answered and "proba" in answered[i][1]]
    alerts = [i for i in sent if i in answered and answered[i][1].get("alert")]
    api = [visible[i][0] - sent[i] for i in alerts if i in visible]
    stored = [visible[i][1] / 1000 for i in alerts if i in visible]
    out = {
        "sent": len(sent), "answered": len(answered), "alerts": len(alerts), "alerts_seen_in_api": len(api),
        "rate_per_s": a.rate, "model": next((v[1].get("model") for v in answered.values() if v[1].get("model")), None),
        "scored_s": {"p50": pct(scored, 0.5), "p95": pct(scored, 0.95), "max": pct(scored, 1.0)},
        "stored_in_hbase_s": {"p50": pct(stored, 0.5), "p95": pct(stored, 0.95), "max": pct(stored, 1.0)},
        "visible_in_api_s": {"p50": pct(api, 0.5), "p95": pct(api, 0.95), "max": pct(api, 1.0)},
        "under_5s_in_api": f"{sum(x < 5 for x in api)} of {len(api)}",
        "measured_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    Path(a.out).write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
