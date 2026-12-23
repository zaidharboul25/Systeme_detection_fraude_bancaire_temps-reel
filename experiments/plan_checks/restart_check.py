"""Plan check 3, restart: stop the live scorer in the middle of a stream and start it again; it must resume from its
Kafka checkpoint, so no payment is lost and none is counted twice.

Sends simulated payments (ids SIM-...) at a steady rate from the host. After --stop-at seconds it stops the scorer
through the Demo controls API, waits --down seconds (payments keep arriving in Kafka), then starts it again with the
same model. Afterwards it compares what was sent with the scorer's answers on Kafka sim_results and with its
cumulative counters in HBase (GET /api/kpis): lost = sent but never answered; repeated = answered more than once
(a batch replayed after the restart); counted = increase of the scorer's 'scored' counter.

python experiments/plan_checks/restart_check.py [--n 1500] [--rate 20] [--stop-at 20] [--down 30]
"""

from __future__ import annotations

import argparse
import os
import subprocess
import json
import random
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import httpx
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "generator"))
import simulate  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=1500)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--stop-at", type=float, default=20)
    ap.add_argument("--down", type=float, default=30)
    ap.add_argument("--hard", action="store_true", help="kill -9 the scorer (a crash) instead of a normal stop")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    random.seed(11)
    api = httpx.Client(base_url=a.api, timeout=120)
    model = api.get("/api/control/status").json()["model"]
    before = api.get("/api/kpis").json()
    world = simulate.load_world()
    producer = KafkaProducer(bootstrap_servers=["localhost:9092"], key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode())
    consumer = KafkaConsumer(bootstrap_servers=["localhost:9092"], enable_auto_commit=False,
                             value_deserializer=lambda v: json.loads(v))
    tp = TopicPartition("sim_results", 0)
    consumer.assign([tp])
    consumer.seek(tp, consumer.end_offsets([tp])[tp])
    sent: set[str] = set()
    answers: Counter = Counter()
    done = threading.Event()

    def read_results() -> None:
        while not done.is_set():
            for batch in consumer.poll(timeout_ms=500).values():
                for m in batch:
                    if m.value.get("id_transaction") in sent:
                        answers[m.value["id_transaction"]] += 1

    threading.Thread(target=read_results, daemon=True).start()
    events, t0 = [], time.time()
    stopped = restarted = False
    for _ in range(a.n):
        now = time.time() - t0
        if not stopped and now >= a.stop_at:
            if a.hard:
                subprocess.run(["docker", "exec", "fraud-spark", "pkill", "-9", "-f", "fraud_scorer.py"],
                               env={**os.environ, "MSYS_NO_PATHCONV": "1"})
            else:
                api.post("/api/control/scorer/stop")
            events.append(f"{now:.0f} s: scorer {'killed (kill -9)' if a.hard else 'stopped'} after {len(sent)} payments sent")
            stopped = True
        if stopped and not restarted and now >= a.stop_at + a.down:
            api.post("/api/control/scorer/start", params={"model": model})
            events.append(f"{now:.0f} s: scorer started again ({model}) after {len(sent)} payments sent")
            restarted = True
        p = simulate.normal_payment(world)
        sent.add(p["id_transaction"])
        producer.send("transactions", key=p["id_client"], value=p)
        time.sleep(1 / a.rate)
    producer.flush()
    events.append(f"{time.time() - t0:.0f} s: all {len(sent)} payments sent")
    end = time.time() + 240
    while time.time() < end and len(answers) < len(sent):
        time.sleep(2)
    time.sleep(10)
    done.set()
    after = api.get("/api/kpis").json()
    out = {
        "mode": "kill -9" if a.hard else "stop", "model": model, "sent": len(sent), "answered": len(answers), "lost": len(sent) - len(answers),
        "answered_twice_or_more": sum(1 for c in answers.values() if c > 1),
        "scored_counter_increase": after["scored"] - before["scored"],
        "duplicate_rejects_increase": after["rejects"].get("duplicate", 0) - before["rejects"].get("duplicate", 0),
        "events": events, "caught_up_after_s": round(time.time() - t0), "measured_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    Path(a.out or ROOT / "data" / "eval" / f"restart_check{'_hard' if a.hard else ''}.json").write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
