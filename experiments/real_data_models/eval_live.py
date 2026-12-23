"""Score the live replay: AUC-PR, alerts per 1,000, precision, recall, risk-label accuracy, and (xgb) live vs offline scores.

First dump the live scores (inside fraud-spark):
  docker exec fraud-spark spark-submit /workspace/experiments/real_data_models/eval_live.py --dump /workspace/data/eval/scored_<model>.csv
Then on the host (experiments venv):
  .venv/Scripts/python eval_live.py --model xgb|rf
"""

import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1] if len(HERE.parents) > 1 else HERE  # /tmp copy inside fraud-spark only dumps


def dump(out: str) -> None:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("eval-dump").getOrCreate()
    df = spark.read.parquet("hdfs://namenode:9000/datalake/gold/scored_transactions")
    df.select("id_transaction", "fraud_probability").coalesce(1).write.mode("overwrite").option("header", True).csv("file://" + out + ".dir")
    spark.stop()


def evaluate(model: str) -> None:
    import numpy as np
    import pandas as pd
    from sklearn.metrics import average_precision_score
    scored = pd.concat(pd.read_csv(p) for p in (ROOT / "data" / "eval" / f"scored_{model}.csv.dir").glob("part-*.csv"))
    labels = pd.read_csv(ROOT / "data" / "eval" / "replay_labels.csv")
    d = labels.merge(scored.drop_duplicates("id_transaction"), on="id_transaction", how="left")
    missing = int(d["fraud_probability"].isna().sum())
    d = d.dropna(subset=["fraud_probability"])
    y, p = d["is_fraud"].to_numpy(), d["fraud_probability"].to_numpy()
    meta = json.loads((ROOT / (f"models/{model}/metadata.json" if model != "rf" else "ml/model_v2_metadata.json")).read_text())
    thr = float(meta["threshold"])
    alert = p >= thr
    tp, fp = int((alert & (y == 1)).sum()), int((alert & (y == 0)).sum())
    out = {"model": model, "payments": len(d), "unscored": missing, "frauds": int(y.sum()), "threshold": thr,
           "auc_pr": round(float(average_precision_score(y, p)), 4) if y.any() else None, "alerts": tp + fp, "tp": tp, "fp": fp,
           "alerts_per_1000": round(1000 * (tp + fp) / len(d), 2), "precision": round(tp / max(tp + fp, 1), 3),
           "recall": round(tp / max(int(y.sum()), 1), 3)}
    cal = json.loads((ROOT / (f"models/{model}/calibration.json" if model != "rf" else "ml/model_v2_calibration.json")).read_text())["bands"]
    froms = [b["from"] for b in cal]
    chance = np.array([cal[max(i for i, f in enumerate(froms) if f <= s)]["fraud_rate"] for s in p])
    level = np.where(chance >= 0.5, "High", np.where(chance >= 0.15, "Medium", "Low"))
    out["labels"] = {lv: {"alerts": int((alert & (level == lv)).sum()), "real_fraud": int((alert & (level == lv) & (y == 1)).sum())}
                     for lv in ("High", "Medium", "Low")}
    if model != "rf":
        out["live_vs_offline"] = offline_check(d, model)
    print(json.dumps(out, indent=1))
    (ROOT / "data" / "eval" / f"live_metrics_{model}.json").write_text(json.dumps(out, indent=1))


def offline_check(d, model: str) -> dict:
    """Recompute every test payment's score offline from the CSVs (same feature code, same model) and compare."""
    import csv
    import numpy as np
    sys.path.insert(0, str(HERE / ".xgb21"))
    sys.path.insert(0, str(ROOT / "streaming"))
    import xgboost
    import xgb_features as xf
    raw = ROOT / "data" / "raw"
    statics = {r["id_client"]: xf.static_from_row(r) for r in csv.DictReader(open(raw / "clients_xgb.csv", encoding="utf-8"))}
    rows = sorted(csv.DictReader(open(raw / "transactions_50000.csv", encoding="utf-8")), key=lambda r: (r["ts"], r["id_transaction"]))
    states, ids, matrix = {}, [], []
    for r in rows:
        st, s = statics[r["id_client"]], states.setdefault(r["id_client"], xf.empty_state())
        args = (r["ts"], float(r["montant"]), r["categorie"], float(r["merch_lat"]), float(r["merch_long"]))
        if r["ts"][:10] >= "2026-06-04":
            ids.append(r["id_transaction"])
            matrix.append(xf.features(s, st, *args))
        xf.update(s, st, *args)
    off = dict(zip(ids, xgboost.Booster(model_file=str(ROOT / f"models/{model}/model.json")).inplace_predict(np.array(matrix, dtype=float))))
    diff = np.abs(d["fraud_probability"].to_numpy() - np.array([off[i] for i in d["id_transaction"]]))
    return {"compared": int(len(diff)), "max_abs_diff": float(diff.max()), "over_1e-4": int((diff > 1e-4).sum())}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dump")
    ap.add_argument("--model", choices=["xgb", "rf", "rf24"])
    a = ap.parse_args()
    dump(a.dump) if a.dump else evaluate(a.model)
