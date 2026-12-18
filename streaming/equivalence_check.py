"""Compare what the streaming job produced (HBase alertes, scored Parquet, Kafka alertes) with the batch scoring of /models/v2."""

from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ml"))

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

from alert_codec import decode_alert
from profile_io import HDFS, connect
from train import load_joined

LABELS_PATH = f"{HDFS}/datalake/raw/labels/train_labels.csv"
SCORED_PATH = f"{HDFS}/datalake/gold/scored_transactions"
prob1 = F.udf(lambda v: float(v[1]), T.DoubleType())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--first-day", default="2026-06-04")
    parser.add_argument("--last-day", default="2026-06-30")
    parser.add_argument("--offsets", default="/workspace/data/eval/scorer_start_offsets.json")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("equivalence-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    metadata = json.loads("\n".join(r["value"] for r in spark.read.text(f"{HDFS}/models/v2/metadata.json").collect()))
    threshold = float(metadata["threshold"])

    # streaming side
    table = connect().table("alertes")
    stream_alerts = {}
    for _, cells in table.scan(columns=[b"tx", b"score"]):
        row = decode_alert(cells)
        stream_alerts[row["id_transaction"]] = row
    scored = spark.read.parquet(SCORED_PATH).filter(f"dt >= '{args.first_day}' AND dt <= '{args.last_day}'")
    n_scored, n_scored_distinct = scored.count(), scored.select("id_transaction").distinct().count()

    # batch side: gold (Hive) features of the same period through /models/v2
    model = PipelineModel.load(f"{HDFS}/models/v2")
    batch = (
        load_joined(spark)
        .filter(F.to_date("event_ts").between(F.lit(args.first_day), F.lit(args.last_day)))
        .cache()
    )
    batch_scored = model.transform(batch).select("id_transaction", "label", prob1("probability").alias("p_batch")).cache()
    n_batch = batch_scored.count()
    batch_alert_ids = {r["id_transaction"] for r in batch_scored.filter(F.col("p_batch") >= threshold).collect()}
    labels = {r["id_transaction"]: int(r["label"]) for r in batch_scored.collect()}

    stream_ids = set(stream_alerts)
    tp = sum(1 for i in stream_ids if labels.get(i) == 1)
    fp = len(stream_ids) - tp
    positives = sum(labels.values())
    fn = positives - tp
    recall, precision = tp / positives, tp / len(stream_ids) if stream_ids else 0.0
    print(f"threshold={threshold}  period={args.first_day}..{args.last_day}")
    print(f"rows: batch-scored={n_batch}  streaming scored (Parquet)={n_scored} distinct={n_scored_distinct}")
    print(f"STREAMING  alerts={len(stream_ids)} TP={tp} FP={fp} FN={fn} recall={recall:.6f} precision={precision:.6f} "
          f"alerts/1000={len(stream_ids) / n_scored * 1000:.2f}")
    b_tp = sum(1 for i in batch_alert_ids if labels.get(i) == 1)
    print(f"BATCH      alerts={len(batch_alert_ids)} TP={b_tp} FP={len(batch_alert_ids) - b_tp} FN={positives - b_tp} "
          f"recall={b_tp / positives:.6f} precision={b_tp / len(batch_alert_ids):.6f} alerts/1000={len(batch_alert_ids) / n_batch * 1000:.2f}")
    only_stream, only_batch = stream_ids - batch_alert_ids, batch_alert_ids - stream_ids
    print(f"alerted-id diff: only_in_streaming={len(only_stream)} only_in_batch={len(only_batch)} total_diff={len(only_stream) + len(only_batch)}")

    p_stream = {r["id_transaction"]: r["fraud_probability"] for r in scored.select("id_transaction", "fraud_probability").collect()}
    max_diff = max(abs(p_stream[r["id_transaction"]] - r["p_batch"]) for r in batch_scored.collect() if r["id_transaction"] in p_stream)
    missing = n_batch - len(set(p_stream) & set(labels))
    print(f"all-row probability: max |stream - batch| = {max_diff:.3e}; batch rows missing from streaming output = {missing}")

    offsets = json.load(open(args.offsets))["alertes"]
    topic = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", "alertes")
             .option("startingOffsets", json.dumps({"alertes": offsets})).option("endingOffsets", "latest").load()
             .select(F.get_json_object(F.col("value").cast("string"), "$.id_transaction").alias("id")).cache())
    print(f"Kafka alertes topic since reset: messages={topic.count()} distinct ids={topic.distinct().count()} "
          f"ids not in HBase alertes={topic.filter(~F.col('id').isin(list(stream_ids))).count() if stream_ids else 0}")
    ok = (not only_stream and not only_batch and missing == 0 and n_scored == n_scored_distinct == n_batch)
    print("EQUIVALENCE:", "PASS" if ok else "FAIL")
    spark.stop()
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
