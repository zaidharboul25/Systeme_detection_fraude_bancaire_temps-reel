"""Kafka -> feature engine (HBase profils state) -> /models/v2 -> alerts. Spark Structured Streaming job.

Thresholds and the model input list are read from /models/v2/metadata.json, never hardcoded.
Per micro-batch (foreachBatch): validate, batch-get profils, sequential per-client features, score,
HBase alertes + alertes_live, Kafka `alertes`, Parquet scored rows and rejects, and LAST the profils
write together with a batch marker. Every output before that write is idempotent, so a batch that is
replayed after a crash gives the same final state (a batch whose marker is already stored is skipped).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from kafka import KafkaProducer
from pyspark.ml import PipelineModel
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import SparkSession, functions as F, types as T

from alert_codec import alert_cells, alert_key, live_key
from fast_scoring import FastPipeline
from feature_engine import (
    REJECT_REASONS,
    load_feature_names,
    parse_ts,
    process_batch_checked,
    to_epoch,
)
from profile_codec import decode_state, encode_state
from profile_io import HDFS, TABLE, connect
from tx_validation import validate_message
import xgb_features as xf

METADATA_PATH = f"{HDFS}/models/v2/metadata.json"
MODEL_PATH = f"{HDFS}/models/v2"
SCORED_PATH = f"{HDFS}/datalake/gold/scored_transactions"
REJECTS_PATH = f"{HDFS}/datalake/bronze/quarantine"
MARKER_ROW = b"_batch_marker"
MARKER_CELL = b"stats:last_batch_id"
MARKER_QUERY_CELL = b"stats:last_query_id"
METRICS_CELL = b"stats:metrics"  # cumulative counters for the dashboard, written atomically with the marker

FROZEN_FIELDS = (
    "id_transaction", "ts", "id_client", "id_commercant", "categorie", "montant", "canal", "ville", "pays", "type_carte",
)
FROZEN_SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FROZEN_FIELDS])

SCORED_SCHEMA = T.StructType(
    [
        T.StructField("id_transaction", T.StringType()),
        T.StructField("ts", T.StringType()),
        T.StructField("id_client", T.StringType()),
        T.StructField("id_commercant", T.StringType()),
        T.StructField("categorie", T.StringType()),
        T.StructField("montant", T.DoubleType()),
        T.StructField("canal", T.StringType()),
        T.StructField("ville", T.StringType()),
        T.StructField("pays", T.StringType()),
        T.StructField("type_carte", T.StringType()),
        T.StructField("fraud_probability", T.DoubleType()),
        T.StructField("threshold", T.DoubleType()),
        T.StructField("is_alert", T.IntegerType()),
        T.StructField("severity", T.StringType()),
        T.StructField("kafka_ts_ms", T.LongType()),
        T.StructField("scored_at_ms", T.LongType()),
        T.StructField("dt", T.StringType()),
        T.StructField("batch_id", T.LongType()),
    ]
)
REJECT_SCHEMA = T.StructType(
    [
        T.StructField("raw_value", T.StringType()),
        T.StructField("rejection_reason", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
        T.StructField("dt", T.StringType()),
        T.StructField("batch_id", T.LongType()),
    ]
)


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--alerts-topic", default="alertes")
    parser.add_argument("--checkpoint", default=f"{HDFS}/checkpoints/scorer")
    parser.add_argument("--starting-offsets", default="earliest", help="earliest | latest | JSON | @file.json (file maps topic -> partition -> offset)")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=0, help="0 = unlimited")
    parser.add_argument("--trigger-seconds", type=float, default=1.0)
    # 7 days of event time: replays compress 108 days into ~27 min, so 10 minutes dropped ~9% of payments as late
    parser.add_argument("--dedupe-watermark", default="7 days")
    parser.add_argument("--batch-retries", type=int, default=3)
    parser.add_argument("--model", choices=["rf", "xgb", "rf24"], default=os.environ.get("FRAUD_MODEL", "rf"),
                        help="rf: Zaid's Spark Random Forest /models/v2; xgb / rf24: models/<name> (XGBoost booster) with streaming/xgb_features.py")
    return parser.parse_args()


def starting_offsets(value: str, topic: str) -> str:
    if value.startswith("@"):
        with open(value[1:], encoding="utf-8") as stream:
            return json.dumps({topic: json.load(stream)[topic]})
    return value


def iso_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


MODELS = "/workspace/models"  # xgb and rf24 live in models/<name>/ (model.json, metadata.json, calibration.json)
XGB_CLIENTS = "/workspace/data/raw/clients_xgb.csv"
XGB_CELL = b"stats:xgb"  # per-client XGBoost state, written in the same put as the rest of profils


class Scorer:
    def __init__(self, spark, args):
        self.spark, self.args = spark, args
        self.kind = args.model
        self.booster_model = self.kind != "rf"
        if self.booster_model:
            self.init_xgb()
            return
        metadata = json.loads("\n".join(r["value"] for r in spark.read.text(METADATA_PATH).collect()))
        if metadata.get("pipeline_hdfs_path") != "/models/v2" or not metadata.get("active_model"):
            raise RuntimeError("/models/v2/metadata.json must describe the active /models/v2 model")
        self.feature_names = load_feature_names(json.dumps(metadata))
        self.threshold = float(metadata["threshold"])
        self.high_threshold = float(metadata["high_severity_threshold"])
        self.model = PipelineModel.load(MODEL_PATH)  # loaded once, reused by every micro-batch
        self.fast = FastPipeline(self.model)  # same fitted stages: preprocessing in Python, forest in Spark
        self.vector_schema = T.StructType([
            T.StructField("id_transaction", T.StringType()),
            T.StructField(self.fast.forest.getFeaturesCol(), VectorUDT()),
        ])
        self.producer = KafkaProducer(
            bootstrap_servers=[args.bootstrap],
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: v.encode("utf-8"),
            acks=1,
            linger_ms=0,
        )
        self.connection = None
        self._query_id = None
        self.last_put_ms = 0  # timestamp of the last profils write
        self.warm_up()
        print(f"[scorer] model={MODEL_PATH} features={len(self.feature_names)} threshold={self.threshold} "
              f"high_severity_threshold={self.high_threshold}", flush=True)

    def init_xgb(self):
        import csv
        import numpy as np
        import xgboost
        self.np = np
        XGB_DIR = f"{MODELS}/{self.kind}"
        metadata = json.load(open(f"{XGB_DIR}/metadata.json"))
        if metadata.get("xgboost_version", "").split(".")[:2] != xgboost.__version__.split(".")[:2]:
            raise RuntimeError(f"model saved by XGBoost {metadata.get('xgboost_version')}, runtime is {xgboost.__version__}")
        if metadata["features"] != xf.FEATURES:
            raise RuntimeError("models/xgb/metadata.json features differ from streaming/xgb_features.py")
        self.threshold = float(metadata["threshold"])
        self.high_threshold = float(metadata["high_severity_threshold"])
        self.booster = xgboost.Booster(model_file=f"{XGB_DIR}/model.json")
        with open(XGB_CLIENTS, encoding="utf-8") as fh:
            self.statics = {row["id_client"]: xf.static_from_row(row) for row in csv.DictReader(fh)}
        self.feature_names = xf.FEATURES
        self.producer = KafkaProducer(bootstrap_servers=[self.args.bootstrap], key_serializer=lambda k: k.encode("utf-8"),
                                      value_serializer=lambda v: v.encode("utf-8"), acks=1, linger_ms=0)
        self.connection, self._query_id, self.last_put_ms, self.timing = None, None, 0, {}
        self.booster.inplace_predict(np.zeros((1, len(xf.FEATURES))))  # warm-up
        print(f"[scorer] model={self.kind} {XGB_DIR}/model.json features={len(xf.FEATURES)} threshold={self.threshold} "
              f"high_severity_threshold={self.high_threshold} clients={len(self.statics)}", flush=True)

    def score_xgb(self, feature_rows, by_id, xstates):
        """Features payment by payment (time order per client), then one XGBoost call for the batch."""
        t = time.perf_counter()
        order = sorted(feature_rows, key=lambda r: by_id[r.id_transaction]["ts"])
        ids, matrix = [], []
        for r in order:
            tx = by_id[r.id_transaction]
            raw = json.loads(tx["_raw"])
            st = self.statics.get(tx["id_client"]) or {"gender_f": 0, "log_city_pop": 0.0, "lat": 0.0, "long": 0.0, "dob_t": 0}
            lat, lon = float(raw.get("merch_lat", st["lat"])), float(raw.get("merch_long", st["long"]))  # no position: home
            state = xstates.setdefault(tx["id_client"], xf.empty_state())
            matrix.append(xf.features(state, st, tx["ts"], tx["montant"], tx["categorie"], lat, lon))
            xf.update(state, st, tx["ts"], tx["montant"], tx["categorie"], lat, lon)
            ids.append(r.id_transaction)
        self.timing["engine_xgb_ms"] = (time.perf_counter() - t) * 1000
        t = time.perf_counter()
        p = self.booster.inplace_predict(self.np.array(matrix, dtype=float)) if matrix else []
        self.timing["model_ms"] = (time.perf_counter() - t) * 1000
        return {i: float(v) for i, v in zip(ids, p)}

    def warm_up(self):
        """Run the model and the Parquet writer once on dummy rows so the first real batch is not a cold JVM/codegen."""
        t0 = time.perf_counter()
        base = {n: (0.0 if n in self.fast.medians else "warmup") for n in self.feature_names}
        for i in range(3):
            fake = [type("R", (), {"id_transaction": f"warmup-{i}-{j}", "features": base})() for j in range(20)]
            self.timing = {}
            self.score(fake)
        scratch = f"{HDFS}/tmp/scorer_warmup"
        row = ("w", "2026-01-01T00:00:00", "C0", "M0", "c", 1.0, "c", "v", "MA", "t", 0.1, 0.4, 0, "none", 0, 0, "2026-01-01", 0)
        self.write_parquet([row], SCORED_SCHEMA, scratch)
        jvm = self.spark._jvm
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(self.spark._jsc.hadoopConfiguration())
        fs.delete(jvm.org.apache.hadoop.fs.Path(scratch), True)
        print(f"[scorer] warm-up done in {round((time.perf_counter() - t0) * 1000)} ms", flush=True)

    # ---- HBase handles (reconnect on failure) ----
    def tables(self):
        if self.connection is None:
            self.connection = connect()
        return self.connection

    def reset_connection(self):
        try:
            if self.connection is not None:
                self.connection.close()
        finally:
            self.connection = None

    def query_id(self) -> str:
        """Id of the streaming query, stored by Spark in <checkpoint>/metadata (stable across restarts)."""
        if self._query_id is None:
            text = "".join(r["value"] for r in self.spark.read.text(f"{self.args.checkpoint}/metadata").collect())
            self._query_id = json.loads(text)["id"]
        return self._query_id

    # ---- scoring ----
    def score(self, rows):
        if not rows:
            return {}
        t = time.perf_counter()
        data = [(r.id_transaction, self.fast.vector(r.features)) for r in rows]
        frame = self.spark.createDataFrame(self.spark.sparkContext.parallelize(data, 1), self.vector_schema)
        t_df = time.perf_counter()
        out = self.fast.forest.transform(frame).select("id_transaction", "probability").collect()
        t_model = time.perf_counter()
        self.timing["df_ms"] = (t_df - t) * 1000
        self.timing["model_ms"] = (t_model - t_df) * 1000
        return {r["id_transaction"]: float(r["probability"][1]) for r in out}

    # ---- one micro-batch ----
    def process(self, batch_df, batch_id: int):
        started = time.perf_counter()
        self.timing = {}
        t0 = time.perf_counter()
        records = batch_df.collect()
        self.timing["read_ms"] = (time.perf_counter() - t0) * 1000
        table = self.tables().table(TABLE)

        if not records:
            return
        query_id = self.query_id()
        marker = table.row(MARKER_ROW, columns=[MARKER_CELL, MARKER_QUERY_CELL, METRICS_CELL])
        if (marker and marker[MARKER_QUERY_CELL].decode() == query_id
                and int.from_bytes(marker[MARKER_CELL], "big", signed=True) >= batch_id):
            print(json.dumps({"batch": batch_id, "skipped": "already committed", "rows": len(records)}), flush=True)
            return

        t0 = time.perf_counter()
        rejects, txs, kafka_ts = [], [], {}
        for rec in records:
            tx, reason = validate_message(rec["raw_value"])
            if reason:
                rejects.append((rec["raw_value"], reason))
                continue
            tx["_raw"] = rec["raw_value"]
            tx["_kafka_ts_ms"] = int(rec["kafka_ts_ms"])
            txs.append(tx)
        self.timing["parse_ms"] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        clients = sorted({tx["id_client"] for tx in txs})
        states, xstates = {}, {}
        for key, cells in table.rows([c.encode() for c in clients], columns=[b"ref", b"stats"]):
            states[key.decode()] = decode_state(cells)
            if XGB_CELL in cells:
                xstates[key.decode()] = json.loads(cells[XGB_CELL])
        self.timing["hbase_get_ms"] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        feature_rows, new_states, engine_rejects = process_batch_checked(states, txs, [] if self.booster_model else self.feature_names)  # boosters: own features (xgb_features)
        rejects.extend((tx["_raw"], reason) for tx, reason in engine_rejects)
        by_id = {tx["id_transaction"]: tx for tx in txs}
        self.timing["engine_ms"] = (time.perf_counter() - t0) * 1000

        probas = self.score_xgb(feature_rows, by_id, xstates) if self.booster_model else self.score(feature_rows)

        alerts = [(by_id[r.id_transaction], probas[r.id_transaction]) for r in feature_rows
                  if probas[r.id_transaction] >= self.threshold]
        # simulator (generator/simulate.py, dashboard page): every SIM- result, alert or not, for the page to show
        for r in feature_rows:
            if r.id_transaction.startswith("SIM-"):
                p = probas[r.id_transaction]
                self.producer.send("sim_results", key=r.id_client, value=json.dumps({
                    "id_transaction": r.id_transaction, "proba": p, "alert": p >= self.threshold, "model": self.kind,
                    "severity": "high" if p >= self.high_threshold else ("alert" if p >= self.threshold else "none")}))
        for tx, reason in engine_rejects:
            if str(tx.get("id_transaction", "")).startswith("SIM-"):
                self.producer.send("sim_results", key=tx["id_client"], value=json.dumps(
                    {"id_transaction": tx["id_transaction"], "rejected": reason, "model": self.kind}))
        t0 = time.perf_counter()
        alertes, live = self.tables().table("alertes"), self.tables().table("alertes_live")
        scored_at = int(time.time() * 1000)
        with alertes.batch(batch_size=500) as b:
            for tx, p in alerts:
                epoch = to_epoch(parse_ts(tx["ts"]))
                b.put(alert_key(tx["id_client"], epoch, tx["id_transaction"]),
                      alert_cells(tx, p, self.threshold, self.high_threshold, tx["_kafka_ts_ms"], scored_at))
        t1 = int(time.time() * 1000)  # t1: right after the alertes put committed
        with alertes.batch(batch_size=500) as b:
            for tx, p in alerts:
                epoch = to_epoch(parse_ts(tx["ts"]))
                b.put(alert_key(tx["id_client"], epoch, tx["id_transaction"]),
                      alert_cells(tx, p, self.threshold, self.high_threshold, tx["_kafka_ts_ms"], t1))
        with live.batch(batch_size=500) as b:
            for tx, p in alerts:
                b.put(live_key(t1, tx["id_transaction"]),
                      alert_cells(tx, p, self.threshold, self.high_threshold, tx["_kafka_ts_ms"], t1))
        self.timing["hbase_put_alerts_ms"] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        for tx, p in alerts:
            self.producer.send(self.args.alerts_topic, key=tx["id_client"], value=json.dumps({
                "id_transaction": tx["id_transaction"], "ts": tx["ts"], "scored_at": iso_ms(t1),
                "id_client": tx["id_client"], "id_commercant": tx["id_commercant"], "categorie": tx["categorie"],
                "montant": tx["montant"], "canal": tx["canal"], "ville": tx["ville"], "pays": tx["pays"],
                "type_carte": tx["type_carte"], "fraud_probability": p, "threshold": self.threshold, "is_alert": 1,
            }, ensure_ascii=False))
        self.producer.flush()
        self.timing["kafka_out_ms"] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        scored_rows = []
        for r in feature_rows:
            tx, p = by_id[r.id_transaction], probas[r.id_transaction]
            scored_rows.append((
                tx["id_transaction"], tx["ts"], tx["id_client"], tx["id_commercant"], tx["categorie"], tx["montant"],
                tx["canal"], tx["ville"], tx["pays"], tx["type_carte"], p, self.threshold, int(p >= self.threshold),
                "high" if p >= self.high_threshold else ("alert" if p >= self.threshold else "none"),
                tx["_kafka_ts_ms"], t1, tx["ts"][:10], batch_id,
            ))
        self.write_parquet(scored_rows, SCORED_SCHEMA, SCORED_PATH)
        ingested = iso_ms(int(time.time() * 1000))
        today = ingested[:10]
        reject_rows = [(raw, reason, ingested, today, batch_id) for raw, reason in rejects]
        self.write_parquet(reject_rows, REJECT_SCHEMA, REJECTS_PATH)
        self.timing["parquet_ms"] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        # HBase keeps the highest timestamp: after a backward clock step (WSL2) a server-stamped put would stay hidden.
        if marker and not self.last_put_ms:
            self.last_put_ms = table.row(MARKER_ROW, columns=[MARKER_CELL], include_timestamp=True)[MARKER_CELL][1]
        self.last_put_ms = max(int(time.time() * 1000), self.last_put_ms + 1)
        with table.batch(batch_size=1000, timestamp=self.last_put_ms) as b:  # profils and the batch marker go out in the same mutation call
            for client, state in new_states.items():
                cells = encode_state(state)
                if self.booster_model and client in xstates:
                    cells[XGB_CELL] = json.dumps(xstates[client]).encode()
                b.put(client.encode(), cells)
            b.put(MARKER_ROW, {MARKER_CELL: batch_id.to_bytes(8, "big", signed=True),
                               MARKER_QUERY_CELL: query_id.encode(),
                               METRICS_CELL: json.dumps(self.next_metrics(marker, query_id, records, feature_rows, alerts, rejects)).encode()})
        self.timing["hbase_put_state_ms"] = (time.perf_counter() - t0) * 1000

        counts = Counter(reason for _, reason in rejects)
        print(json.dumps({
            "batch": batch_id, "rows": len(records), "scored": len(feature_rows),
            "rejects": {reason: counts.get(reason, 0) for reason in REJECT_REASONS},
            "alerts": len(alerts), "batch_ms": round((time.perf_counter() - started) * 1000), "end_ms": int(time.time() * 1000),
            "t_ms": {k: round(v) for k, v in self.timing.items()},
        }), flush=True)

    @staticmethod
    def next_metrics(marker, query_id, records, feature_rows, alerts, rejects) -> dict:
        prev = {}
        if marker and marker[MARKER_QUERY_CELL].decode() == query_id and METRICS_CELL in marker:
            prev = json.loads(marker[METRICS_CELL])
        rej = dict(prev.get("rejects", {}))
        for _, reason in rejects:
            rej[reason] = rej.get(reason, 0) + 1
        offsets = {str(k): v for k, v in prev.get("max_offset", {}).items()}
        for rec in records:
            part = str(int(rec["kafka_partition"]))
            offsets[part] = max(offsets.get(part, -1), int(rec["kafka_offset"]))
        return {"rows_in": prev.get("rows_in", 0) + len(records), "scored": prev.get("scored", 0) + len(feature_rows),
                "alerts": prev.get("alerts", 0) + len(alerts), "rejects": rej, "max_offset": offsets,
                "batches": prev.get("batches", 0) + 1, "updated_ms": int(time.time() * 1000)}

    def write_parquet(self, rows, schema, path):
        if rows:
            (self.spark.createDataFrame(self.spark.sparkContext.parallelize(rows, 1), schema).write.mode("overwrite")
             .partitionBy("dt", "batch_id").parquet(path))

    def process_with_retries(self, batch_df, batch_id: int):
        for attempt in range(1, self.args.batch_retries + 1):
            try:
                self.process(batch_df, batch_id)
                return
            except Exception:  # infrastructure failure (HBase/HDFS/Kafka): safe to retry, outputs are idempotent
                print(f"[scorer] batch {batch_id} attempt {attempt} failed:\n{traceback.format_exc()}", flush=True)
                self.reset_connection()
                if attempt == self.args.batch_retries:
                    raise
                time.sleep(2 * attempt)


def main() -> int:
    args = parse_args()
    spark = (SparkSession.builder.appName("fraud-scorer")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    scorer = Scorer(spark, args)

    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", args.topic)
              .option("startingOffsets", starting_offsets(args.starting_offsets, args.topic))
              .option("failOnDataLoss", "false"))
    if args.max_offsets_per_trigger > 0:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
    raw = reader.load().select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        (F.col("timestamp").cast("double") * 1000).cast("long").alias("kafka_ts_ms"),
    )
    parsed = raw.withColumn("j", F.from_json("raw_value", FROZEN_SCHEMA))
    event_ts = F.to_timestamp(F.regexp_replace(F.col("j.ts"), "T", " "), "yyyy-MM-dd HH:mm:ss")
    parsed = (
        parsed.withColumn("event_ts", event_ts)
        .withColumn("dedupe_id", F.coalesce(
            F.when(F.length(F.trim(F.col("j.id_transaction"))) > 0, F.col("j.id_transaction")),
            F.concat(F.lit("invalid-"), F.col("kafka_partition"), F.lit("-"), F.col("kafka_offset")),
        ))
        .select("raw_value", "kafka_partition", "kafka_offset", "kafka_ts_ms", "event_ts", "dedupe_id")
    )
    deduped = (parsed.filter(F.col("event_ts").isNotNull())
               .withWatermark("event_ts", args.dedupe_watermark)
               .dropDuplicatesWithinWatermark(["dedupe_id"]))
    stream = deduped.unionByName(parsed.filter(F.col("event_ts").isNull())).select("raw_value", "kafka_ts_ms", "kafka_partition", "kafka_offset", "event_ts")

    query = (stream.writeStream
             .foreachBatch(scorer.process_with_retries)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds:g} seconds")
             .start())
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
