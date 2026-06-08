"""Self-hosted Spark inference with durable history and idempotent decisions.

Kafka offsets are at-least-once. PostgreSQL preserves the first committed
prediction for a transaction ID. Checkpoints improve recovery; correctness does
not depend on a particular Spark batch ID or a checkpoint surviving forever.
"""

import argparse
import logging
import os
import re
import signal
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from streaming.features import add_temporal_features
from streaming.persistence import (
    history_features,
    mark_completed,
    quarantine,
    write_predictions,
)
from training.constants import (
    FRAUD_THRESHOLD,
    PREDICTION_COL,
    PROBABILITY_COL,
    VECTOR_ASSEMBLER_INPUT_COLS,
)
from training.registry import read_manifest

logger = logging.getLogger(__name__)
_loaded_model = None
_loaded_identity = None


def _load_model(config):
    """Load a complete candidate before changing any serving configuration."""
    manifest = read_manifest(os.environ.get("MODEL_ROOT", "/models"))
    identity = (manifest["version"], manifest["path"], manifest["threshold"])
    if (
        manifest.get("synthetic")
        and os.environ.get("ALLOW_SYNTHETIC_MODEL", "false").lower() != "true"
    ):
        raise RuntimeError(
            "Synthetic models require ALLOW_SYNTHETIC_MODEL=true (demo only)"
        )
    model = PipelineModel.load(manifest["absolute_path"])
    if (
        len(model.stages) != 2
        or list(model.stages[0].getInputCols()) != VECTOR_ASSEMBLER_INPUT_COLS
    ):
        raise ValueError("Artifact feature order does not match the serving contract")
    if model.stages[-1].getProbabilityCol() != PROBABILITY_COL:
        raise ValueError(
            "Artifact probability column does not match the serving contract"
        )
    config.update(model_version=manifest["version"], threshold=manifest["threshold"])
    return model, identity


def _refresh_model(config):
    global _loaded_model, _loaded_identity
    try:
        manifest = read_manifest(os.environ.get("MODEL_ROOT", "/models"))
        identity = (manifest["version"], manifest["path"], manifest["threshold"])
        if identity != _loaded_identity:
            candidate, identity = _load_model(config)
            _loaded_model, _loaded_identity = candidate, identity
            logger.info("Loaded model version %s at threshold %s", *identity[::2])
    except Exception:
        if _loaded_model is None:
            raise
        logger.exception("Model refresh failed; retaining current artifact")


def _score_batch(batch_df, batch_id, *, spark, config):
    _refresh_model(config)
    if _loaded_model is None:
        raise RuntimeError("No model loaded; refusing to acknowledge batch")
    featured = history_features(spark, batch_df, config)
    featured = add_temporal_features(featured)
    # Spark resolves the uppercase feature references case-insensitively; ensure
    # the final column names match the model's explicit feature contract.
    for name in featured.columns:
        featured = featured.withColumnRenamed(name, name.lower())
    predictions = _loaded_model.transform(featured)
    probability = vector_to_array(F.col(PROBABILITY_COL))[1].cast("double")
    output = predictions.select(
        F.col("transaction_id").cast("long"),
        F.col("tx_datetime").cast("timestamp"),
        F.col("customer_id").cast("long"),
        F.col("terminal_id").cast("long"),
        *[
            F.col(name)
            .cast(
                "long"
                if name
                in (
                    "tx_time_seconds",
                    "tx_time_days",
                    "tx_during_weekend",
                    "tx_during_night",
                )
                or "nb_tx" in name
                else "double"
            )
            .alias(name)
            for name in VECTOR_ASSEMBLER_INPUT_COLS
        ],
        probability.alias(PROBABILITY_COL),
        (probability >= config.get("threshold", FRAUD_THRESHOLD))
        .cast("long")
        .alias(PREDICTION_COL),
        F.current_timestamp().alias("predicted_at"),
        F.lit(config["model_version"]).alias("model_version"),
    )
    write_predictions(output, config, batch_id)
    logger.info("Committed batch %s with model %s", batch_id, config["model_version"])


def foreach_batch_fn(batch_df, batch_id, *, spark, config):
    batch_df.persist()
    try:
        valid = F.lit(True)
        for name in (
            "TRANSACTION_ID",
            "CUSTOMER_ID",
            "TERMINAL_ID",
            "TX_TIME_SECONDS",
            "TX_TIME_DAYS",
        ):
            valid = valid & F.col(name).isNotNull() & (F.col(name) >= 0)
        valid = (
            valid
            & F.col("TX_DATETIME").isNotNull()
            & (
                F.col("TX_DATETIME")
                <= F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")
            )
            & F.col("TX_AMOUNT").isNotNull()
            & (~F.isnan("TX_AMOUNT"))
            & (F.col("TX_AMOUNT") > 0)
            & (F.col("TX_AMOUNT") <= 1_000_000_000)
        )
        valid = valid & (F.col("TX_TIME_DAYS") == F.expr("TX_TIME_SECONDS DIV 86400"))
        quarantine(batch_df.filter(~F.coalesce(valid, F.lit(False))), config)
        accepted = batch_df.filter(valid).drop("_topic", "_partition", "_offset")
        if accepted.isEmpty():
            mark_completed(config, batch_id)
            return
        _score_batch(accepted, batch_id, spark=spark, config=config)
    finally:
        batch_df.unpersist()


def get_spark_session():
    return (
        SparkSession.builder.appName("fraud-detection-streaming")
        .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
        .config(
            "spark.jars",
            ",".join(str(path) for path in sorted(Path("/app/jars").glob("*.jar"))),
        )
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", os.environ.get("SPARK_CORES_MAX", "2"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def main():
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--project_id", choices=["local"], default="local")
    parser.add_argument(
        "--kafka_bootstrap_servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument("--kafka_topic", default="transactions_topic")
    parser.add_argument(
        "--starting_offsets", choices=["earliest", "latest"], default="earliest"
    )
    parser.add_argument("--max_offsets_per_trigger", type=int, default=1000)
    parser.add_argument(
        "--query_name", default=os.environ.get("STREAM_QUERY_NAME", "fraud-v1")
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.query_name):
        parser.error("query_name must be 1–64 letters, numbers, underscores or hyphens")
    if args.max_offsets_per_trigger < 1:
        parser.error("max_offsets_per_trigger must be positive")
    config = {
        "pg_host": os.environ.get("POSTGRES_HOST", "postgres"),
        "pg_port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "pg_db": os.environ.get("POSTGRES_DB", "fraud_detection"),
        "pg_user": os.environ.get("POSTGRES_USER", "fraud"),
        "pg_password": os.environ["POSTGRES_PASSWORD"],
        "query_name": args.query_name,
    }
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        _refresh_model(config)
        payload_schema = StructType(
            [
                StructField("TRANSACTION_ID", LongType()),
                StructField("TX_DATETIME", StringType()),
                StructField("CUSTOMER_ID", LongType()),
                StructField("TERMINAL_ID", LongType()),
                StructField("TX_AMOUNT", DoubleType()),
                StructField("TX_TIME_SECONDS", LongType()),
                StructField("TX_TIME_DAYS", LongType()),
            ]
        )
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap_servers)
            .option("subscribe", args.kafka_topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .load()
        )
        parsed = (
            raw.selectExpr(
                "CAST(value AS STRING) AS json_str",
                "topic AS _topic",
                "partition AS _partition",
                "offset AS _offset",
            )
            .select(
                "_topic",
                "_partition",
                "_offset",
                F.from_json("json_str", payload_schema).alias("data"),
            )
            .select("_topic", "_partition", "_offset", "data.*")
            .withColumn("TX_DATETIME", F.to_timestamp("TX_DATETIME"))
        )
        query = (
            parsed.writeStream.foreachBatch(
                lambda df, batch_id: foreach_batch_fn(
                    df, batch_id, spark=spark, config=config
                )
            )
            .trigger(
                processingTime=os.environ.get("STREAM_TRIGGER_INTERVAL", "5 seconds")
            )
            .option("checkpointLocation", f"/checkpoints/{args.query_name}")
            .start()
        )

        def stop_query(*_):
            query.stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, stop_query)
        query.awaitTermination()
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
