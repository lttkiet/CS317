"""Spark semantic checks. Run directly in the same image as production drivers."""

import unittest
from datetime import datetime, timedelta

import importlib.util

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
if HAS_SPARK:
    from pyspark.sql import SparkSession
    from training.train import split_temporal
    from streaming.features import add_temporal_features


@unittest.skipUnless(HAS_SPARK, "Run with the Spark driver environment")
class SparkChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("production-regressions")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_temporal_partitions_never_overlap(self):
        rows = [
            (datetime(2026, 1, 1) + timedelta(hours=i), label)
            for i in range(30)
            for label in (0, 1)
        ]
        df = self.spark.createDataFrame(rows, ["tx_datetime", "tx_fraud"])
        train, validation, test = split_temporal(df)
        self.assertEqual(train.count() + validation.count() + test.count(), df.count())
        self.assertLess(
            train.agg({"tx_datetime": "max"}).first()[0],
            validation.agg({"tx_datetime": "min"}).first()[0],
        )
        self.assertLess(
            validation.agg({"tx_datetime": "max"}).first()[0],
            test.agg({"tx_datetime": "min"}).first()[0],
        )

    def test_single_class_holdout_fails(self):
        df = self.spark.createDataFrame(
            [(datetime(2026, 1, 1) + timedelta(hours=i), 0) for i in range(20)],
            ["tx_datetime", "tx_fraud"],
        )
        with self.assertRaises(ValueError):
            split_temporal(df)

    def test_weekend_night_utc_boundaries(self):
        df = self.spark.createDataFrame(
            [(datetime(2026, 1, 3, 6, 59),), (datetime(2026, 1, 5, 7, 0),)],
            ["TX_DATETIME"],
        )
        rows = add_temporal_features(df).collect()
        self.assertEqual(
            (rows[0]["TX_DURING_WEEKEND"], rows[0]["TX_DURING_NIGHT"]), (1, 1)
        )
        self.assertEqual(
            (rows[1]["TX_DURING_WEEKEND"], rows[1]["TX_DURING_NIGHT"]), (0, 0)
        )

    def test_invalid_kafka_records_are_quarantined(self):
        from unittest.mock import patch
        from streaming.inference import foreach_batch_fn

        columns = [
            "TRANSACTION_ID",
            "TX_DATETIME",
            "CUSTOMER_ID",
            "TERMINAL_ID",
            "TX_AMOUNT",
            "TX_TIME_SECONDS",
            "TX_TIME_DAYS",
            "_topic",
            "_partition",
            "_offset",
        ]
        rows = [
            (1, datetime(2026, 1, 1), 1, 1, 50.0, 86400, 1, "test", 0, 1),
            (2, datetime(2026, 1, 1), 1, 1, float("nan"), 86400, 1, "test", 0, 2),
            (3, datetime(2026, 1, 1), 1, 1, 20.0, 86400, 9, "test", 0, 3),
        ]
        frame = self.spark.createDataFrame(rows, columns)
        with (
            patch("streaming.inference.quarantine") as quarantine,
            patch("streaming.inference._score_batch") as score,
        ):
            foreach_batch_fn(frame, 0, spark=self.spark, config={})
            self.assertEqual(quarantine.call_args.args[0].count(), 2)
            self.assertEqual(score.call_args.args[0].count(), 1)

    def test_threshold_optimization_uses_supplied_validation_period(self):
        from pyspark.ml.linalg import Vectors
        from training.train import optimize_threshold

        class PreScoredModel:
            def transform(self, frame):
                return frame

        frame = self.spark.createDataFrame(
            [(Vectors.dense(0.8, 0.2), 0), (Vectors.dense(0.2, 0.8), 1)],
            ["fraud_probability", "tx_fraud"],
        )
        threshold, metrics = optimize_threshold(PreScoredModel(), frame)
        self.assertGreater(threshold, 0.2)
        self.assertLessEqual(threshold, 0.8)
        self.assertEqual(metrics["f1"], 1)

    def test_fitted_model_metadata_is_json_serializable(self):
        import json
        from training.constants import VECTOR_ASSEMBLER_INPUT_COLS
        from training.train import build_tunable_pipeline, get_best_params

        rows = []
        for i in range(12):
            rows.append(
                {
                    **dict.fromkeys(VECTOR_ASSEMBLER_INPUT_COLS, float(i % 2)),
                    "tx_fraud": i % 2,
                    "classWeight": 1.0,
                }
            )
        pipeline = build_tunable_pipeline()
        pipeline.getStages()[-1].setNumTrees(2).setMaxDepth(2)
        model = pipeline.fit(self.spark.createDataFrame(rows))
        params = get_best_params(model)
        self.assertEqual(params["numTrees"], 2)
        self.assertEqual(json.loads(json.dumps(params))["maxDepth"], 2)


if __name__ == "__main__":
    unittest.main()
