"""Exercise real HTTP → PostgreSQL outbox → Kafka → Spark → PostgreSQL.

All data and services use an isolated, disposable Compose project. This is a
synthetic correctness test; it cannot assess fraud accuracy or production capacity.
"""

import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


def main():
    project = "fraud-smoke-" + secrets.token_hex(4)
    env = os.environ.copy()
    env.update(
        {
            name: secrets.token_hex(32)
            for name in (
                "POSTGRES_PASSWORD",
                "API_DB_PASSWORD",
                "WORKER_DB_PASSWORD",
                "DASHBOARD_DB_PASSWORD",
                "GRAFANA_ADMIN_PASSWORD",
                "API_KEY",
                "LABEL_API_KEY",
            )
        }
    )
    env["ALLOW_SYNTHETIC_MODEL"] = "true"
    with tempfile.TemporaryDirectory(prefix="fraud-smoke-") as directory:
        override = Path(directory) / "override.yaml"
        override.write_text(
            'services:\n  api:\n    ports: !override ["127.0.0.1::8000"]\n'
        )
        command = [
            "docker",
            "compose",
            "-p",
            project,
            "-f",
            str(ROOT / "docker-compose.yml"),
            "-f",
            str(override),
        ]

        def compose(*args, **kwargs):
            return subprocess.run(
                command + list(args), env=env, cwd=ROOT, check=True, **kwargs
            )

        try:
            compose(
                "up",
                "-d",
                "--build",
                "postgres",
                "kafka",
                "spark-master",
                "spark-worker",
                "init",
            )
            compose(
                "run",
                "--rm",
                "seed",
                "--project_id",
                "local",
                "--model_path",
                "/models",
                "--rows",
                "1000",
            )
            compose("up", "-d", "--build", "api", "relay", "streaming")
            port = compose(
                "port", "api", "8000", capture_output=True, text=True
            ).stdout.strip()
            base = "http://" + port

            def request(path, payload=None, key=None):
                headers = {"X-API-Key": key or env["API_KEY"]}
                if payload is not None:
                    headers["Content-Type"] = "application/json"
                req = Request(
                    base + path,
                    data=json.dumps(payload).encode() if payload is not None else None,
                    headers=headers,
                )
                with urlopen(req, timeout=10) as response:
                    return response.status, json.load(response)

            deadline = time.monotonic() + 120
            while True:
                try:
                    request("/health/ready")
                    break
                except (URLError, ConnectionError):
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(2)
            payload = {
                "TRANSACTION_ID": 90001,
                "TX_DATETIME": datetime.now(timezone.utc).isoformat(),
                "CUSTOMER_ID": 42,
                "TERMINAL_ID": 7,
                "TX_AMOUNT": 75.25,
                "TX_TIME_SECONDS": 86400,
                "TX_TIME_DAYS": 1,
            }
            assert request("/v1/transactions", payload)[0] == 202
            assert request("/v1/transactions", payload)[1]["duplicate"] is True
            try:
                request("/v1/transactions", {**payload, "TX_AMOUNT": 1})
                raise AssertionError("Conflicting transaction was accepted")
            except HTTPError as error:
                assert error.code == 409
            deadline = time.monotonic() + 240
            while True:
                result = request("/v1/transactions/90001")[1]
                if result["status"] == "scored":
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("Transaction was accepted but never scored")
                time.sleep(3)
            assert 0 <= result["prediction"]["fraud_probability"] <= 1
            assert result["prediction"]["model_version"] == "demo"
            assert result["prediction"]["customer_id_nb_tx_1day_window"] == 1
            # A second transaction proves history spans micro-batches.
            later = {
                **payload,
                "TRANSACTION_ID": 90002,
                "TX_DATETIME": datetime.now(timezone.utc).isoformat(),
                "TX_AMOUNT": 24.75,
            }
            request("/v1/transactions", later)
            deadline = time.monotonic() + 120
            while True:
                second = request("/v1/transactions/90002")[1]
                if second["status"] == "scored":
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("Second transaction was never scored")
                time.sleep(3)
            assert second["prediction"]["customer_id_nb_tx_1day_window"] == 2
            assert second["prediction"]["customer_id_avg_amount_1day_window"] == 50
            compose("restart", "streaming")
            time.sleep(5)
            assert (
                request("/v1/transactions/90001")[1]["prediction"]
                == result["prediction"]
            )
            # Confirm the restarted consumer can score new work, rather than only
            # checking that a decision written before the restart still exists.
            request(
                "/v1/transactions",
                {
                    **later,
                    "TRANSACTION_ID": 90003,
                    "TX_DATETIME": datetime.now(timezone.utc).isoformat(),
                },
            )
            deadline = time.monotonic() + 120
            while request("/v1/transactions/90003")[1]["status"] != "scored":
                if time.monotonic() > deadline:
                    raise TimeoutError("Consumer failed to resume after restart")
                time.sleep(3)
            compose(
                "run",
                "--rm",
                "--no-deps",
                "--entrypoint",
                "python",
                "-v",
                str(ROOT / "tests/test_spark.py") + ":/tmp/test_spark.py:ro",
                "streaming",
                "/tmp/test_spark.py",
            )
            print(
                "PASS: durable ingestion, retries, conflict handling, history features, prediction and restart"
            )
        except BaseException:
            compose("logs", "--tail", "80", "streaming", "init", "relay", "api")
            raise
        finally:
            # Only this randomly named test project's disposable volumes are removed.
            compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
