"""Write an atomic, restrictive PostgreSQL backup; never overwrite an existing one."""

import os
from pathlib import Path
import subprocess
from datetime import datetime, timezone


def main():
    directory = Path("backups")
    directory.mkdir(mode=0o700, exist_ok=True)
    name = directory / (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + ".dump"
    )
    partial = name.with_suffix(".partial")
    try:
        descriptor = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            subprocess.run(
                [
                    "docker",
                    "compose",
                    "exec",
                    "-T",
                    "postgres",
                    "pg_dump",
                    "-U",
                    "fraud",
                    "-d",
                    "fraud_detection",
                    "-Fc",
                ],
                stdout=handle,
                check=True,
            )
        partial.rename(name)
    finally:
        partial.unlink(missing_ok=True)
    print(name)


if __name__ == "__main__":
    main()
