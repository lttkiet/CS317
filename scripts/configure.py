"""Generate URL-safe local deployment secrets without overwriting existing config."""

import os
import secrets
from pathlib import Path


def main():
    target = Path(".env")
    descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        for name in (
            "POSTGRES_PASSWORD",
            "API_DB_PASSWORD",
            "WORKER_DB_PASSWORD",
            "DASHBOARD_DB_PASSWORD",
            "GRAFANA_ADMIN_PASSWORD",
            "API_KEY",
            "LABEL_API_KEY",
        ):
            handle.write(f"{name}={secrets.token_hex(32)}\n")
    print("Created .env with random credentials (mode 0600). Keep this file private.")


if __name__ == "__main__":
    main()
