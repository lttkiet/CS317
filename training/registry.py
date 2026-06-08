"""Immutable local artifacts with an atomically replaced active model manifest."""

import json
import math
import os
import tempfile
from pathlib import Path

from training.constants import VECTOR_ASSEMBLER_INPUT_COLS


def read_manifest(root):
    root = Path(root).resolve()
    data = json.loads((root / "active.json").read_text())
    path = (root / data["path"]).resolve()
    if not path.is_relative_to(root) or not path.is_dir():
        raise ValueError("Model artifact must exist inside MODEL_ROOT")
    if data["features"] != VECTOR_ASSEMBLER_INPUT_COLS:
        raise ValueError("Model feature contract differs from this service")
    threshold = data["threshold"]
    if (
        not isinstance(threshold, (int, float))
        or not math.isfinite(threshold)
        or not 0 < threshold < 1
    ):
        raise ValueError("Model threshold must be finite and between zero and one")
    if not data.get("version"):
        raise ValueError("Model version is required")
    return {**data, "absolute_path": str(path)}


def activate(root, relative_path, version, threshold, *, synthetic=False):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    data = {
        "path": relative_path,
        "version": str(version),
        "threshold": threshold,
        "features": VECTOR_ASSEMBLER_INPUT_COLS,
        "synthetic": synthetic,
    }
    artifact = (root / relative_path).resolve()
    if not artifact.is_relative_to(root.resolve()) or not artifact.is_dir():
        raise ValueError("Cannot activate an artifact outside MODEL_ROOT")
    if not math.isfinite(threshold) or not 0 < threshold < 1:
        raise ValueError("Invalid threshold")
    descriptor, name = tempfile.mkstemp(prefix=".active-", dir=root)
    try:
        with os.fdopen(descriptor, "w") as handle:
            json.dump(data, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, root / "active.json")
        directory = os.open(root, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(name):
            os.unlink(name)
