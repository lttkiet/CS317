import json

import pytest

from training.registry import activate, read_manifest


def test_manifest_carries_version_threshold_and_features(tmp_path):
    (tmp_path / "versions/one").mkdir(parents=True)
    activate(tmp_path, "versions/one", 1, 0.7)
    manifest = read_manifest(tmp_path)
    assert manifest["threshold"] == 0.7
    assert manifest["version"] == "1"
    assert manifest["absolute_path"] == str(tmp_path / "versions/one")
    assert not list(tmp_path.glob(".active-*"))


def test_invalid_activation_keeps_current_model(tmp_path):
    (tmp_path / "one").mkdir()
    activate(tmp_path, "one", 1, 0.5)
    with pytest.raises(ValueError):
        activate(tmp_path, "missing", 2, 0.6)
    assert read_manifest(tmp_path)["version"] == "1"


@pytest.mark.parametrize("threshold", [0, 1, float("nan"), float("inf")])
def test_threshold_validation(tmp_path, threshold):
    (tmp_path / "one").mkdir()
    with pytest.raises(ValueError):
        activate(tmp_path, "one", 1, threshold)


def test_manifest_feature_contract_and_path_escape(tmp_path):
    (tmp_path / "one").mkdir()
    activate(tmp_path, "one", 1, 0.5)
    path = tmp_path / "active.json"
    data = json.loads(path.read_text())
    data["features"] = []
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="feature contract"):
        read_manifest(tmp_path)
    with pytest.raises(ValueError, match="outside"):
        activate(tmp_path, "../", 2, 0.5)
