import json

import boto3
import pytest
from moto import mock_aws
from pyspark.sql import SparkSession

from dockpulse import inspect_batch, objects, publish, seed, verify
from store import Store

DAY = "2026-04-01"
KEY = f"raw/{DAY}.jsonl"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(autouse=True)
def isolate(tmp_path, monkeypatch):
    monkeypatch.setenv("DOCK_HOME", str(tmp_path))
    monkeypatch.delenv("DOCK_BUCKET", raising=False)


def run(spark):
    return publish(DAY, inspect_batch(DAY), spark)


def test_commit_retry_and_corruption(spark, tmp_path):
    seed(DAY)
    m = run(spark)
    assert m["metrics"] == {
        "rows": 6,
        "invalid": 1,
        "superseded_or_duplicate": 2,
        "shipments": 3,
        "on_time": 2,
        "facilities": 2,
    }
    assert [
        (r.facility, r.shipments, r.on_time, r.late_minutes)
        for r in spark.read.parquet(str(tmp_path / m["gold"]))
        .orderBy("facility")
        .collect()
    ] == [("BOS", 2, 1, 10), ("PHL", 1, 1, 0)]
    assert run(spark) == m
    assert len(list((tmp_path / "attempts" / DAY).iterdir())) == 1
    (tmp_path / next(iter(m["files"]))).write_bytes(b"invalid")
    with pytest.raises(ValueError, match="Object changed"):
        verify(DAY)


def test_input_drift(tmp_path):
    seed(DAY)
    old = inspect_batch(DAY)
    (tmp_path / KEY).write_bytes(b"{}")
    with pytest.raises(ValueError, match="during run"):
        publish(DAY, old)


def test_conflicting_revisions(spark, tmp_path):
    seed(DAY)
    path = tmp_path / KEY
    row = json.loads(path.read_text().splitlines()[0])
    row["facility"] = "PHL"
    with path.open("a") as f:
        f.write(json.dumps(row) + "\n")
    with pytest.raises(ValueError, match="Conflicting"):
        run(spark)
    assert not (tmp_path / "commits").exists()


def test_bad_batch(spark):
    objects().write_once(KEY, b"not-json\n{}\n")
    with pytest.raises(ValueError, match="No usable"):
        run(spark)


def test_missing_empty_and_immutable():
    with pytest.raises(FileNotFoundError):
        inspect_batch(DAY)
    objects().write_once(KEY, b"")
    with pytest.raises(ValueError, match="nonempty"):
        inspect_batch(DAY)
    with pytest.raises(ValueError, match="Immutable"):
        seed(DAY)


def test_interrupted_s3_and_retry(spark, monkeypatch):
    with mock_aws():
        bucket = "dockpulse-integration"
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=bucket)
        monkeypatch.setenv("DOCK_BUCKET", bucket)
        seed(DAY)
        seed(DAY)
        with pytest.raises(ValueError, match="Immutable"):
            objects().write_once(KEY, b"changed")
        original = Store.write_once

        def fail(self, key, data):
            if "/rejects/" in key:
                raise OSError("interrupted")
            original(self, key, data)

        with monkeypatch.context() as patch:
            patch.setattr(Store, "write_once", fail)
            with pytest.raises(OSError, match="interrupted"):
                run(spark)
        with pytest.raises(FileNotFoundError):
            verify(DAY)
        m = run(spark)
        assert run(spark) == m
        assert m["metrics"]["shipments"] == 3
        assert any("/rejects/" in k for k in m["files"])
