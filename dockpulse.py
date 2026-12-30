import argparse
import json
import os
from datetime import date
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from store import Store


def objects():
    return Store(
        os.getenv("DOCK_HOME", str(Path(__file__).resolve().parent / "warehouse"))
    )


def digest(data):
    return sha256(data).hexdigest()


def seed(day):
    # Two facilities, a revision, an exact resend, a late departure and an invalid time.
    records = [
        ("A", "BOS", 1, 540, 555),
        ("A", "BOS", 2, 540, 538),
        ("A", "BOS", 2, 540, 538),
        ("B", "BOS", 1, 560, 570),
        ("C", "PHL", 1, 600, 600),
        ("D", "PHL", 1, 600, -1),
    ]
    rows = [
        dict(
            zip(
                ["shipment", "facility", "revision", "deadline", "dispatched"],
                r,
                strict=True,
            )
        )
        for r in records
    ]
    objects().write_once(
        f"raw/{day}.jsonl", ("\n".join(map(json.dumps, rows)) + "\n").encode()
    )


def inspect_batch(day):
    data = objects().read(f"raw/{day}.jsonl")
    if not data.strip() or len(data) > 64 * 1024**2:
        raise ValueError("Expected a nonempty batch of at most 64 MiB")
    return digest(data)


def verify(day):
    db = objects()
    manifest = json.loads(db.read(f"commits/{day}.json"))
    if manifest["day"] != day or manifest["source"] != inspect_batch(day):
        raise ValueError("Source changed after commit")
    for key, checksum in manifest["files"].items():
        if digest(db.read(key)) != checksum:
            raise ValueError(f"Object changed: {key}")
    return manifest


def publish(day, expected, spark=None):
    db = objects()
    key = f"commits/{day}.json"
    data = db.read(f"raw/{day}.jsonl")
    if digest(data) != expected:
        raise ValueError("Source changed during run")
    try:
        db.read(key)
    except FileNotFoundError:
        pass
    else:
        return verify(day)
    from pyspark.sql import SparkSession

    from transform import summarize

    own = spark is None
    if own:
        spark = (
            SparkSession.builder.appName("DockPulse")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    try:
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path = folder / "input.jsonl"
            path.write_bytes(data)
            metrics = summarize(spark, path, folder / "gold", folder / "rejects")
            prefix = f"attempts/{day}/{uuid4().hex}"
            files = {}
            for sub in ["gold", "rejects"]:
                for part in sorted((folder / sub).glob("part-*")):
                    dest = f"{prefix}/{sub}/{part.name}"
                    payload = part.read_bytes()
                    db.write_once(dest, payload)
                    files[dest] = digest(payload)
                    if digest(db.read(dest)) != files[dest]:
                        raise ValueError("Upload verification failed")
            if not any(k.endswith(".parquet") for k in files):
                raise ValueError("Missing Parquet")
            manifest = {
                "day": day,
                "source": expected,
                "metrics": metrics,
                "files": files,
                "gold": prefix + "/gold/",
            }
            db.write_once(key, json.dumps(manifest, sort_keys=True).encode())
            return verify(day)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["seed", "run", "verify"])
    p.add_argument("day", type=date.fromisoformat)
    args = p.parse_args()
    day = args.day.isoformat()
    if args.command == "seed":
        seed(day)
    else:
        print(
            json.dumps(
                verify(day)
                if args.command == "verify"
                else publish(day, inspect_batch(day)),
                indent=2,
            )
        )
