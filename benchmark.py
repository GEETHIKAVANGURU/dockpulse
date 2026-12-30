"""Deterministic scale check. Uses temporary local storage even when DOCK_BUCKET is set."""

import json
from tempfile import TemporaryDirectory
from unittest.mock import patch

from dockpulse import inspect_batch, objects, publish


def check():
    day = "2026-05-01"
    with (
        TemporaryDirectory() as tmp,
        patch.dict("os.environ", DOCK_HOME=tmp, DOCK_BUCKET=""),
    ):
        lines = []
        for i in range(100_000):
            row = {
                "shipment": f"S{i}",
                "facility": ["BOS", "PHL", "ATL", "ORD"][i % 4],
                "revision": 1,
                "deadline": 600,
                "dispatched": 615 if i % 5 == 0 else 595,
            }
            lines.append(json.dumps(row))
            if i % 10 == 0:
                lines.append(json.dumps({**row, "revision": 2, "dispatched": 600}))
            if i % 20 == 0:
                lines.append(json.dumps(row))
        lines.extend(["{}"] * 1000)
        objects().write_once(f"raw/{day}.jsonl", "\n".join(lines).encode())
        m = publish(day, inspect_batch(day))
        print(json.dumps(m["metrics"], sort_keys=True))
        assert m["metrics"] == {
            "rows": 116000,
            "invalid": 1000,
            "shipments": 100000,
            "on_time": 90000,
            "facilities": 4,
            "superseded_or_duplicate": 15000,
        }
        assert publish(day, inspect_batch(day)) == m


if __name__ == "__main__":
    check()
