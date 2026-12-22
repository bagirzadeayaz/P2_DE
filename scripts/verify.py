"""Independent reference calculation from replay bytes in publication order."""

import json
import os
import time
from pathlib import Path

import pandas as pd

from taxiflow.adapters.bootstrap import connect


def reject_constant(value):
    raise ValueError(f"Invalid JSON literal {value}")


def reference(path):
    valid = []
    rejected = {}
    seen = set()
    duplicates = 0
    with path.open(encoding="utf-8") as replay:
        for line in replay:
            item = json.loads(line)
            try:
                row = json.loads(item["payload"], parse_constant=reject_constant)
                zone = row["zone_id"]
                cents = row["fare_cents"]
                identity = row["event_id"]
                stamp = pd.Timestamp(row["event_time"])
                if not (
                    isinstance(identity, str)
                    and identity.isascii()
                    and identity.isprintable()
                    and identity.strip()
                    and len(identity) <= 128
                    and type(zone) is int
                    and 1 <= zone <= 263
                    and str(zone) == item["key"]
                    and type(cents) is int
                    and 0 <= cents <= 2147483647
                    and stamp.tzinfo is not None
                    and stamp == stamp.floor("s")
                ):
                    raise ValueError
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                key = "bad:" + item["identity"].encode().hex()
                duplicates += int(key in rejected)
                rejected.setdefault(key, item["payload"].encode())
                continue
            if identity in seen:
                duplicates += 1
                continue
            seen.add(identity)
            valid.append((identity, zone, int(stamp.timestamp()), cents, item["payload"].encode()))

    frame = pd.DataFrame(valid, columns=["id", "zone", "time", "cents", "payload"]).astype(
        {"time": "int64", "zone": "int64", "cents": "int64"}
    )
    width = int(os.getenv("WINDOW_SECONDS", "60"))
    allowance = int(os.getenv("ALLOWED_LATENESS_SECONDS", "30"))
    frame["start"] = frame.time // width * width
    maxima = frame.groupby("zone").time.cummax()
    closed = maxima >= frame.start + width + allowance
    late = {"trip:" + row.id: row.payload for row in frame.loc[closed].itertuples()}
    kept = frame.loc[~closed]
    expected = kept.groupby(["zone", "start"]).cents.agg(["count", "sum", "mean"])
    return expected, rejected, late, len(seen) + len(rejected), duplicates


def verify(path=Path("data/replay/events.jsonl")):
    expected, rejected, late, count, duplicates = reference(path)
    with connect() as db:
        db.autocommit = True
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            actual = db.execute("SELECT count(*) FROM processed_events").fetchone()[0]
            if actual >= count:
                break
            time.sleep(0.5)
        if actual != count:
            raise RuntimeError(f"Expected {count} distinct inputs, observed {actual}")
        records = db.execute(
            "SELECT zone_id, window_start, trip_count, fare_sum_cents::bigint, "
            "average_fare_cents::float8 FROM window_aggregates"
        ).fetchall()
        observed = pd.DataFrame(records, columns=["zone", "start", "count", "sum", "mean"])
        observed = observed.set_index(["zone", "start"]).sort_index()
        pd.testing.assert_frame_equal(
            expected, observed, check_dtype=False, check_exact=False, atol=1e-9, rtol=0
        )
        for table, wanted in [("dead_letter_events", rejected), ("late_events", late)]:
            found = dict(db.execute(f"SELECT identity, payload FROM {table}").fetchall())
            if found != wanted:
                altered = sum(found[k] != wanted[k] for k in found.keys() & wanted.keys())
                raise RuntimeError(
                    f"{table}: {len(wanted.keys() - found.keys())} missing, "
                    f"{len(found.keys() - wanted.keys())} extra, {altered} altered"
                )
        if db.execute("SELECT 1 FROM dead_letter_events WHERE btrim(reason) = ''").fetchone():
            raise RuntimeError("A dead letter has no failure reason")
        print(
            f"Verified {count} records, {len(expected)} windows, "
            f"{expected['count'].sum()} accepted, {len(late)} late, "
            f"{len(rejected)} invalid, {duplicates} replay duplicates."
        )


if __name__ == "__main__":
    verify()
