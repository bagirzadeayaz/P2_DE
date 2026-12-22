"""Prepare a small, repeatable evening sample from the official TLC archive."""

import csv
import gzip
import hashlib
import json
import shutil
from collections import Counter
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from taxiflow.processing.trips import normalize

BASE = "https://d37ci6vzurychx.cloudfront.net/"
TRIPS = "trip-data/yellow_tripdata_2025-01.parquet"
ZONES = "misc/taxi_zone_lookup.csv"
DIGESTS = {
    TRIPS: "9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a",
    ZONES: "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
}
START = datetime(2025, 1, 15, 18)
END = datetime(2025, 1, 15, 19)


def source(name: str) -> Path:
    dest = Path("data/raw") / Path(name).name
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        partial = dest.with_suffix(".part")
        with urlopen(BASE + name, timeout=120) as response, partial.open("wb") as out:
            shutil.copyfileobj(response, out)
        partial.replace(dest)
    with dest.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != DIGESTS[name]:
            raise ValueError(f"Unexpected checksum for {dest}. Verify the source before retrying.")
    return dest


def main() -> None:
    with source(ZONES).open(encoding="utf-8-sig", newline="") as stream:
        zones = {
            int(row["LocationID"]): row["Zone"]
            for row in csv.DictReader(stream)
            if row["Borough"] not in {"N/A", "Unknown"}
        }
    trips = pq.ParquetFile(source(TRIPS))
    columns = ["tpep_dropoff_datetime", "DOLocationID", "fare_amount"]
    rows = []
    counts = Counter()
    offset = 0
    for batch in trips.iter_batches(columns=columns):
        time = batch.column(0)
        mask = pc.and_(pc.greater_equal(time, START), pc.less(time, END))
        indices = pc.indices_nonzero(pc.fill_null(mask, False))
        selected = pa.Table.from_batches([batch]).take(indices)
        counts["missing_time"] += time.null_count
        counts["outside_interval"] += len(batch) - len(indices) - time.null_count
        for index, row in zip(indices.to_pylist(), selected.to_pylist(), strict=True):
            try:
                rows.append(normalize(offset + index, *(row[c] for c in columns), zones))
            except ValueError as error:
                counts[str(error)] += 1
        offset += len(batch)
    rows.sort(key=lambda row: (row["event_time"], row["event_id"]))
    counts["retained"] = len(rows)
    if not rows or sum(counts.values()) != trips.metadata.num_rows:
        raise RuntimeError("Source totals did not reconcile")
    busy = Counter((row["zone_id"], row["event_time"][:16]) for row in rows)
    busy_zones = len({zone for (zone, _), n in busy.items() if n > 1})
    if busy_zones < 3:
        raise RuntimeError("Sample is too sparse for per-zone windows")
    destination = Path("data/sample")
    destination.mkdir(parents=True, exist_ok=True)
    payload = b"".join((json.dumps(row, sort_keys=True) + "\n").encode() for row in rows)
    with (
        (destination / "trips.jsonl.gz").open("wb") as out,
        gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0) as gz,
    ):
        gz.write(payload)
    report = {
        "source_rows": offset,
        "counts": dict(counts),
        "busy_zones": busy_zones,
        "uncompressed_sha256": hashlib.sha256(payload).hexdigest(),
    }
    summary = json.dumps(report, indent=2, sort_keys=True)
    (destination / "quality.json").write_text(summary + "\n", encoding="utf-8")
    print(summary)


if __name__ == "__main__":
    main()
