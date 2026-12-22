# P2_DE

**Ayaz Bağırzadə · M2026200604**

TaxiFlow replays one hour of NYC yellow taxi trips through Kafka and stores
trip counts and average fares per drop-off zone and minute in PostgreSQL.
See the [design and measurements](docs/design.md) for ordering, crash
recovery and the measured throughput of the pipeline. The
[verification guide](docs/verification.md) maps the six assessment criteria
to repeatable checks.

## Quick start

From a fresh checkout with Docker Compose and Linux containers enabled, run
`docker compose up`. Keep that terminal open. Once the producer reports
`sent=10062 acknowledged=10062 failed=0 pending=0`, run the following in
another terminal from the same directory.

```sh
docker compose run --rm --build verify
```

The default result is **9,558 accepted trips in 3,216 windows, 302 late
events and 202 invalid messages**. The verifier reads the recorded messages
in publication order and uses Pandas to recompute counts, sums, means and
late IDs. It also compares the original bytes of late and malformed messages
and checks that each dead letter has a reason. It compares one
replay against one database. Use a fresh Compose project name with
`docker compose -p another_demo` on every command if you change the seed,
fault rates or window settings.

### Recovery and performance

With the services running, execute either command below. Each trial creates
and removes its own Kafka topic and PostgreSQL schema. The recovery test
requires an observed redelivery and matching results after a forced stop.
It then republishes the full file, waits for all three partitions to catch up,
and tests 600 consecutive malformed messages followed by a valid trip.
The benchmark runs three trials at each of two batch sizes.

```sh
docker compose run --rm --build verify /app/.venv/bin/python experiment.py
docker compose run --rm --build verify /app/.venv/bin/python experiment.py benchmark
```

Successful recovery prints `Redelivery observed and recovered results match
the uninterrupted run.` Benchmark output ends with both median rates.
With GNU Make installed, `make help` lists shortcuts for startup, shutdown,
unit tests, verification, recovery and benchmarks.

## Replay data

The bundled `data/sample/trips.jsonl.gz` contains 10,062 drop-offs from
18:00 up to 19:00 New York time on January 15, 2025. The source is the
[NYC TLC yellow taxi archive and zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
The sample includes 80 zones with multiple drop-offs in at least one minute.

Each JSON line contains a stable `event_id` based on the source month and
zero-based Parquet row, UTC `event_time`, drop-off `zone_id` and `zone_name`,
and integer `fare_cents` rounded half up from the metered fare. Rows sort by
time and then ID. The preparation report in `data/sample/quality.json`
accounts for all January rows, including 68 unknown zones and 499 missing,
negative, or non-finite fares excluded from the chosen hour.

To rebuild, run `uv run --locked --group data python scripts/prepare_data.py`.
The script downloads missing inputs, checks their SHA-256 digests and caches
them in `data/raw`. Its output includes the uncompressed sample digest for
comparison across platforms. For a Docker-only rebuild run these from the
project root in Bash or PowerShell.

```sh
docker build --target development -t p2de-dev .
docker run --rm -v "${PWD}/data:/app/data" p2de-dev .venv/bin/python scripts/prepare_data.py
```

## Start the services

Run `docker compose up` with Docker Desktop or Docker Engine and Compose.
The first startup builds the Python image, creates a local database password
in a named volume, and starts Kafka in single-node KRaft mode and PostgreSQL.
The bootstrap job waits for both health checks, applies SQL migrations and
verifies the three-partition `trips` topic. The initialization jobs exit
successfully once their work is done. No host ports or local secrets are needed.

The producer writes the exact ordered messages to `/app/data/replay/events.jsonl`
in the replay volume before sending them. At the default speed the hour takes
about a minute. Set `REPLAY_SPEED=0` in a local `.env` for unthrottled replay.
Each new producer run appends another copy to Kafka. Stable event IDs distinguish
individual source rows across runs, including when a payload is malformed.

Drop-off zone keys keep each zone on one partition in publication order.
Three partitions allow up to three consumers to share the work while keeping
the local broker small. The saved order deliberately differs from event time.
Seed 42 delays 504 trips within the allowance and 302 beyond closure.
Of the 504, 415 arrive after their minute ends and 89 arrive out of order
in the same minute. In total **717 of 10,062 (7.13%)** arrive after their
minute ends. A separate **202 (2.01%)** have truncated JSON or a missing
fare. The rate settings
in `.env.example` are fractions of all trips. A later valid trip in the same
zone must establish each delay. Impossible rates fail before publication.

In a second terminal run `docker compose run --rm smoke`. The test publishes
a fare to a disposable Kafka topic, reads it back, and checks the value in a
temporary PostgreSQL table. It prints a success message and deletes its topic.
Use `docker compose down` to stop the stack while retaining the database,
generated password and Kafka data. Rebuild after code changes with
`docker compose up --build`.

## Validation and windows

The consumer accepts UTF-8 JSON objects with a nonblank printable ASCII
event ID of at most 128 characters, a zone
from 1 through 263 matching the Kafka key, a timezone-aware timestamp at
whole-second resolution, and an integer fare from 0 to 2,147,483,647 cents.
Nonstandard JSON literals such as `NaN` and `Infinity` are rejected. Invalid
records retain the original bytes, reason, and Kafka position in
`dead_letter_events`. They cannot advance event time.

Each zone keeps its own maximum event time in `entity_watermarks`. The
watermark trails that maximum by 30 seconds. A trip at 18:00:59 belongs to
the minute starting at 18:00. It can still update that window when the
zone has reached 18:01:29. At 18:01:30 the window is closed and subsequent
arrivals for it go to `late_events`. Results are visible as soon as a batch
commits. Final open windows remain available for later corrections.

Kafka provides at-least-once delivery. The consumer writes a batch of up
to 500 records in one transaction. Only identities newly inserted into
`processed_events` can change the results. The consumer acknowledges offsets
after commit, so redelivery after a crash cannot count a trip twice.

| Table | Key | Contents |
| --- | --- | --- |
| `window_aggregates` | Zone and window start in Unix seconds | Trip count, sum and generated mean in cents |
| `entity_watermarks` | Zone | Highest valid event second seen |
| `processed_events` | Logical identity | First Kafka position of each processed record |
| `dead_letter_events` | Rejected record identity | Original bytes, reason and Kafka coordinates |
| `late_events` | Trip identity | Payload, zone, target minute and closure watermark |
| `taxi_zones` | Zone | Lookup schema reserved for SQL enrichment. The replay already carries the joined name |
| `schema_migrations` | Filename | Applied migration and timestamp |
| `report_zones` | Zone | Zone names for the optional dashboard |
| `report_outcomes` | Single-row view | Outcome totals for the optional dashboard |

```sql
SELECT zone_id, to_timestamp(window_start) AS minute_utc,
       trip_count, average_fare_cents / 100 AS mean_fare_usd
FROM window_aggregates
ORDER BY trip_count DESC, zone_id, window_start
LIMIT 10;
```

## Optional local tools

After starting the pipeline, run
`docker compose --profile tools up -d --wait grafana kafka-ui`.
These ports bind to the loopback interface. Grafana opens in viewer mode.
Its PostgreSQL role can read aggregates, zone names, and outcome totals.
It cannot update trips or read rejected payloads.

- [NYC taxi drop-offs](http://127.0.0.1:13000/d/nyc-trips) opens on the
  January 15 sample in New York time. Change the zone and time range to
  explore accepted trips. Average fare divides total cents by total trips
  and converts to dollars. Late and invalid counters always span the full run.
- [Pipeline health](http://127.0.0.1:13000/d/stream-health) shows new
  persisted records per second, uncommitted Kafka offsets by partition,
  and cumulative late and invalid counts. This view uses real processing
  time. Start monitoring before the replay to capture the initial rate.
- [Kafka UI](http://127.0.0.1:18080/ui/clusters/TaxiFlow/all-topics/trips)
  shows the three partitions. In **Messages**, select a partition and
  compare rows with the same key, for example `236`. Offsets increase in
  publication order even when a delayed payload has an earlier event time.
- [Prometheus](http://127.0.0.1:19090) scrapes every five seconds.
  Query `taxiflow_lag` and `taxiflow_records_total` to inspect the raw series.

The tools profile uses the same local database as the replay. To stop both
the pipeline and tools while keeping volumes, run
`docker compose --profile tools down`.

## Python development

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then
run the following commands from the repository root. The project pins Python
3.12 in `.python-version` and locks development dependencies in `uv.lock`.

```sh
uv sync --locked
uv run --locked pytest --cov --cov-report=term-missing tests/unit
uv run --locked ruff format --check src tests scripts
uv run --locked ruff check src tests scripts
uv run --locked mypy
```

Unit tests run without Docker, network services, or a local environment file.
The processing package stays independent of the Kafka and database adapters.
Use `WindowSettings.from_env(os.environ)` to read the timing settings from the
process environment. The numeric part of the student ID gives
`2026200604 % 3 = 1`, so the defaults in `.env.example` use 60-second windows
and 30 seconds of allowed lateness. Keep local credentials in ignored files.

## Contributing

Enable the repository hook with `git config --local core.hooksPath .githooks`
when Docker is available. It blocks direct pushes to main and runs Linux
formatting, lint, type and unit checks on the exact committed tree being
pushed. Run `docker build --target checks .` to check local edits first.
The hook applies only to this clone. Verify all GitHub jobs on the latest
revision before merging, including the separate integration test.

Start each change on a feature branch from an up-to-date `main`. For example,
use `git switch -c feature/replay-reader` and a conventional commit such as
`feat: read trips from a saved replay`. Link the relevant issue in a pull
request. Merge after the checks pass and preserve the commit history of
`main`. Never force-push to `main`.

Pull requests and pushes to `main` run pytest with a 90% minimum combined
statement and branch coverage for service-independent code, Ruff formatting
and lint checks, strict mypy, a dependency audit, and a redacted secret scan.
CI also lints the Dockerfile, builds the application image, and exercises the
external adapters with the smoke test before and after a Compose restart.
Dependabot checks Python dependencies and GitHub Actions weekly.
