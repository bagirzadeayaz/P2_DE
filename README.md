# P2_DE

TaxiFlow will replay NYC yellow taxi trips through Kafka and calculate trip
counts and average fares per drop-off zone in PostgreSQL. The current package
includes a reproducible taxi sample, timing settings, local infrastructure,
and a broker-to-database smoke test. Streaming aggregation is still in development.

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
Seed 42 delays 504 trips within the allowance and 302 beyond closure. It also
breaks 202 messages by truncating JSON or omitting the fare. The rate settings
in `.env.example` are fractions of all trips. A later valid trip in the same
zone must establish each delay. Impossible rates fail before publication.

In a second terminal run `docker compose run --rm smoke`. The test publishes
a fare to a disposable Kafka topic, reads it back, and checks the value in a
temporary PostgreSQL table. It prints a success message and deletes its topic.
Use `docker compose down` to stop the stack while retaining the database,
generated password and Kafka data. Rebuild after code changes with
`docker compose up --build`.

## Local development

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
process environment. The defaults in `.env.example` use 60-second windows and
30 seconds of allowed lateness. Keep local credentials in ignored files.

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
