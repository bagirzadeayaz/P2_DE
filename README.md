# P2_DE

TaxiFlow will replay NYC yellow taxi trips through Kafka and calculate trip
counts and average fares per drop-off zone in PostgreSQL. The current package
provides timing settings, local infrastructure, and a broker-to-database smoke
test. Real trip replay and aggregation are still in development.

## Start the services

Run `docker compose up` with Docker Desktop or Docker Engine and Compose.
The first startup builds the Python image, creates a local database password
in a named volume, and starts Kafka in single-node KRaft mode and PostgreSQL.
The bootstrap job waits for both health checks, applies SQL migrations and
verifies the three-partition `trips` topic. The initialization jobs exit
successfully once their work is done. No host ports or local secrets are needed.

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
