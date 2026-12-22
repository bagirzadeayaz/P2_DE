# P2_DE

TaxiFlow will replay NYC yellow taxi trips through Kafka and calculate trip
counts and average fares per drop-off zone in PostgreSQL. The current package
provides the timing configuration and a service-free unit test suite.

## Local development

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then
run the following commands from the repository root. The project pins Python
3.12 in `.python-version` and locks development dependencies in `uv.lock`.

```sh
uv sync --locked
uv run --locked pytest --cov --cov-report=term-missing tests/unit
uv run --locked ruff format --check src tests
uv run --locked ruff check src tests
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
statement and branch coverage, Ruff formatting and lint checks, strict mypy,
a dependency audit, and a redacted secret scan. Dependabot checks Python
dependencies and GitHub Actions weekly.
