# Reproducing the results

Run these commands from the repository root with the defaults and an unused
Compose project name. The example uses `taxi_review`. Choose a new name
throughout for a second run so the Kafka topic starts empty.

| Assessment area | Points available | Evidence |
| --- | ---: | --- |
| Producer to PostgreSQL | 4 | [Producer](../src/taxiflow/adapters/producer.py), [Compose services](../compose.yaml), and the replay check below |
| Windowed aggregation and late data | 4 | [Event-time logic](../src/taxiflow/processing/windows.py#L80), [boundary tests](../tests/unit/test_windows.py), and [Pandas comparison](../scripts/verify.py) |
| Safe sink after restart | 4 | [Transaction and deduplication](../src/taxiflow/adapters/consumer.py#L35), [database keys](../sql/002_processing.sql), and the crash trial below |
| Validation and dead letters | 2 | [Validation](../src/taxiflow/processing/windows.py#L24) and the [malformed burst test](../scripts/experiment.py) |
| Design and measurements | 4 | [Four design decisions and six throughput trials](design.md) |
| Tests, CI, README and Git history | 2 | [Unit tests](../tests/unit), [pull request checks](../.github/workflows/ci.yml), [setup](../README.md), and `git log --graph --oneline` |

## One full replay with a mid-run restart

Start the stack. When the consumer logs its first batch, press Ctrl+C to
leave the log viewer. The detached services continue running.

```sh
docker compose -p taxi_review up -d
docker compose -p taxi_review logs -f consumer
```

Kill and restart the consumer while the producer is still running. Wait
for publication to finish, then check the database and the broker.

```sh
docker compose -p taxi_review kill -s SIGKILL consumer
docker compose -p taxi_review start consumer
docker compose -p taxi_review wait producer
docker compose -p taxi_review run --rm --build verify
docker compose -p taxi_review run --rm --no-deps -v "${PWD}/scripts/check_replay.py:/app/check_replay.py:ro" producer python check_replay.py
```

The [broker check](../scripts/check_replay.py) reads from offset zero and
compares each zone's ordered IDs and payloads with the file. The default
stream contains 10,062 messages. Of 717 trips that arrive after their
minute ends, 415 still update that minute and 302 go to `late_events`.
Another 89 are out of order within their own minute.

Pandas independently groups the accepted trips and compares every count,
sum and mean. To inspect the totals directly, run the following command.

```sh
docker compose -p taxi_review exec -T postgres psql -U taxiflow -d taxiflow -c "SELECT count(*) AS windows, sum(trip_count) AS accepted, (SELECT count(*) FROM late_events) AS late, (SELECT count(*) FROM dead_letter_events) AS invalid, (SELECT count(*) FROM processed_events) AS processed FROM window_aggregates"
```

| Windows | Accepted | Late | Invalid | Processed |
| ---: | ---: | ---: | ---: | ---: |
| 3,216 | 9,558 | 302 | 202 | 10,062 |

## Stop exactly between commits

```sh
docker compose -p taxi_review run --rm verify /app/.venv/bin/python experiment.py
```

The experiment generates the same file twice and checks byte equality.
It compares a normal run with one interrupted immediately after PostgreSQL
commits, before Kafka receives the offsets. It requires evidence of
redelivery before publishing a second copy. After all three partitions
catch up, the original ledger and results must be unchanged. Finally it
sends 600 malformed messages to one partition, checks the bytes and reasons,
and verifies the following valid trip contributes exactly once.

## Measure throughput and finish

```sh
docker compose -p taxi_review run --rm verify /app/.venv/bin/python experiment.py benchmark
docker compose -p taxi_review down
```

Compare the two median rates with the [measurement method](design.md#end-to-end-measurements).
Shutdown retains the named volumes.
