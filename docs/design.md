# TaxiFlow design and measurements

A trip is complete at drop-off. Its zone is the entity and its metered fare
in integer cents is the measure. The [preparation script](../scripts/prepare_data.py)
selects a reproducible hour from the TLC archive. The [producer](../src/taxiflow/adapters/producer.py)
writes the exact replay before publishing, including the invalid messages.

```mermaid
flowchart LR
  A[January Parquet + zones] --> B[Offline sample]
  B --> C[Seeded replay file]
  C --> D[Producer]
  D --> K[Kafka trips]
  K --> E[Validation]
  E -->|Invalid| F[(Dead letters)]
  E -->|Valid| G[Per-zone event time]
  G -->|Open| H[(Window totals)]
  G -->|Closed| I[(Late events)]
  C --> J[Pandas verifier]
  H --> J
  F --> J
  I --> J
```

## 1. Why three partitions and a zone key?

[bootstrap.py](../src/taxiflow/adapters/bootstrap.py#L38) creates three
partitions. This permits up to three active group members on one local broker
without partitioning every zone separately. It does not provide replication.
[producer.py](../src/taxiflow/adapters/producer.py#L62) keys every message by
drop-off zone, including corrupted payloads. With a fixed partition count and
partitioner, records for a zone are consumed in publication order. There is
no ordering guarantee between partitions. A busy zone can dominate one
partition. [check_replay.py](../scripts/check_replay.py) compares the actual
key, partition, logical ID, and bytes with the recorded order for every zone.

## 2. What if the consumer stops after the database commit?

The [transaction](../src/taxiflow/adapters/consumer.py#L35) inserts logical
IDs and writes the affected totals, maximum timestamps and rejected events
together. The [conflict clause](../src/taxiflow/adapters/consumer.py#L41)
returns only new IDs. A database failure rolls back their markers too.
Kafka offsets are [acknowledged after the transaction](../src/taxiflow/adapters/consumer.py#L138).
A crash in between can redeliver the batch. Its IDs are already present, so
those records do not change any tables, even if a window has since closed.

```mermaid
sequenceDiagram
    Kafka->>Consumer: Deliver a batch
    Consumer->>PostgreSQL: Insert identities and apply new records
    PostgreSQL-->>Consumer: Commit succeeds
    Note over Consumer: Stop before offset acknowledgement
    Kafka->>Consumer: Redeliver after restart
    Consumer->>PostgreSQL: Check identities in a new transaction
    PostgreSQL-->>Consumer: Existing records excluded
    Consumer->>Kafka: Commit next offsets
```

The [recovery experiment](../scripts/experiment.py) runs two independent
copies with unique database schemas, topics and groups. It requires the
test process to exit at the intended point, observes redelivery and compares
the aggregate rows, zone maxima, late records and dead letters with the
uninterrupted run. Kafka coordinates differ across runs and are excluded
from the logical comparison. Both runs also pass [Pandas verification](../scripts/verify.py).

## 3. When is a window closed?

[windows.py](../src/taxiflow/processing/windows.py#L74) floors Unix seconds
to a 60-second boundary. An event at the exact end belongs to the next
window. Each zone's watermark is its maximum valid event time minus 30
seconds. Equality with the end closes the window. [The consumer](../src/taxiflow/adapters/consumer.py)
saves later arrivals and their closure watermarks separately. Malformed
records never reach this calculation. Idle zones retain their last windows
without an artificial wall-clock deadline.

```mermaid
flowchart LR
    A["18:00:00 · minute opens"] --> B["18:01:00 · minute ends"]
    B --> C["Zone reaches 18:01:29"]
    C -->|Trip from 18:00:59| D["Update the earlier minute"]
    C --> E["Zone reaches 18:01:30"]
    E -->|Trip from 18:00:59| F["Record in late_events"]
```

## 4. What delivery guarantee is provided?

The [consumer configuration](../src/taxiflow/adapters/consumer.py#L97)
disables automatic commits and offset storage. Delivery is at least once.
For this replay, database effects are idempotent by logical ID. Valid rows
use the pinned source month and row number. Invalid ones use the stable
replay header or, when absent, Kafka coordinates. The fallback cannot
identify a malformed record republished at a new offset.

This guarantee assumes stable IDs, unchanged replay settings, retained
database state and a single authoritative writer for each zone. It does
not cover loss of the single broker or database volume. A stronger deployment
would replicate both stores, require stable source IDs on every message and
persist next offsets in the same PostgreSQL transaction, seeking to them
on partition assignment with ownership checks. This would make database
progress authoritative across rebalances.

## End-to-end measurements

Docker Desktop 29.9.3 reported 14 CPUs and 7.22 GiB for its Linux engine.
Each trial used one producer, one consumer, three partitions, seed 42 and
10,062 messages. The [benchmark](../scripts/experiment.py) alternated batch
sizes on fresh topics and schemas. It started the timer after consumer
assignment, immediately before unthrottled publication, and stopped when
the last distinct record was visible in PostgreSQL. It checked completion
every 25 ms. Preparation, service startup and Pandas verification were
outside the timing interval.

| Batch limit | Run 1 (events/s) | Run 2 | Run 3 | Median |
| ---: | ---: | ---: | ---: | ---: |
| 50 | 2,028.6 | 2,112.3 | 1,936.5 | 2,028.6 |
| 500 | 4,554.8 | 3,980.3 | 4,383.8 | 4,383.8 |

All six runs matched 3,216 windows, 9,558 accepted trips, 302 late events
and 202 invalid records. Raising the batch limit improved median throughput
by about 2.16 times. This is consistent with the cost of repeated database
transactions, reading the zone maxima, and synchronous offset commits.
The experiment changes their frequency together, so it cannot isolate a
single cause. The final partially filled batch can also wait for the
one-second polling timeout. These short runs measure this local workload.
