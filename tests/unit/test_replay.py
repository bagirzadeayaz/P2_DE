import json
from collections import Counter
from datetime import UTC, datetime

import pytest

from taxiflow.config import WindowSettings
from taxiflow.processing.replay import Faults, delay, schedule


def fixture(n: int = 500) -> list[str]:
    return [
        json.dumps(
            {
                "event_id": str(i),
                "zone_id": 1 + i % 2,
                "fare_cents": 123,
                "event_time": datetime.fromtimestamp(i, UTC).isoformat(),
            }
        )
        for i in range(n)
    ]


def test_faults_match_actual_arrival_order() -> None:
    rows = fixture()
    replay = schedule(rows, Faults(), WindowSettings())
    assert replay == schedule(rows, Faults(), WindowSettings())
    assert replay != schedule(rows, Faults(seed=43), WindowSettings())
    assert len({record.identity for record in replay}) == len(rows)
    last: dict[str, int] = {}
    observed: Counter[str] = Counter()
    past_end = 0
    for record in replay:
        try:
            event = json.loads(record.payload)
            assert str(event["zone_id"]) == record.key
            assert event["fare_cents"] == 123
        except (json.JSONDecodeError, KeyError):
            observed["bad"] += 1
            continue
        t = int(event["event_id"])
        high = last.get(record.key, -1)
        if high > t:
            past_end += int(high >= (t // 60 + 1) * 60)
            observed["expired" if high >= (t // 60 + 1) * 60 + 30 else "within"] += 1
        last[record.key] = max(t, high)
    assert observed == {"within": 25, "expired": 15, "bad": 10}
    assert past_end >= len(rows) * 0.05


def test_clean_replay_and_pacing() -> None:
    rows = fixture(4)
    replay = schedule(rows, Faults(0, 0, 0, 0), WindowSettings())
    assert [record.payload for record in replay] == rows
    assert delay(0, 60, 60) == 1
    assert delay(0, 60, 0) == 0
    assert delay(2, 60, 60) == 0
    with pytest.raises(ValueError):
        delay(0, 1, -1)


def test_impossible_rates_are_explicit() -> None:
    with pytest.raises(ValueError):
        Faults(within=-1)
    with pytest.raises(ValueError):
        schedule([], Faults(), WindowSettings())
    with pytest.raises(ValueError):
        schedule(fixture(2), Faults(), WindowSettings())
    with pytest.raises(ValueError, match="too few"):
        schedule(fixture(10), Faults(0, 0.4, 0, 0.6), WindowSettings())
