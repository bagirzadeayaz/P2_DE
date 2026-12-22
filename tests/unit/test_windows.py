import json

import pytest

from taxiflow.config import WindowSettings
from taxiflow.processing.windows import Totals, Trip, classify, parse


def test_half_open_windows_and_zone_independence() -> None:
    state: dict[int, int] = {}

    def arrival(second: int, zone: int = 1) -> tuple[int, bool]:
        result = classify(Trip("t", zone, second, 500), state, WindowSettings())
        return result.start, result.closed

    assert arrival(59) == (0, False)
    assert arrival(60) == (60, False)
    assert arrival(89) == (60, False)
    assert arrival(1) == (0, False)
    assert state[1] == 89
    assert arrival(90) == (60, False)
    assert arrival(59) == (0, True)
    assert arrival(59, 2) == (0, False)
    assert state == {1: 90, 2: 59}


def test_amounts_and_utc_offset() -> None:
    event = parse(
        b'{"event_id":"abc","zone_id":1,"event_time":"1970-01-01T01:00:59+01:00","fare_cents":100}',
        b"1",
    )
    assert event == Trip("abc", 1, 59, 100)
    total = Totals()
    total.add(event)
    total.add(Trip("def", 1, 58, 101))
    assert (total.count, total.cents, total.mean) == (2, 201, 100.5)


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", " "),
        ("event_id", None),
        ("event_id", "a\\b\x00"),
        ("zone_id", 2),
        ("zone_id", True),
        ("fare_cents", -1),
        ("fare_cents", False),
        ("fare_cents", None),
        ("event_time", None),
        ("event_time", "2025-01-01T01:00:00"),
        ("event_time", "invalid"),
    ],
)
def test_invalid_fields(field: str, value: object) -> None:
    row: dict[str, object] = dict(
        event_id="a", zone_id=1, event_time="2025-01-01T01:00:00Z", fare_cents=1
    )
    row[field] = value
    with pytest.raises(ValueError):
        parse(json.dumps(row).encode(), b"1")


@pytest.mark.parametrize("payload", [b"[1]", b"{", b"\xff", b"null"])
def test_malformed_bytes(payload: bytes) -> None:
    with pytest.raises(ValueError):
        parse(payload, b"1")


@pytest.mark.parametrize("token", [b"NaN", b"-Infinity", b"Infinity"])
def test_non_json_numbers_cannot_hide_in_extra_fields(token: bytes) -> None:
    payload = (
        b'{"event_id":"a","zone_id":1,"event_time":"2025-01-15T23:00:00Z",'
        b'"fare_cents":12,"other":' + token + b"}"
    )
    with pytest.raises(ValueError, match="invalid JSON"):
        parse(payload, b"1")


def test_malformed_burst_does_not_advance_event_time() -> None:
    state: dict[int, int] = {}
    invalid = 0
    good = b'{"event_id":"ok","zone_id":1,"event_time":"2025-01-15T23:00:00Z","fare_cents":12}'
    for payload in [b"{"] * 500 + [good]:
        try:
            trip = parse(payload, b"1")
        except ValueError:
            invalid += 1
            continue
        assert not classify(trip, state, WindowSettings()).closed
    assert invalid == 500
    assert state == {1: 1736982000}
