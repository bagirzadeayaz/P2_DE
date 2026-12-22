from datetime import datetime

import pytest

from taxiflow.processing.trips import normalize

DROP_OFF = datetime(2025, 1, 15, 18, 5, 6)
ZONES = {161: "Midtown Center"}


def test_stable_utc_event_and_fare_rounding() -> None:
    event = normalize(12, DROP_OFF, 161, 1.005, ZONES)
    assert event == {
        "event_id": "yellow-202501-00000012",
        "event_time": "2025-01-15T23:05:06Z",
        "zone_id": 161,
        "zone_name": "Midtown Center",
        "fare_cents": 101,
    }
    assert event == normalize(12, DROP_OFF, 161, 1.005, ZONES)
    assert event["event_id"] != normalize(13, DROP_OFF, 161, 1.005, ZONES)["event_id"]


@pytest.mark.parametrize("zone", [None, 264, 265])
def test_reject_unknown_zone(zone: int | None) -> None:
    with pytest.raises(ValueError, match="unknown_zone"):
        normalize(0, DROP_OFF, zone, 5.5, ZONES)


@pytest.mark.parametrize("fare", [None, -1, float("nan"), float("inf")])
def test_invalid_fare(fare: float | None) -> None:
    with pytest.raises(ValueError, match="invalid_fare"):
        normalize(0, DROP_OFF, 161, fare, ZONES)
