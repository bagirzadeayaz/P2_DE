"""Validation and event-time classification without external services."""

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Never

from taxiflow.config import WindowSettings


@dataclass(frozen=True)
class Trip:
    identity: str
    zone: int
    second: int
    cents: int


def _invalid_number(token: str) -> Never:
    # Python's default JSON decoder also accepts NaN and signed infinities.
    raise ValueError(f"Non-JSON number: {token}")


def parse(payload: bytes, key: bytes | None) -> Trip:
    try:
        row = json.loads(payload.decode("utf-8"), parse_constant=_invalid_number)
    except (ValueError, RecursionError) as error:
        raise ValueError("invalid JSON or UTF-8") from error
    if not isinstance(row, dict):
        raise ValueError("expected a JSON object")
    identity = row.get("event_id")
    if (
        not isinstance(identity, str)
        or not identity.isascii()
        or not identity.isprintable()
        or not identity.strip()
        or len(identity) > 128
    ):
        raise ValueError("invalid event_id")
    zone = row.get("zone_id")
    if type(zone) is not int or not 1 <= zone <= 263 or str(zone).encode() != key:
        raise ValueError("invalid zone_id or mismatched Kafka key")
    fare = row.get("fare_cents")
    if type(fare) is not int or not 0 <= fare <= 2_147_483_647:
        raise ValueError("invalid fare_cents")
    try:
        raw_time = row.get("event_time")
        if not isinstance(raw_time, str):
            raise ValueError
        instant = datetime.fromisoformat(raw_time)
        if instant.tzinfo is None or instant.microsecond:
            raise ValueError
        second = int(instant.timestamp())
    except (TypeError, ValueError, OverflowError, OSError) as error:
        raise ValueError("expected timezone-aware event_time in whole seconds") from error
    return Trip(identity, zone, second, fare)


@dataclass
class Totals:
    count: int = 0
    cents: int = 0

    def add(self, trip: Trip) -> None:
        self.count += 1
        self.cents += trip.cents

    @property
    def mean(self) -> float:
        return self.cents / self.count


@dataclass(frozen=True)
class Decision:
    start: int
    watermark: int
    closed: bool


def classify(trip: Trip, maxima: dict[int, int], settings: WindowSettings) -> Decision:
    width = settings.window_seconds
    start = trip.second - trip.second % width
    high = max(maxima.get(trip.zone, trip.second), trip.second)
    maxima[trip.zone] = high
    watermark = high - settings.allowed_lateness_seconds
    return Decision(start, watermark, watermark >= start + width)
