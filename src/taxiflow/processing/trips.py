"""Canonical replay events from the January 2025 TLC rows."""

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

NYC = ZoneInfo("America/New_York")


def normalize(
    row_number: int,
    local_time: datetime,
    zone: int | None,
    fare: float | None,
    zones: dict[int, str],
) -> dict[str, str | int]:
    if zone not in zones or zone is None:
        raise ValueError("unknown_zone")
    if fare is None or not Decimal(str(fare)).is_finite() or fare < 0:
        raise ValueError("invalid_fare")
    utc = local_time.replace(tzinfo=NYC).astimezone(UTC)
    cents = (Decimal(str(fare)) * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    return {
        "event_id": f"yellow-202501-{row_number:08d}",
        "event_time": utc.isoformat().replace("+00:00", "Z"),
        "zone_id": zone,
        "zone_name": zones[zone],
        "fare_cents": int(cents),
    }
