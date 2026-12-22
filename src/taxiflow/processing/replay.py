"""Schedule faults against real subsequent arrivals in the same zone."""

import json
import math
import random
from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

from taxiflow.config import WindowSettings


@dataclass(frozen=True)
class Faults:
    seed: int = 42
    within: float = 0.05
    expired: float = 0.03
    malformed: float = 0.02

    def __post_init__(self) -> None:
        rates = (self.within, self.expired, self.malformed)
        if any(not 0 <= rate <= 1 for rate in rates) or sum(rates) > 1:
            raise ValueError("Fault rates must be nonnegative fractions totaling at most one")


@dataclass(frozen=True)
class Record:
    send_at: int
    key: str
    identity: str
    payload: str


def delay(elapsed: float, offset: int, speed: float) -> float:
    if speed < 0 or not math.isfinite(speed):
        raise ValueError("Replay speed must be finite and nonnegative")
    return max(0.0, offset / speed - elapsed) if speed else 0.0


def schedule(lines: list[str], faults: Faults, settings: WindowSettings) -> list[Record]:
    rng = random.Random(faults.seed)
    events = [json.loads(line) for line in lines]
    times = [int(datetime.fromisoformat(row["event_time"]).timestamp()) for row in events]
    if not events or times != sorted(times):
        raise ValueError("Expected nonempty, time-ordered trips")
    zones: dict[int, list[tuple[int, int]]] = defaultdict(list)
    for i, event in enumerate(events):
        zones[event["zone_id"]].append((times[i], i))

    # Hold selected rows until immediately after a later, unmodified witness.
    candidates = list(range(len(events)))
    rng.shuffle(candidates)
    held: dict[int, int] = {}
    reserved: set[int] = set()
    for expired, rate in [(True, faults.expired), (False, faults.within)]:
        remaining = math.ceil(rate * len(events))
        for i in candidates:
            if not remaining:
                break
            if i in reserved:
                continue
            end = times[i] - times[i] % settings.window_seconds + settings.window_seconds
            boundary = end + settings.allowed_lateness_seconds
            zone = zones[events[i]["zone_id"]]
            pos = bisect_left(zone, (boundary if expired else times[i] + 1, -1))
            if pos == len(zone):
                continue
            timestamp, witness = zone[pos]
            if witness in held or (not expired and timestamp >= boundary):
                continue
            held[i] = witness
            reserved.update((i, witness))
            remaining -= 1
        if remaining:
            raise ValueError("Insufficient same-zone arrivals for the requested delays")

    available = [i for i in candidates if i not in reserved]
    bad_count = math.ceil(faults.malformed * len(events))
    if bad_count > len(available):
        raise ValueError("Requested faults leave too few valid events")
    bad = {index: n for n, index in enumerate(available[:bad_count])}

    # Prefer an arrival in the next minute, while keeping the same seeded
    # records and outcomes. Sparse zones may only have a same-window witness.
    for i, witness in held.items():
        end = times[i] - times[i] % settings.window_seconds + settings.window_seconds
        if times[witness] >= end:
            continue
        zone = zones[events[i]["zone_id"]]
        first = bisect_left(zone, (end, -1))
        stop = bisect_left(zone, (end + settings.allowed_lateness_seconds, -1))
        for _, later in zone[first:stop]:
            if later not in held and later not in bad:
                held[i] = later
                break

    result = []
    for i in sorted(candidates, key=lambda j: (held.get(j, j), j in held, j)):
        row = events[i]
        payload = lines[i]
        if i in bad:
            if bad[i] % 2:
                del row["fare_cents"]
                payload = json.dumps(row, sort_keys=True)
            else:
                payload = payload[:-1]
        result.append(Record(times[held.get(i, i)], str(row["zone_id"]), row["event_id"], payload))
    return result
