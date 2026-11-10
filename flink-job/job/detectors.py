"""Fraud rules (owner: Member B).

Each detector is a pure function `fn(txn, state) -> (alert | None, new_state)`.
`state` is whatever the detector returned last time for this card (None on the first
event, or after the 24 h state TTL expires). FraudFunction stores it in Flink keyed state,
so detectors stay unit-testable without Flink. State must be picklable.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Callable, Iterator, Mapping
from enum import Enum
from typing import Any

from contracts import Alert, Transaction, now_iso, parse_iso

Detector = Callable[[Transaction, Any], tuple[Alert | None, Any]]


class Rule(str, Enum):
    VELOCITY = "VELOCITY"
    IMPOSSIBLE_TRAVEL = "IMPOSSIBLE_TRAVEL"
    BLACKLIST = "BLACKLIST"

    @classmethod
    def from_detector(cls, name: str) -> Rule:
        try:
            return cls[name.upper()]
        except KeyError as exc:
            raise ValueError(f"unknown detector rule: {name}") from exc


class DetectorRegistry(Mapping[str, Detector]):
    """Immutable-by-convention registry used by Flink without coupling detectors to PyFlink."""

    def __init__(self, detectors: Mapping[str, Detector]) -> None:
        self._detectors = dict(detectors)

    def __getitem__(self, name: str) -> Detector:
        return self._detectors[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._detectors)

    def __len__(self) -> int:
        return len(self._detectors)


# Maximum physical speed threshold for card-present transactions in km/h
MAX_TRAVEL_SPEED_KMH = 900.0

# Velocity rule: alert when more than 5 events occur within 60 seconds
VELOCITY_WINDOW_SECONDS = 60.0
VELOCITY_MAX_COUNT = 5


def make_alert(txn: Transaction, detector_name: str, details: dict[str, Any]) -> Alert:
    # Deterministic id, so a replayed alert collapses in ClickHouse's ReplacingMergeTree.
    rule = Rule.from_detector(detector_name)
    return Alert(
        alert_id=f"{txn.transaction_id}:{rule.value}",
        transaction_id=txn.transaction_id,
        card_id=txn.card_id,
        rule=rule.value,
        details=details,
        event_time=txn.event_time,
        created_at=now_iso(),
    )


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate great-circle distance between two points on Earth in kilometers."""
    r = 6371.0  # Earth radius in km
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return r * c


def velocity(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """Keep event times of the last 60 s; alert when more than 5."""
    current_ts = parse_iso(txn.event_time).timestamp()
    past_timestamps: list[float] = state if isinstance(state, list) else []

    # Retain only timestamps within the rolling 60s window
    window_timestamps = [t for t in past_timestamps if 0.0 <= current_ts - t <= VELOCITY_WINDOW_SECONDS]
    window_timestamps.append(current_ts)

    if len(window_timestamps) > VELOCITY_MAX_COUNT:
        details = {
            "count": len(window_timestamps),
            "threshold": VELOCITY_MAX_COUNT,
            "window_seconds": VELOCITY_WINDOW_SECONDS,
        }
        return make_alert(txn, "velocity", details), window_timestamps

    return None, window_timestamps


def impossible_travel(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """Keep the last card-present location; alert above 900 km/h."""
    # Only card-present transactions are constrained by physical travel
    if txn.channel != "card_present":
        return None, state

    current_time = parse_iso(txn.event_time)
    current_loc = {"lat": float(txn.lat), "lon": float(txn.lon), "time": txn.event_time}

    if not isinstance(state, dict) or "lat" not in state or "lon" not in state or "time" not in state:
        return None, current_loc

    prev_time = parse_iso(str(state["time"]))
    dt_seconds = (current_time - prev_time).total_seconds()

    # If subsequent event is later in time, verify travel speed
    if dt_seconds > 0:
        dist_km = haversine_km(float(state["lat"]), float(state["lon"]), float(txn.lat), float(txn.lon))
        speed_kmh = (dist_km / dt_seconds) * 3600.0

        if speed_kmh > MAX_TRAVEL_SPEED_KMH:
            details = {
                "distance_km": round(dist_km, 2),
                "speed_kmh": round(speed_kmh, 1),
                "time_delta_seconds": round(dt_seconds, 1),
                "prev_lat": float(state["lat"]),
                "prev_lon": float(state["lon"]),
                "prev_time": state["time"],
            }
            return make_alert(txn, "impossible_travel", details), current_loc

    return None, current_loc


class BloomFilter:
    """Standard-library Bloom filter for blacklist card lookups (1M items, ~1% FPR)."""

    def __init__(self, size_bits: int = 9_585_058, num_hashes: int = 7) -> None:
        self.size_bits = size_bits
        self.num_hashes = num_hashes
        self.bitarray = bytearray((size_bits + 7) // 8)

    def _hashes(self, item: str) -> list[int]:
        digest = hashlib.sha256(item.encode("utf-8")).digest()
        h1 = int.from_bytes(digest[:8], "big")
        h2 = int.from_bytes(digest[8:16], "big") | 1
        return [(h1 + i * h2) % self.size_bits for i in range(self.num_hashes)]

    def add(self, item: str) -> None:
        for bit_index in self._hashes(item):
            self.bitarray[bit_index // 8] |= 1 << (bit_index % 8)

    def __contains__(self, item: str) -> bool:
        for bit_index in self._hashes(item):
            if not (self.bitarray[bit_index // 8] & (1 << (bit_index % 8))):
                return False
        return True


# Global blacklist Bloom filter instance
BLACKLIST_FILTER = BloomFilter()


def add_to_blacklist(card_id: str) -> None:
    BLACKLIST_FILTER.add(card_id)


def blacklist(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """Bloom filter lookup of card_id. Not per-card state."""
    if txn.card_id in BLACKLIST_FILTER:
        details = {
            "reason": "Card ID found in blacklist Bloom filter",
            "card_id": txn.card_id,
        }
        return make_alert(txn, "blacklist", details), state

    return None, state


DETECTORS = DetectorRegistry(
    {
        "velocity": velocity,
        "impossible_travel": impossible_travel,
        "blacklist": blacklist,
    }
)
