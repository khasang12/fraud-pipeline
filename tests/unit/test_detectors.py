"""Unit tests for the fraud rule detectors in flink-job/job/detectors.py."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from contracts import Transaction, iso, now_iso
from job.detectors import (
    add_to_blacklist,
    blacklist,
    haversine_km,
    impossible_travel,
    load_blacklist,
    velocity,
)


def _make_txn(
    txn_id: str,
    card_id: str,
    dt: datetime,
    lat: float = 40.7128,
    lon: float = -74.0060,
    channel: str = "card_present",
) -> Transaction:
    return Transaction(
        transaction_id=txn_id,
        card_id=card_id,
        event_time=iso(dt),
        amount="50.00",
        currency="USD",
        merchant_id="merchant_1",
        category="shopping_pos",
        channel=channel,
        lat=lat,
        lon=lon,
        produced_at=now_iso(),
    )


def test_haversine_distance_ny_to_la() -> None:
    # NY to LA is approximately 3,935 km
    dist = haversine_km(40.7128, -74.0060, 34.0522, -118.2437)
    assert 3900 < dist < 4000


def test_velocity_detector_triggers_after_five() -> None:
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
    card = "test-card-vel"
    state = None

    # First 5 transactions within 30 seconds -> no alert
    for i in range(5):
        txn = _make_txn(f"tx-vel-{i}", card, t0 + timedelta(seconds=i * 5))
        alert, state = velocity(txn, state)
        assert alert is None

    # 6th transaction within 60s window -> alert!
    txn6 = _make_txn("tx-vel-5", card, t0 + timedelta(seconds=35))
    alert6, state = velocity(txn6, state)
    assert alert6 is not None
    assert alert6.rule == "VELOCITY"
    assert alert6.details["count"] == 6

    # Subsequent transaction 70s later -> older transactions evicted -> no alert
    txn_later = _make_txn("tx-vel-later", card, t0 + timedelta(seconds=120))
    alert_later, state = velocity(txn_later, state)
    assert alert_later is None


def test_impossible_travel_triggers_above_900_kmh() -> None:
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
    card = "test-card-travel"

    # Step 1: Card-present transaction in New York
    txn_ny = _make_txn("tx-ny", card, t0, lat=40.7128, lon=-74.0060, channel="card_present")
    alert1, state = impossible_travel(txn_ny, None)
    assert alert1 is None

    # Step 2: Card-present transaction in Los Angeles 10 minutes later (impossible speed ~23k km/h)
    txn_la = _make_txn(
        "tx-la",
        card,
        t0 + timedelta(minutes=10),
        lat=34.0522,
        lon=-118.2437,
        channel="card_present",
    )
    alert2, state = impossible_travel(txn_la, state)
    assert alert2 is not None
    assert alert2.rule == "IMPOSSIBLE_TRAVEL"
    assert alert2.details["speed_kmh"] > 900.0
    assert alert2.details["distance_km"] > 3900.0


def test_impossible_travel_ignores_online_transactions() -> None:
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
    card = "test-card-online"

    txn_ny = _make_txn("tx-ny", card, t0, lat=40.7128, lon=-74.0060, channel="card_present")
    _, state = impossible_travel(txn_ny, None)

    # Online transaction 1 minute later in LA should not trigger travel alert
    txn_online = _make_txn(
        "tx-online",
        card,
        t0 + timedelta(minutes=1),
        lat=34.0522,
        lon=-118.2437,
        channel="online",
    )
    alert, _ = impossible_travel(txn_online, state)
    assert alert is None


def test_blacklist_detector_bloom_filter() -> None:
    card_bad = "card-fraud-12345"
    card_good = "card-legit-99999"
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)

    txn_good = _make_txn("tx-good", card_good, t0)
    alert_good, _ = blacklist(txn_good, None)
    assert alert_good is None

    add_to_blacklist(card_bad)
    txn_bad = _make_txn("tx-bad", card_bad, t0)
    alert_bad, _ = blacklist(txn_bad, None)
    assert alert_bad is not None
    assert alert_bad.rule == "BLACKLIST"


def test_load_blacklist_from_file(tmp_path: Path) -> None:
    path = tmp_path / "blacklist.txt"
    path.write_text("# comment\ncard-file-1\n\ncard-file-2\n")
    assert load_blacklist(str(path)) == 2
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
    alert, _ = blacklist(_make_txn("tx-file", "card-file-2", t0), None)
    assert alert is not None


def test_load_blacklist_missing_file_is_empty(tmp_path: Path) -> None:
    assert load_blacklist(str(tmp_path / "absent.txt")) == 0
    assert load_blacklist("") == 0


def test_impossible_travel_out_of_order_keeps_newer_baseline() -> None:
    t0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
    _, state = impossible_travel(_make_txn("tx-new", "card-ooo", t0), None)
    late = _make_txn("tx-late", "card-ooo", t0 - timedelta(hours=1), lat=34.0522, lon=-118.2437)
    alert, new_state = impossible_travel(late, state)
    assert alert is None
    assert new_state == state
