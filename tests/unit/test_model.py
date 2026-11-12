"""Unit tests for the online ML model in flink-job/job/model.py."""

from __future__ import annotations

from pathlib import Path

import pytest

from contracts import Label, Transaction, iso, now_iso, parse_iso
from job import model
from job.model import OnlineFraudModel

TXN_JSON = (Path(__file__).parents[1] / "contract/examples/transactions.json").read_text()
TXN_SAMPLE = Transaction.from_json(TXN_JSON)


@pytest.fixture(autouse=True)
def _reset_model_state() -> None:
    model.reset_model()


def test_model_version_matches_convention() -> None:
    assert model.MODEL_VERSION == "sgd-lr-1"


def test_extract_features_keys_and_values() -> None:
    m = OnlineFraudModel()
    features = m.extract_features(TXN_SAMPLE)
    assert "amount_log" in features
    assert "hour" in features
    assert "day_of_week" in features
    assert "category" in features
    assert "is_online" in features
    assert "lat" in features
    assert "lon" in features

    dt = parse_iso(TXN_SAMPLE.event_time)
    assert features["hour"] == dt.hour
    assert features["day_of_week"] == dt.weekday()
    assert features["category"] == TXN_SAMPLE.category
    assert features["is_online"] == (1.0 if TXN_SAMPLE.channel == "online" else 0.0)
    assert features["lat"] == TXN_SAMPLE.lat
    assert features["lon"] == TXN_SAMPLE.lon


def test_score_range() -> None:
    s = model.score(TXN_SAMPLE)
    assert isinstance(s, float)
    assert 0.0 <= s <= 1.0


def test_delayed_feedback_learn_updates_weights() -> None:
    m = OnlineFraudModel()
    s_before = m.score(TXN_SAMPLE)
    assert TXN_SAMPLE.transaction_id in m.pending_features

    label = Label(
        transaction_id=TXN_SAMPLE.transaction_id,
        card_id=TXN_SAMPLE.card_id,
        is_fraud=True,
        event_time=TXN_SAMPLE.event_time,
        label_time=now_iso(),
    )
    m.learn(label)

    # Feature should be consumed from pending buffer
    assert TXN_SAMPLE.transaction_id not in m.pending_features

    # Training multiple fraud examples increases the score for this feature vector
    for i in range(10):
        t = Transaction(
            transaction_id=f"train-fraud-{i}",
            card_id=TXN_SAMPLE.card_id,
            event_time=TXN_SAMPLE.event_time,
            amount=TXN_SAMPLE.amount,
            currency=TXN_SAMPLE.currency,
            merchant_id=TXN_SAMPLE.merchant_id,
            category=TXN_SAMPLE.category,
            channel=TXN_SAMPLE.channel,
            lat=TXN_SAMPLE.lat,
            lon=TXN_SAMPLE.lon,
            produced_at=TXN_SAMPLE.produced_at,
        )
        m.score(t)
        lbl = Label(
            transaction_id=f"train-fraud-{i}",
            card_id=TXN_SAMPLE.card_id,
            is_fraud=True,
            event_time=TXN_SAMPLE.event_time,
            label_time=now_iso(),
        )
        m.learn(lbl)

    s_after = m.score(TXN_SAMPLE)
    assert s_after > s_before


def test_unmatched_label_is_ignored_safely() -> None:
    label = Label(
        transaction_id="unknown-txn-id",
        card_id="some-card",
        is_fraud=True,
        event_time=now_iso(),
        label_time=now_iso(),
    )
    # Should not raise any error
    model.learn(label)


def test_buffer_stays_bounded() -> None:
    small_capacity = 5
    m = OnlineFraudModel(capacity=small_capacity)
    for i in range(20):
        t = Transaction(
            transaction_id=f"txn-{i}",
            card_id=f"card-{i}",
            event_time=iso(parse_iso("2026-11-06T12:00:00.000Z")),
            amount="10.00",
            currency="USD",
            merchant_id="merchant_1",
            category="grocery_pos",
            channel="card_present",
            lat=40.7,
            lon=-74.0,
            produced_at=now_iso(),
        )
        m.score(t)

    assert len(m.pending_features) == small_capacity
    # Oldest transactions (0..14) should have been evicted
    assert "txn-0" not in m.pending_features
    # Newest transactions (15..19) should be retained
    for i in range(15, 20):
        assert f"txn-{i}" in m.pending_features


def test_learning_legit_examples_lowers_score() -> None:
    m = OnlineFraudModel()
    s_before = m.score(TXN_SAMPLE)
    for i in range(20):
        t = Transaction.from_json(TXN_JSON.replace(TXN_SAMPLE.transaction_id, f"legit-{i}"))
        m.score(t)
        m.learn(Label(t.transaction_id, t.card_id, False, t.event_time, now_iso()))
    assert m.score(TXN_SAMPLE) < s_before
