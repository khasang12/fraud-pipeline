"""Tests for the pure parts of the Flink job. B and C: extend these as the stubs get real."""

import json
from pathlib import Path

import pytest

from contracts import ContractError, DeadLetter, Transaction
from job import decision, model
from job.detectors import DETECTORS

TXN = Transaction.from_json((Path(__file__).parents[1] / "contract/examples/transactions.json").read_text())


@pytest.mark.parametrize("name", DETECTORS)
def test_stub_detector_contract(name):
    hit, state = DETECTORS[name](TXN, None)
    assert hit is None
    hit, _ = DETECTORS[name](TXN, state)  # second event for the same card
    assert hit is None


def test_decide_without_alerts_approves():
    d = decision.decide(TXN, [], model.score(TXN), model.MODEL_VERSION)
    assert d.decision == "approve" and d.reasons == [] and d.transaction_id == TXN.transaction_id


def test_decide_thresholds():
    from contracts import Alert, now_iso

    alert_vel = Alert(
        alert_id="a1",
        transaction_id=TXN.transaction_id,
        card_id=TXN.card_id,
        rule="VELOCITY",
        details={},
        event_time=TXN.event_time,
        created_at=now_iso(),
    )
    alert_travel = Alert(
        alert_id="a2",
        transaction_id=TXN.transaction_id,
        card_id=TXN.card_id,
        rule="IMPOSSIBLE_TRAVEL",
        details={},
        event_time=TXN.event_time,
        created_at=now_iso(),
    )

    # Moderate score -> review
    d_score_mid = decision.decide(TXN, [], 0.30, model.MODEL_VERSION)
    assert d_score_mid.decision == "review"
    assert "ELEVATED_MODEL_SCORE" in d_score_mid.reasons

    # High score -> decline
    d_score_high = decision.decide(TXN, [], 0.70, model.MODEL_VERSION)
    assert d_score_high.decision == "decline"
    assert "HIGH_MODEL_SCORE" in d_score_high.reasons

    # Velocity alert -> review
    d_alert_vel = decision.decide(TXN, [alert_vel], 0.05, model.MODEL_VERSION)
    assert d_alert_vel.decision == "review"
    assert "VELOCITY" in d_alert_vel.reasons

    # Impossible travel alone does not send to review (spec D21), but stays in reasons
    d_alert_travel = decision.decide(TXN, [alert_travel], 0.05, model.MODEL_VERSION)
    assert d_alert_travel.decision == "approve"
    assert d_alert_travel.reasons == ["IMPOSSIBLE_TRAVEL"]

    # With an elevated model score the model is the reason for review
    d_travel_score = decision.decide(TXN, [alert_travel], 0.30, model.MODEL_VERSION)
    assert d_travel_score.decision == "review"
    assert d_travel_score.reasons == ["IMPOSSIBLE_TRAVEL", "ELEVATED_MODEL_SCORE"]

    # Blacklist -> review only (spec D20)
    alert_bl = Alert(**{**alert_vel.__dict__, "alert_id": "a3", "rule": "BLACKLIST"})
    d_alert_bl = decision.decide(TXN, [alert_bl], 0.05, model.MODEL_VERSION)
    assert d_alert_bl.decision == "review"
    assert d_alert_bl.reasons == ["BLACKLIST"]


def test_bad_message_becomes_dead_letter():
    raw = '{"schema_version":1,"transaction_id":"x"}'
    with pytest.raises(ContractError) as e:
        Transaction.from_json(raw)
    dl = DeadLetter.of("transactions.v1", raw, str(e.value), "flink-job")
    assert DeadLetter.from_json(dl.to_json()) == dl
    assert json.loads(dl.to_json())["raw"] == raw


def test_dead_letter_truncates_raw():
    dl = DeadLetter.of("transactions.v1", "x" * 20_000, "too big", "flink-job")
    assert len(dl.raw) == 10_000
