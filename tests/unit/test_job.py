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
