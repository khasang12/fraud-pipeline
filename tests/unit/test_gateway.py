import random

from contracts import Transaction
from gateway import FORGET_AFTER, PROBE_CARDS, Tracker, parse_decision, probe


def test_probe_passes_the_contract():
    txn = probe(PROBE_CARDS + 3, random.Random(1))
    assert Transaction.from_json(txn.to_json()) == txn
    assert txn.transaction_id.startswith("gw-")
    assert txn.card_id == "gw-card-3"


def test_decision_in_time_counts_and_records_latency():
    t = Tracker(timeout=0.2)
    t.sent("a", 10.0)
    t.decided("a", "approve", 10.05)
    t.expire(11.0)
    assert t.counts == {"sent": 1, "approve": 1}
    assert [round(x) for x in t.latencies] == [50]
    assert not t.pending


def test_timeout_fails_open_then_late_decision_is_counted():
    t = Tracker(timeout=0.2)
    t.sent("a", 10.0)
    t.sent("b", 10.1)
    t.expire(10.25)
    assert t.counts["fail_open"] == 1 and list(t.pending) == ["b"]
    t.decided("a", "decline", 10.5)
    assert t.counts["late"] == 1 and "decline" not in t.counts
    assert round(t.latencies[0]) == 500


def test_decision_past_timeout_before_expire_still_fails_open():
    t = Tracker(timeout=0.2)
    t.sent("a", 10.0)
    t.decided("a", "approve", 10.3)
    assert t.counts == {"sent": 1, "fail_open": 1, "late": 1}


def test_unknown_and_forgotten_decisions_are_ignored():
    t = Tracker(timeout=0.2)
    t.sent("a", 10.0)
    t.expire(10.0 + FORGET_AFTER + 1)
    t.decided("a", "approve", 10.0 + FORGET_AFTER + 2)
    t.decided("replayed-txn", "approve", 11.0)
    assert t.counts == {"sent": 1, "fail_open": 1}
    assert not t.expired and not t.latencies


def test_report_percentiles():
    t = Tracker(timeout=0.2)
    t.latencies = [float(i) for i in range(1, 101)]
    r = t.report()
    assert r["p50_ms"] == 50.5 and r["p99_ms"] == 99.0


def test_parse_decision_rejects_invalid_contract_data():
    assert parse_decision(b'{"schema_version":1,"transaction_id":"x"}') is None
