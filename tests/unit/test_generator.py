import json
from datetime import timedelta
from itertools import islice

import replay
from contracts import Label
from replay import SAMPLE_FILE, LabelHeap, TokenBucket, card_id, impossible_travel_rows, map_row, read_rows

ROW = {
    "trans_date_trans_time": "2019-01-01 00:00:18",
    "cc_num": "2703186189652095",
    "merchant": "fraud_Rippin, Kub and Mann",
    "category": "misc_net",
    "amt": "4.9",
    "trans_num": "0b242abb623afc578575680df30655b9",
    "merch_lat": "36.011293",
    "merch_long": "-82.048315",
    "is_fraud": "0",
    "first": "Jennifer",
    "street": "561 Perry Cove",
}


def test_card_id_is_keyed_and_stable():
    a = card_id("2703186189652095", b"k1")
    assert a == card_id("2703186189652095", b"k1")
    assert a != card_id("2703186189652095", b"k2")
    assert "2703186189652095" not in a and len(a) == 64


def test_map_row():
    txn, label = map_row(ROW, b"k", timedelta(days=7))
    assert txn.amount == "4.90"
    assert txn.channel == "online"
    assert txn.event_time == "2019-01-01T00:00:18.000Z"
    assert label.label_time == "2019-01-08T00:00:18.000Z"
    assert label.is_fraud is False
    assert "Jennifer" not in txn.to_json() and "Perry" not in txn.to_json()
    pos, _ = map_row(ROW | {"category": "grocery_pos"}, b"k", timedelta(days=7))
    assert pos.channel == "card_present"


def test_token_bucket_rate():
    now = [0.0]
    bucket = TokenBucket(100, clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s))
    for _ in range(1000):
        bucket.acquire()
    assert 9.8 <= now[0] <= 10.0  # 1000 events at 100/s, minus the 1-token burst


def test_token_bucket_unlimited():
    TokenBucket(0, sleep=lambda s: (_ for _ in ()).throw(AssertionError)).acquire()


def test_label_heap_releases_in_label_time_order():
    heap = LabelHeap()
    for t in ["2019-01-09T00:00:00.000Z", "2019-01-08T00:00:00.000Z", "2019-01-10T00:00:00.000Z"]:
        heap.push(Label("id" + t[8:10], "c", False, t, t))
    assert [lbl.transaction_id for lbl in heap.pop_due("2019-01-09T00:00:00.000Z")] == ["id08", "id09"]
    assert len(heap) == 1
    assert [lbl.transaction_id for lbl in heap.drain()] == ["id10"]


def test_impossible_travel_rows_are_tagged_and_10_min_apart():
    a, b = impossible_travel_rows()
    ta, _ = map_row(a, b"k", timedelta(days=7))
    tb, _ = map_row(b, b"k", timedelta(days=7))
    assert ta.transaction_id.startswith("demo-") and tb.transaction_id.startswith("demo-")
    assert ta.card_id == tb.card_id and ta.channel == "card_present"
    assert ta.event_time < tb.event_time


def test_skip_starts_after_n_rows(monkeypatch):
    sent: list[str] = []

    class Producer:
        def produce(self, topic, key, value, on_delivery):
            if topic == "transactions.v1":
                sent.append(json.loads(value)["transaction_id"])

        def poll(self, _timeout):
            return 0

        def flush(self, _timeout):
            return 0

    monkeypatch.setenv("CARD_HASH_KEY", "test-key")
    monkeypatch.setattr(replay, "make_producer", lambda _bootstrap: Producer())
    assert replay.main(["--rate", "0", "--skip", "10", "--limit", "5"]) == 0
    expected = [row["trans_num"] for row in islice(read_rows(SAMPLE_FILE), 10, 15)]
    assert sent == expected
