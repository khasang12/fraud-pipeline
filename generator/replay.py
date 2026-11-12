"""Replay the Sparkov CSV into Kafka at a fixed rate, with delayed labels."""

from __future__ import annotations

import argparse
import csv
import hashlib
import heapq
import hmac
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import islice
from pathlib import Path
from typing import Any

from contracts import TOPICS, Label, Transaction, iso, now_iso

log = logging.getLogger("generator")

SAMPLE_FILE = Path(__file__).resolve().parent.parent / "data" / "sample" / "sparkov_sample.csv"
DEMO_ID_PREFIX = "demo-"


def card_id(cc_num: str, key: bytes) -> str:
    # Keyed hash: card numbers are a small space, so a plain SHA-256 could be reversed
    # by hashing every possible number.
    return hmac.new(key, cc_num.encode(), hashlib.sha256).hexdigest()


def map_row(row: dict[str, str], key: bytes, label_delay: timedelta) -> tuple[Transaction, Label]:
    event = datetime.strptime(row["trans_date_trans_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    cid = card_id(row["cc_num"], key)
    txn = Transaction(
        transaction_id=row["trans_num"],
        card_id=cid,
        event_time=iso(event),
        amount=f"{float(row['amt']):.2f}",
        currency="USD",
        merchant_id=row["merchant"],
        category=row["category"],
        channel="online" if row["category"].endswith("_net") else "card_present",
        lat=float(row["merch_lat"]),
        lon=float(row["merch_long"]),
        produced_at="",
    )
    label = Label(
        transaction_id=txn.transaction_id,
        card_id=cid,
        is_fraud=row["is_fraud"] == "1",
        event_time=txn.event_time,
        label_time=iso(event + label_delay),
    )
    return txn, label


def read_rows(path: Path) -> Iterator[dict[str, str]]:
    with path.open(newline="") as f:
        yield from csv.DictReader(f)


def impossible_travel_rows() -> list[dict[str, str]]:
    """New York, then Los Angeles 10 minutes later, card present, for one demo card."""
    t0 = datetime.now(UTC).replace(microsecond=0)
    base = {"cc_num": "demo-card-0001", "category": "shopping_pos", "amt": "25.00", "is_fraud": "1"}
    stops = [
        ("New York", 40.7128, -74.0060, t0),
        ("Los Angeles", 34.0522, -118.2437, t0 + timedelta(minutes=10)),
    ]
    return [
        base
        | {
            "trans_num": f"{DEMO_ID_PREFIX}{int(t.timestamp())}-{i}",
            "merchant": f"demo_{city.replace(' ', '_').lower()}",
            "trans_date_trans_time": t.strftime("%Y-%m-%d %H:%M:%S"),
            "merch_lat": str(lat),
            "merch_long": str(lon),
        }
        for i, (city, lat, lon, t) in enumerate(stops)
    ]


class TokenBucket:
    def __init__(
        self,
        rate: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # Scheduled send times instead of a float token count: a token count refilled by
        # tiny clock deltas can stall when the deltas round to zero.
        self.rate = rate
        self.interval = 1 / rate if rate > 0 else 0.0
        self.burst = max(1.0, rate * 0.01) * self.interval
        self.clock, self.sleep = clock, sleep
        self.next = clock()

    def acquire(self) -> None:
        if self.rate <= 0:
            return
        now = self.clock()
        self.next = max(self.next, now - self.burst)
        if self.next > now:
            self.sleep(self.next - now)
        self.next += self.interval


class LabelHeap:
    """Holds labels until replay event time reaches their label_time."""

    def __init__(self) -> None:
        self._heap: list[tuple[str, int, Label]] = []
        self._seq = 0

    def push(self, label: Label) -> None:
        # ISO timestamps with a fixed format sort correctly as strings.
        heapq.heappush(self._heap, (label.label_time, self._seq, label))
        self._seq += 1

    def pop_due(self, event_time: str) -> Iterator[Label]:
        while self._heap and self._heap[0][0] <= event_time:
            yield heapq.heappop(self._heap)[2]

    def drain(self) -> Iterator[Label]:
        while self._heap:
            yield heapq.heappop(self._heap)[2]

    def __len__(self) -> int:
        return len(self._heap)


def make_producer(bootstrap: str) -> Any:
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 5,
        }
    )


def run(args: argparse.Namespace) -> int:
    key = os.environ.get("CARD_HASH_KEY", "")
    if not key or key == "change-me":
        log.error("CARD_HASH_KEY is not set; run `make env`")
        return 2
    producer = make_producer(os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9094"))
    delay = timedelta(days=float(os.environ.get("LABEL_DELAY_DAYS", "7")))
    bucket = TokenBucket(args.rate)
    labels = LabelHeap()
    stats = {"sent": 0, "failed": 0}
    stopping = False

    def on_signal(signum: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def on_delivery(err: object, _msg: object) -> None:
        if err is not None:
            stats["failed"] += 1

    def send(topic: str, key_: str, value: str) -> None:
        while True:
            try:
                producer.produce(topic, key=key_, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    if args.scenario == "impossible-travel":
        rows: Iterator[dict[str, str]] = iter(impossible_travel_rows())
    else:
        path = Path(args.data_file) if args.data_file else SAMPLE_FILE
        if not path.exists():
            log.error("data file not found: %s", path)
            return 2
        log.info("replaying %s at %s events/s", path, args.rate or "max")
        # Skipped rows are not sent (labels included): they belong to an earlier sweep step.
        rows = islice(read_rows(path), args.skip, None)

    last_event = ""
    started = last_log = time.monotonic()
    for row in rows:
        if stopping or (args.limit and stats["sent"] >= args.limit):
            break
        txn, label = map_row(row, key.encode(), delay)
        if txn.event_time < last_event:
            log.debug("event time went backwards at %s", txn.transaction_id)
        last_event = max(last_event, txn.event_time)
        bucket.acquire()
        txn = replace(txn, produced_at=now_iso())
        send(TOPICS["transactions"], txn.card_id, txn.to_json())
        stats["sent"] += 1
        labels.push(label)
        for due in labels.pop_due(last_event):
            send(TOPICS["labels"], due.card_id, due.to_json())
        if time.monotonic() - last_log >= 5:
            last_log = time.monotonic()
            rate = stats["sent"] / (last_log - started)
            log.info(
                {
                    "sent": stats["sent"],
                    "rate": round(rate),
                    "failed": stats["failed"],
                    "pending_labels": len(labels),
                }
            )

    for due in labels.drain():
        send(TOPICS["labels"], due.card_id, due.to_json())
    remaining = producer.flush(30)
    elapsed = time.monotonic() - started
    log.info(
        {
            "done": True,
            "sent": stats["sent"],
            "rate": round(stats["sent"] / max(elapsed, 1e-9)),
            "failed": stats["failed"],
            "unflushed": remaining,
        }
    )
    return 1 if stats["failed"] or remaining else 0


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        body = record.msg if isinstance(record.msg, dict) else {"msg": record.getMessage()}
        return json.dumps({"service": "generator", "level": record.levelname, **body})


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--rate", type=float, default=float(os.environ.get("REPLAY_RATE", "1000")), help="events/s, 0 = max"
    )
    p.add_argument("--limit", type=int, default=0, help="stop after N transactions, 0 = all")
    p.add_argument("--data-file", default=os.environ.get("DATA_FILE", ""))
    p.add_argument("--skip", type=int, default=0, help="skip the first N data rows")
    p.add_argument("--scenario", choices=["impossible-travel"])
    args = p.parse_args(argv)
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
