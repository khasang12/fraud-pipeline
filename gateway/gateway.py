"""Gateway simulator: probe transactions at a fixed rate, wait for each decision, fail open."""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import statistics
import sys
import time
import uuid
from collections import Counter
from typing import Any

from contracts import TOPICS, ContractError, Decision, Transaction, now_iso

log = logging.getLogger("gateway")

PROBE_PREFIX = "gw-"
# Probes cycle through their own cards so they never touch the detector state of replayed
# cards. 10k cards at 50/s means each card is reused every 200 s, slow enough not to look
# like velocity fraud.
PROBE_CARDS = 10_000
CATEGORIES = ("grocery_pos", "shopping_net", "gas_transport", "food_dining")
FORGET_AFTER = 60.0


def parse_decision(value: bytes) -> Decision | None:
    """Parse one Kafka decision through the shared contract; malformed decisions are ignored."""
    try:
        return Decision.from_json(value)
    except (ContractError, UnicodeDecodeError):
        return None


def probe(seq: int, rng: random.Random) -> Transaction:
    category = rng.choice(CATEGORIES)
    now = now_iso()
    return Transaction(
        transaction_id=f"{PROBE_PREFIX}{uuid.uuid4()}",
        card_id=f"{PROBE_PREFIX}card-{seq % PROBE_CARDS}",
        event_time=now,
        amount=f"{rng.uniform(1, 200):.2f}",
        currency="USD",
        merchant_id="gw_merchant",
        category=category,
        channel="online" if category.endswith("_net") else "card_present",
        lat=40.7128,
        lon=-74.0060,
        produced_at=now,
    )


class Tracker:
    """Matches decisions to probes. Times are monotonic seconds; dicts keep send order."""

    def __init__(self, timeout: float) -> None:
        self.timeout = timeout
        self.pending: dict[str, float] = {}
        self.expired: dict[str, float] = {}
        # ponytail: keeps every latency for the run; fine for hours at 50/s.
        self.latencies: list[float] = []
        self.counts: Counter[str] = Counter()

    def sent(self, txn_id: str, now: float) -> None:
        self.pending[txn_id] = now
        self.counts["sent"] += 1

    def decided(self, txn_id: str, decision: str, now: float) -> None:
        start = self.pending.pop(txn_id, None)
        if start is not None and now - start > self.timeout:
            self.counts["fail_open"] += 1
            self.counts["late"] += 1
        elif start is not None:
            self.counts[decision] += 1
        else:
            start = self.expired.pop(txn_id, None)
            if start is None:
                return
            self.counts["late"] += 1
        self.latencies.append((now - start) * 1000)

    def expire(self, now: float) -> None:
        while self.pending:
            txn_id, start = next(iter(self.pending.items()))
            if now - start <= self.timeout:
                break
            del self.pending[txn_id]
            self.expired[txn_id] = start
            self.counts["fail_open"] += 1
        while self.expired:
            txn_id, start = next(iter(self.expired.items()))
            if now - start <= FORGET_AFTER:
                break
            del self.expired[txn_id]

    def report(self) -> dict[str, Any]:
        out: dict[str, Any] = dict(self.counts)
        if len(self.latencies) >= 2:
            q = statistics.quantiles(self.latencies, n=100, method="inclusive")
            out |= {"p50_ms": round(q[49], 1), "p95_ms": round(q[94], 1), "p99_ms": round(q[98], 1)}
        return out


def run(args: argparse.Namespace) -> int:
    from confluent_kafka import Consumer, Producer, TopicPartition

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9094")
    # linger 0 and a short fetch wait: every millisecond here shows up as decision latency.
    producer = Producer(
        {"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 0}
    )
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"gateway-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 10,
        }
    )
    topic = TOPICS["decisions"]
    tps = []
    for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions:
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    consumer.assign(tps)

    tracker = Tracker(args.timeout_ms / 1000)
    rng = random.Random()
    failed = 0
    stopping = False

    def on_signal(signum: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    def on_delivery(err: object, _msg: object) -> None:
        nonlocal failed
        if err is not None:
            failed += 1

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    log.info(json.dumps({"rate": args.rate, "timeout_ms": args.timeout_ms, "duration": args.duration}))
    interval = 1 / args.rate
    seq = 0
    next_send = last_log = time.monotonic()
    deadline = next_send + args.duration if args.duration else float("inf")
    while True:
        now = time.monotonic()
        sending = not stopping and now < deadline
        if not sending and not tracker.pending:
            break
        if sending and now >= next_send:
            txn = probe(seq, rng)
            producer.produce(
                TOPICS["transactions"], key=txn.card_id, value=txn.to_json(), on_delivery=on_delivery
            )
            tracker.sent(txn.transaction_id, now)
            seq += 1
            next_send += interval
        producer.poll(0)
        wait = max(0.0, next_send - time.monotonic()) if sending else 0.01
        msg = consumer.poll(wait)
        value = msg.value() if msg is not None and msg.error() is None else None
        if value is not None and PROBE_PREFIX.encode() in value:
            arrived = time.monotonic()
            try:
                decision = parse_decision(value)
                if decision is not None:
                    tracker.decided(decision.transaction_id, decision.decision, arrived)
                else:
                    log.warning(json.dumps({"unreadable_decision": value[:200].decode(errors="replace")}))
            except (KeyError, TypeError):
                log.warning(json.dumps({"unreadable_decision": value[:200].decode(errors="replace")}))
        tracker.expire(time.monotonic())
        if time.monotonic() - last_log >= 5:
            last_log = time.monotonic()
            log.info(json.dumps(tracker.report()))

    remaining = producer.flush(10)
    consumer.close()
    log.info(json.dumps({"done": True, **tracker.report(), "failed": failed, "unflushed": remaining}))
    return 1 if failed or remaining else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rate", type=float, default=float(os.environ.get("GATEWAY_RATE", "50")), help="probes/s")
    p.add_argument("--timeout-ms", type=float, default=float(os.environ.get("GATEWAY_TIMEOUT_MS", "200")))
    p.add_argument("--duration", type=float, default=0, help="seconds, 0 = until stopped")
    args = p.parse_args(argv)
    if args.rate <= 0:
        p.error("--rate must be > 0")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
