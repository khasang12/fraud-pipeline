"""End to end on a running stack (`make smoke`): 100 rows in, 100 decisions out."""

import base64
import json
import subprocess
import time
import urllib.parse
import urllib.request
import uuid
from itertools import islice
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from replay import SAMPLE_FILE, read_rows

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = "127.0.0.1:9094"  # port is bound to IPv4 only
N = 100


def env() -> dict[str, str]:
    lines = (ROOT / ".env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))


def clickhouse(sql: str, **params: str) -> str:
    """Values go in as server-side query parameters ({name:Type} in sql), never into the SQL text."""
    auth = base64.b64encode(f"fraud:{env()['CLICKHOUSE_PASSWORD']}".encode()).decode()
    query = {"query": sql} | {f"param_{k}": v for k, v in params.items()}
    req = urllib.request.Request(
        "http://localhost:8123/?" + urllib.parse.urlencode(query),
        headers={"Authorization": f"Basic {auth}"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:  # noqa: S310 (fixed localhost URL)
        return r.read().decode().strip()


def consumer_at_end(topic: str) -> Consumer:
    c = Consumer(
        {"bootstrap.servers": BOOTSTRAP, "group.id": f"smoke-{uuid.uuid4()}", "enable.auto.commit": False}
    )
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    tps = []
    for p in parts:
        _, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    c.assign(tps)
    return c


def wait_for(predicate, timeout: float = 60) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.5)
    return False


def test_replay_100_rows_gives_100_decisions():
    ids = {row["trans_num"] for row in islice(read_rows(SAMPLE_FILE), N)}
    consumer = consumer_at_end("decisions.v1")
    subprocess.run(
        ["docker", "compose", "run", "--rm", "generator", "--limit", str(N), "--rate", "500"],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    seen: set[str] = set()
    deadline = time.monotonic() + 60
    while not ids <= seen and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and msg.error() is None:
            seen.add(json.loads(msg.value())["transaction_id"])
    consumer.close()
    assert ids <= seen, f"missing {len(ids - seen)} decisions"

    id_array = "[" + ",".join(f"'{i}'" for i in sorted(ids)) + "]"
    for table in ("transactions", "decisions"):
        sql = (
            f"SELECT uniqExact(transaction_id) FROM fraud.{table} "  # noqa: S608 (fixed table names)
            "WHERE has({ids:Array(String)}, transaction_id)"
        )
        assert wait_for(lambda sql=sql: clickhouse(sql, ids=id_array) == str(N), timeout=15), table


def test_bad_message_goes_to_dlq():
    marker = f"smoke-bad-{uuid.uuid4()}"
    consumer = consumer_at_end("dlq.v1")
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    producer.produce(
        "transactions.v1", key="smoke", value=json.dumps({"schema_version": 1, "transaction_id": marker})
    )
    producer.flush(10)
    found = None
    deadline = time.monotonic() + 30
    while found is None and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and msg.error() is None and marker in msg.value().decode():
            found = json.loads(msg.value())
    consumer.close()
    assert found is not None, "bad message did not reach dlq.v1"
    assert found["source_topic"] == "transactions.v1" and "missing fields" in found["error"]

    # The same bad row also reaches ClickHouse's Kafka engine; it must be skipped, not
    # block ingestion of everything after it.
    before = clickhouse("SELECT count() FROM fraud.transactions")
    subprocess.run(
        ["docker", "compose", "run", "--rm", "generator", "--limit", "5"],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    assert wait_for(
        lambda: int(clickhouse("SELECT count() FROM fraud.transactions")) >= int(before) + 5, timeout=15
    )
