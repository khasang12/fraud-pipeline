"""Experiment harness: load sweep with latency capture and docker stats (E1, E2, E4).

Each step replays at one rate while the gateway probes latency. Writes to results/<run>/:
steps.csv (one row per rate), backlog.csv and docker_stats.csv (every 5 s), meta.json.
Run on a fresh stack (`make reset up`) so earlier runs do not mix in.
"""

from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import platform
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
BOOTSTRAP = "127.0.0.1:9094"  # port is bound to IPv4 only
LIMIT_SUFFIXES = ("_CPUS", "_MEM", "PARALLELISM", "SLOTS", "_REPLICAS")
SAMPLE_EVERY = 5.0
DRAIN_TIMEOUT = 120.0
FULL_DATA = ROOT / "data" / "raw" / "fraudTrain.csv"
SAMPLE_DATA = ROOT / "data" / "sample" / "sparkov_sample.csv"
UNITS = {"B": 1 / 2**20, "KiB": 1 / 2**10, "MiB": 1.0, "GiB": 2**10, "kB": 1e3 / 2**20, "MB": 1e6 / 2**20}


def read_env(path: Path) -> dict[str, str]:
    lines = path.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))


def run_env(path: Path) -> dict[str, str]:
    """.env plus shell overrides of resource settings, matching what docker compose uses.

    Without the overrides, meta.json would record the wrong limits for a run such as
    `FLINK_PARALLELISM=2 make sweep`.
    """
    overrides = {k: v for k, v in os.environ.items() if k.endswith(LIMIT_SUFFIXES)}
    return read_env(path) | overrides


def limits(env: dict[str, str]) -> dict[str, str]:
    """Resource settings only: .env also holds secrets, which must never reach the results."""
    return {k: v for k, v in env.items() if k.endswith(LIMIT_SUFFIXES)}


def to_mib(size: str) -> float:
    for unit in sorted(UNITS, key=len, reverse=True):
        if size.endswith(unit):
            return round(float(size[: -len(unit)]) * UNITS[unit], 1)
    raise ValueError(f"unknown size: {size!r}")


def parse_stats(line: str) -> dict[str, Any]:
    d = json.loads(line)
    return {
        "container": d["Name"],
        "cpu_pct": float(d["CPUPerc"].rstrip("%")),
        "mem_mib": to_mib(d["MemUsage"].split(" / ")[0]),
        "mem_pct": float(d["MemPerc"].rstrip("%")),
    }


def last_json(text: str, key: str) -> dict[str, Any]:
    """The last JSON log line that has `key`, or {}."""
    for line in reversed(text.splitlines()):
        try:
            d = json.loads(line)
        except ValueError:
            continue
        if isinstance(d, dict) and key in d:
            return d
    return {}


def sh(*args: str) -> str:
    return subprocess.run(args, cwd=ROOT, check=True, capture_output=True, text=True).stdout


def compose(*args: str) -> list[str]:
    return ["docker", "compose", *args]


class Stack:
    def __init__(self, env: dict[str, str]) -> None:
        from confluent_kafka import Consumer

        # Reads offsets only; it never subscribes, so it never joins the group.
        self.kafka = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "harness"})
        self.auth = base64.b64encode(f"fraud:{env['CLICKHOUSE_PASSWORD']}".encode()).decode()
        self.project = json.loads(sh(*compose("config", "--format", "json")))["name"]

    def offsets(self, topic: str) -> int:
        from confluent_kafka import TopicPartition

        parts = self.kafka.list_topics(topic, timeout=10).topics[topic].partitions
        return sum(self.kafka.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts)

    def backlog(self, start: tuple[int, int]) -> int:
        """Transactions sent since `start` that have no decision yet."""
        return (self.offsets("transactions.v1") - start[0]) - (self.offsets("decisions.v1") - start[1])

    def docker_stats(self) -> list[dict[str, Any]]:
        ids = sh("docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={self.project}").split()
        if not ids:
            return []
        # No check: a one-off generator or gateway container can exit between `ps` and `stats`.
        out = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids], capture_output=True, text=True
        ).stdout
        return [parse_stats(line) for line in out.splitlines() if line.strip()]

    def clickhouse(self, sql: str, **params: str) -> dict[str, Any]:
        """Values go in as server-side query parameters ({name:Type} in sql), never into the SQL text."""
        query = {"query": sql + " FORMAT JSONEachRow"} | {f"param_{k}": v for k, v in params.items()}
        req = urllib.request.Request(
            "http://localhost:8123/?" + urllib.parse.urlencode(query),
            headers={"Authorization": f"Basic {self.auth}"},
        )
        with urllib.request.urlopen(req, timeout=60) as r:  # noqa: S310 (fixed localhost URL)
            row: dict[str, Any] = json.loads(r.read() or b"{}")
            return row

    def latency(self, view: str, time_col: str, since: datetime) -> dict[str, Any]:
        where = f"{time_col} >= {{since:DateTime64(3, 'UTC')}} AND transaction_id NOT LIKE 'gw-%'"
        stats = "count() AS n, quantiles(0.5, 0.95, 0.99)(latency_ms) AS q"
        sql = f"SELECT {stats} FROM fraud.{view} WHERE {where}"  # noqa: S608 (fixed view and column names)
        row = self.clickhouse(sql, since=since.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])
        q = [None if v is None else round(v, 1) for v in row.get("q") or [None, None, None]]
        return {"n": row.get("n", 0), "p50": q[0], "p95": q[1], "p99": q[2]}


def run_step(
    stack: Stack, rate: int, seconds: int, data_file: str, label: str, writers: dict[str, Any], skip: int = 0
) -> dict[str, Any]:
    started = datetime.now(UTC)
    start = (stack.offsets("transactions.v1"), stack.offsets("decisions.v1"))
    gen_args = ["--rate", str(rate), "--limit", str(rate * seconds), "--skip", str(skip)]
    if data_file:
        gen_args += ["--data-file", data_file]
    gen = subprocess.Popen(
        compose("run", "--rm", "generator", *gen_args),
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    gw = subprocess.Popen(
        compose("run", "--rm", "gateway", "--duration", str(seconds)),
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    while gen.poll() is None:
        tick = time.monotonic()
        ts = datetime.now(UTC).isoformat(timespec="milliseconds")
        writers["backlog"].writerow([label, rate, ts, stack.backlog(start)])
        for s in stack.docker_stats():
            writers["stats"].writerow(
                [label, rate, ts, s["container"], s["cpu_pct"], s["mem_mib"], s["mem_pct"]]
            )
        time.sleep(max(0.0, SAMPLE_EVERY - (time.monotonic() - tick)))
    gen_out = gen.communicate()[0]
    backlog_end = stack.backlog(start)
    gw_out = gw.communicate()[0]

    drain_started = time.monotonic()
    while stack.backlog(start) > 0 and time.monotonic() - drain_started < DRAIN_TIMEOUT:
        time.sleep(1)
    drain_s = round(time.monotonic() - drain_started, 1)
    time.sleep(2)  # ClickHouse flushes its Kafka engine every 500 ms

    generated = last_json(gen_out, "done")
    if gen.returncode != 0 or not generated:
        raise RuntimeError(f"generator failed at {rate}/s:\n{gen_out[-2000:]}")
    probes = last_json(gw_out, "done")
    decision = stack.latency("decision_latency", "decided_at", started)
    visible = stack.latency("visibility_latency", "ingested_at", started)
    input_rate = generated.get("rate", 0)
    return {
        "label": label,
        "target_rate": rate,
        "seconds": seconds,
        "sent": generated.get("sent", 0),
        "input_rate": input_rate,
        "backlog_end": backlog_end,
        # Kept up = less than one second of input still waiting when the replay stopped.
        "kept_up": backlog_end <= max(input_rate, 1),
        "drain_s": drain_s,
        "decisions": decision["n"],
        "decision_p50_ms": decision["p50"],
        "decision_p95_ms": decision["p95"],
        "decision_p99_ms": decision["p99"],
        "visibility_p50_ms": visible["p50"],
        "visibility_p95_ms": visible["p95"],
        "visibility_p99_ms": visible["p99"],
        "gateway_sent": probes.get("sent", 0),
        "gateway_fail_open": probes.get("fail_open", 0),
        "gateway_p50_ms": probes.get("p50_ms"),
        "gateway_p95_ms": probes.get("p95_ms"),
        "gateway_p99_ms": probes.get("p99_ms"),
    }


def meta(args: argparse.Namespace, env: dict[str, str], data_file: str) -> dict[str, Any]:
    info = json.loads(sh("docker", "info", "--format", "{{json .}}"))
    return {
        "label": args.label,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git": sh("git", "describe", "--always", "--dirty").strip(),
        "rates": args.rates,
        "step_seconds": args.step_seconds,
        "data_file": data_file or "sample",
        "host": {"os": platform.platform(), "machine": platform.machine(), "cpus": os.cpu_count()},
        "docker": {"cpus": info.get("NCPU"), "mem_gib": round(info.get("MemTotal", 0) / 2**30, 1)},
        "limits": limits(env),
    }


def plan(rates: list[int], seconds: int, data_rows: int) -> list[dict[str, int]]:
    """Rows each step sends and where it starts; `short_s` > 0 means the file runs out early."""
    steps, skip = [], 0
    for rate in rates:
        wanted = rate * seconds
        available = max(0, min(wanted, data_rows - skip))
        steps.append({"rate": rate, "skip": skip, "rows": available, "short_s": (wanted - available) // rate})
        skip += wanted
    return steps


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--label", default="sweep", help="run name, e.g. e1-baseline or e4-bloom-on")
    p.add_argument("--rates", default="1000,2500,5000,10000,15000", help="events/s per step")
    p.add_argument("--step-seconds", type=int, default=120)
    p.add_argument("--out", default=str(ROOT / "results"))
    p.add_argument("--data-file", default="", help="CSV under data/; default fraudTrain.csv or sample")
    p.add_argument("--dry-run", action="store_true", help="print the step plan and exit; no Docker")
    args = p.parse_args(argv)
    rates = [int(r) for r in args.rates.split(",")]
    if any(r <= 0 for r in rates) or args.step_seconds <= 0:
        p.error("rates and --step-seconds must be > 0")

    data_file = "/data/raw/fraudTrain.csv" if FULL_DATA.exists() else ""
    if args.data_file:
        # The generator container mounts ./data at /data, so only files under data/ are reachable.
        host = Path(args.data_file).resolve()
        if not host.is_file() or not host.is_relative_to(ROOT / "data"):
            p.error(f"--data-file must be an existing file under {ROOT / 'data'}")
        data_file = "/data/" + host.relative_to(ROOT / "data").as_posix()
    elif not data_file:
        print(
            "data/raw/fraudTrain.csv not found: using the 1,000-row sample, steps end early", file=sys.stderr
        )
    if args.dry_run:
        host_file = ROOT / "data" / data_file.removeprefix("/data/") if data_file else SAMPLE_DATA
        with host_file.open() as f:
            data_rows = sum(1 for _ in f) - 1
        print(f"data: {host_file.relative_to(ROOT)} ({data_rows:,} rows)")
        for st in plan(rates, args.step_seconds, data_rows):
            note = f"  ENDS {st['short_s']} s EARLY" if st["short_s"] else ""
            print(f"step {st['rate']:>6}/s  skip {st['skip']:>9,}  rows {st['rows']:>9,}{note}")
        return 0
    # Read after validation and --dry-run, so neither needs .env (CI has none).
    env = run_env(ROOT / ".env")
    stack = Stack(env)
    sh(*compose("build", "-q", "generator", "gateway"))

    run_dir = Path(args.out) / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{args.label}"
    run_dir.mkdir(parents=True)
    (run_dir / "meta.json").write_text(json.dumps(meta(args, env, data_file), indent=2) + "\n")
    with (
        open(run_dir / "steps.csv", "w", newline="") as steps_f,
        open(run_dir / "backlog.csv", "w", newline="") as backlog_f,
        open(run_dir / "docker_stats.csv", "w", newline="") as stats_f,
    ):
        writers = {"backlog": csv.writer(backlog_f), "stats": csv.writer(stats_f)}
        writers["backlog"].writerow(["label", "target_rate", "ts", "backlog"])
        writers["stats"].writerow(
            ["label", "target_rate", "ts", "container", "cpu_pct", "mem_mib", "mem_pct"]
        )
        steps: csv.DictWriter[str] | None = None
        # Each step continues where the last one stopped. Replaying rows the job has already
        # seen hits per-card state that is ahead, which takes cheaper code paths.
        skip = 0
        for rate in rates:
            print(f"step {rate}/s for {args.step_seconds} s", file=sys.stderr)
            row = run_step(stack, rate, args.step_seconds, data_file, args.label, writers, skip)
            skip += rate * args.step_seconds
            if steps is None:
                steps = csv.DictWriter(steps_f, fieldnames=list(row))
                steps.writeheader()
            steps.writerow(row)
            for f in (steps_f, backlog_f, stats_f):
                f.flush()
            print(json.dumps(row), file=sys.stderr)
    print(run_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
