"""E4 offline: alerts per rule and Bloom filter FPR, using the job's own detectors.

Replays a Sparkov CSV through DETECTORS without Flink, once with only the blacklisted
fraud cards in the filter and once filled with decoys to near its 1M design load.
"""

from __future__ import annotations

import argparse
import json
import random
import time
from collections import Counter
from datetime import timedelta
from pathlib import Path
from typing import Any

from job import detectors
from make_blacklist import build, fraud_cards
from replay import card_id, map_row, read_rows

KEY = b"e4-offline"


def run(path: Path, listed: list[str], decoys: int, probes: int) -> dict[str, Any]:
    bloom = detectors.BloomFilter()
    started = time.perf_counter()
    for cid in listed + build([], KEY, fraction=0.0, decoys=decoys, seed=99):
        bloom.add(cid)
    load_s = time.perf_counter() - started
    detectors.BLACKLIST_FILTER = bloom

    listed_set = set(listed)
    hits: Counter[str] = Counter()
    frauds: Counter[str] = Counter()
    state: dict[tuple[str, str], Any] = {}
    unlisted: set[str] = set()
    unlisted_hit: set[str] = set()
    fp_rows = n = 0
    for row in read_rows(path):
        txn, label = map_row(row, KEY, timedelta(days=7))
        n += 1
        if txn.card_id not in listed_set:
            unlisted.add(txn.card_id)
        for name, detect in detectors.DETECTORS.items():
            alert, state[(name, txn.card_id)] = detect(txn, state.get((name, txn.card_id)))
            if alert is None:
                continue
            hits[alert.rule] += 1
            frauds[alert.rule] += label.is_fraud
            if alert.rule == "BLACKLIST" and txn.card_id not in listed_set:
                fp_rows += 1
                unlisted_hit.add(txn.card_id)

    rng = random.Random(7)
    probe_hits = sum(card_id(f"probe-{rng.getrandbits(64):016x}", KEY) in bloom for _ in range(probes))
    return {
        "entries": len(listed) + decoys,
        "load_seconds": round(load_s, 1),
        "rows": n,
        "alerts": {
            rule: {"count": c, "rate": round(c / n, 6), "precision": round(frauds[rule] / c, 4)}
            for rule, c in sorted(hits.items())
        },
        "blacklist_fp_rows": fp_rows,
        "unlisted_cards": len(unlisted),
        "unlisted_cards_hit": len(unlisted_hit),
        "probe_fpr": probe_hits / probes,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-file", type=Path, required=True)
    p.add_argument("--fraction", type=float, default=0.01)
    p.add_argument("--decoys", type=int, default=999_000)
    p.add_argument("--probes", type=int, default=1_000_000)
    p.add_argument("--out", type=Path, default=Path("docs/figures/e4_summary.json"))
    args = p.parse_args(argv)

    cards = fraud_cards([args.data_file])
    listed = build(cards, KEY, fraction=args.fraction, decoys=0, seed=12)
    summary = {
        "data_file": args.data_file.name,
        "fraud_cards": len(cards),
        "listed_cards": len(listed),
        "runs": {str(d): run(args.data_file, listed, d, args.probes) for d in (0, args.decoys)},
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=1) + "\n")
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
