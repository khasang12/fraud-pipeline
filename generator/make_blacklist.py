"""Write the E4 blacklist: hashed card_ids of a sample of Sparkov fraud cards, plus decoys.

Card ids are hashed with the generator's key, so they match the card_id on the wire.
Decoys are random ids that never appear in the replay; they fill the Bloom filter up to
its design load so E4 measures the false-positive rate at that load, not at a few hundred
entries where it is close to zero.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
from pathlib import Path

from replay import SAMPLE_FILE, card_id, read_rows


def fraud_cards(paths: list[Path]) -> list[str]:
    cards = {row["cc_num"] for path in paths for row in read_rows(path) if row["is_fraud"] == "1"}
    return sorted(cards)


def build(cards: list[str], key: bytes, fraction: float, decoys: int, seed: int) -> list[str]:
    rng = random.Random(seed)
    picked = rng.sample(cards, round(len(cards) * fraction))
    lines = [card_id(c, key) for c in picked]
    lines += [card_id(f"decoy-{rng.getrandbits(64):016x}", key) for _ in range(decoys)]
    return lines


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-file", action="append", type=Path, help="Sparkov CSV, repeatable")
    p.add_argument("--fraction", type=float, default=0.5, help="share of fraud cards to blacklist")
    p.add_argument("--decoys", type=int, default=0, help="random ids added to fill the filter")
    p.add_argument("--seed", type=int, default=12)
    p.add_argument("--out", type=Path, default=Path("data/blacklist.txt"))
    args = p.parse_args(argv)

    key = os.environ.get("CARD_HASH_KEY", "")
    if not key or key == "change-me":
        print("CARD_HASH_KEY is not set; run `make env`", file=sys.stderr)
        return 2
    if not 0.0 <= args.fraction <= 1.0:
        print("--fraction must be between 0 and 1", file=sys.stderr)
        return 2

    cards = fraud_cards(args.data_file or [SAMPLE_FILE])
    lines = build(cards, key.encode(), args.fraction, args.decoys, args.seed)
    args.out.write_text("".join(f"{line}\n" for line in lines))
    picked = len(lines) - args.decoys
    print(f"wrote {args.out}: {picked} of {len(cards)} fraud cards, {args.decoys} decoys")
    return 0


if __name__ == "__main__":
    sys.exit(main())
