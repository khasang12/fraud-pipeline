from make_blacklist import build, fraud_cards

from job.detectors import BloomFilter
from replay import SAMPLE_FILE, card_id


def test_blacklist_matches_wire_card_ids():
    cards = fraud_cards([SAMPLE_FILE])
    assert cards, "sample has fraud rows"
    lines = build(cards, b"k", fraction=1.0, decoys=3, seed=1)
    assert len(lines) == len(cards) + 3
    bloom = BloomFilter()
    for line in lines:
        bloom.add(line)
    assert all(card_id(c, b"k") in bloom for c in cards)


def test_fraction_and_seed_are_reproducible():
    cards = [str(i) for i in range(10)]
    a = build(cards, b"k", fraction=0.5, decoys=0, seed=7)
    assert len(a) == 5
    assert a == build(cards, b"k", fraction=0.5, decoys=0, seed=7)
