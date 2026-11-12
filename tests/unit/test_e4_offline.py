from e4_offline import KEY, run
from make_blacklist import build, fraud_cards
from replay import SAMPLE_FILE


def test_listed_fraud_cards_hit_and_unlisted_cards_do_not():
    cards = fraud_cards([SAMPLE_FILE])
    listed = build(cards, KEY, fraction=1.0, decoys=0, seed=1)
    result = run(SAMPLE_FILE, listed, decoys=0, probes=1000)
    assert result["alerts"]["BLACKLIST"]["count"] > 0
    assert result["blacklist_fp_rows"] == 0
    assert result["probe_fpr"] == 0.0
