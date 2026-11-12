from __future__ import annotations

from tune_thresholds import pick, sweep


def test_sweep_and_pick() -> None:
    # Fraud scores high, legit low, one legit at 0.6 and one fraud at 0.3.
    scored = [(0.9, True), (0.8, True), (0.3, True), (0.6, False), (0.2, False), (0.1, False)]
    rows = {r.threshold: r for r in sweep(scored, [0.25, 0.5, 0.7])}

    assert (rows[0.25].tp, rows[0.25].flagged) == (3, 4)
    assert (rows[0.5].tp, rows[0.5].flagged) == (2, 3)
    assert rows[0.7].precision == 1.0
    assert rows[0.7].recall == round(2 / 3, 4)

    review, decline = pick(list(rows.values()), decline_precision=0.9)
    assert decline == 0.7
    assert review == 0.25  # best F1 below the decline threshold
