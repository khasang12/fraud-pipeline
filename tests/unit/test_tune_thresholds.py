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


def test_compare_policies_gates_travel_on_score() -> None:
    from job.decision import REVIEW_SCORE_THRESHOLD
    from tune_thresholds import POLICIES, compare_policies

    high = REVIEW_SCORE_THRESHOLD + 0.01
    travel = frozenset({"IMPOSSIBLE_TRAVEL"})
    scored = [
        (high, True, frozenset()),  # model catches it
        (0.04, True, travel),  # travel with a middling score
        (0.01, False, travel),  # travel with a low score
        (0.01, False, frozenset({"VELOCITY"})),
    ]
    rows = dict(zip(POLICIES, compare_policies(scored), strict=True))
    assert (rows["model only"].flagged, rows["model only"].tp) == (1, 1)
    assert (rows["any rule reviews"].flagged, rows["any rule reviews"].tp) == (4, 2)
    assert (rows["velocity only (D21)"].flagged, rows["velocity only (D21)"].tp) == (2, 1)
    assert (rows["travel needs score >= 0.03"].flagged, rows["travel needs score >= 0.03"].tp) == (3, 2)
    assert (rows["travel needs score >= 0.05"].flagged, rows["travel needs score >= 0.05"].tp) == (2, 1)
