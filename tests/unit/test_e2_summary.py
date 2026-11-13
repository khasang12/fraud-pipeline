import json
from pathlib import Path

from e2_summary import summarize

STEPS = "target_rate,kept_up,decision_p50_ms,decision_p95_ms,decision_p99_ms,gateway_p99_ms\n"


def make_run(tmp: Path, name: str, p99: float, spike: float) -> Path:
    run = tmp / name
    run.mkdir()
    (run / "meta.json").write_text(
        json.dumps({"git": "x", "step_seconds": 10, "data_file": "d", "host": {}, "docker": {}, "limits": {}})
    )
    (run / "steps.csv").write_text(STEPS + f"500,True,10,50,{p99},{p99}\n")
    (run / "backlog.csv").write_text(
        "label,target_rate,ts,backlog\ne2,500,2026-11-13T04:00:00+00:00,0\ne2,500,2026-11-13T04:00:10+00:00,0\n"
    )
    (run / "decision_latency_per_s.csv").write_text(
        '"ts","n","q"\n'
        '"2026-11-13 04:00:01",500,"[10,50,90]"\n'
        f'"2026-11-13 04:00:02",500,"[10,900,{spike}]"\n'
        '"2026-11-13 05:00:00",500,"[10,900,5000]"\n'  # outside the step window
    )
    (run / "decision_latency_hist.csv").write_text('"bucket_ms","n"\n0,90\n195,5\n200,5\n')
    return run


def test_median_bursts_and_sla_share(tmp_path: Path) -> None:
    runs = [
        make_run(tmp_path, "r1", 100, 4000),
        make_run(tmp_path, "r2", 120, 300),
        make_run(tmp_path, "r3", 5000, 2000),
    ]
    step = summarize(runs)["steps"][0]
    assert step["decision_p99_ms"] == {"median": 120.0, "min": 100.0, "max": 5000.0}
    assert step["burst_seconds"] == [1, 0, 1]
    assert summarize(runs)["share_within_sla"]["r1"] == 0.95
