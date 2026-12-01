import importlib.util
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("plot_figures", ROOT / "scripts" / "plot_figures.py")
assert _spec and _spec.loader
plot_figures = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(plot_figures)


def _metrics(p: float, r: float) -> dict[str, float]:
    return {"precision": p, "recall": r, "f1": 2 * p * r / (p + r)}


def test_e3_ablation_writes_png(tmp_path: Path) -> None:
    summary = tmp_path / "e3.json"
    summary.write_text(
        json.dumps(
            {
                "metrics_rules_only": _metrics(0.1, 0.05),
                "metrics_model_only": _metrics(0.3, 0.4),
                "metrics_flagged": _metrics(0.25, 0.42),
            }
        )
    )
    out = tmp_path / "ablation.png"
    plot_figures.plot_e3_ablation(summary, out)
    assert out.stat().st_size > 0


def test_e3_ablation_skips_old_summary(tmp_path: Path) -> None:
    summary = tmp_path / "e3.json"
    summary.write_text(json.dumps({"metrics_flagged": _metrics(0.25, 0.42)}))
    out = tmp_path / "ablation.png"
    plot_figures.plot_e3_ablation(summary, out)
    assert not out.exists()


def test_e4_figure_from_committed_summary(tmp_path: Path) -> None:
    out = tmp_path / "e4.png"
    plot_figures.plot_e4_rules_bloom(ROOT / "docs" / "figures" / "e4_summary.json", out)
    assert out.stat().st_size > 0


def test_processed_rate_matches_reported_e1_bound() -> None:
    # 3 TaskManagers, 10k step: experiments.md reports at least 7,238 decisions/s.
    step = {"sent": "450000", "input_rate": "7772", "backlog_end": "30903"}
    assert round(plot_figures.processed_rate(step)) == 7238


def test_e1_figure_from_run_dirs(tmp_path: Path) -> None:
    run = tmp_path / "run"
    run.mkdir()
    (run / "meta.json").write_text(json.dumps({"limits": {"FLINK_PARALLELISM": "2"}}))
    (run / "steps.csv").write_text(
        "target_rate,sent,input_rate,backlog_end,decision_p95_ms\n2500,112500,2138,0,538.9\n"
        "5000,225000,4820,0,1301.4\n"
    )
    out = tmp_path / "e1.png"
    plot_figures.plot_e1_scaling([run], out)
    assert out.stat().st_size > 0


def test_e2_figure_from_committed_summary(tmp_path: Path) -> None:
    out = tmp_path / "e2.png"
    plot_figures.plot_e2_latency(ROOT / "docs" / "figures" / "e2_summary.json", out)
    assert out.stat().st_size > 0


def test_translate_keeps_english_unless_vi(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setattr(plot_figures, "LANG", "en")
    assert plot_figures.translate("Legitimate") == "Legitimate"
    monkeypatch.setattr(plot_figures, "LANG", "vi")
    assert plot_figures.translate("Legitimate") == "Hợp lệ"
