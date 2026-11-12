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
