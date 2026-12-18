"""Render the saved validation and test precision-recall curves."""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[1]
DATA_PATH = ROOT / "docs" / "pr_curve_data.json"
OUTPUT_PATH = ROOT / "docs" / "pr_curve.png"


def main() -> int:
    curves = json.loads(DATA_PATH.read_text(encoding="utf-8"))
    fig, ax = plt.subplots(figsize=(8, 6), constrained_layout=True)
    for split, color in (("validation", "#276FBF"), ("test", "#D1495B")):
        ax.plot(curves[split]["recall"], curves[split]["precision"], label=split.title(), color=color, linewidth=2)
    ax.set(xlim=(0, 1), ylim=(0, 1), xlabel="Recall", ylabel="Precision", title="Fraud model precision–recall curve")
    ax.grid(True, alpha=0.25)
    ax.legend(frameon=False)
    fig.savefig(OUTPUT_PATH, dpi=160)
    plt.close(fig)
    print(f"Wrote {OUTPUT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
