#!/usr/bin/env python3
"""Render the six benchmark charts from results/summary.json.

The Go binary emits the summary; this helper draws the figures. Palette 'Stream Teal'.
Usage: python viz/render_charts.py [results_dir]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

_C = ["#0B3C49", "#15616D", "#3E8989", "#78C0A8", "#E0A458", "#C0473E"]
_BG, _GRID, _ACCENT, _OK = "#F1F5F4", "#D6E0DD", "#C0473E", "#15616D"


def _style() -> None:
    matplotlib.rcParams.update(
        {
            "figure.facecolor": _BG, "axes.facecolor": _BG, "savefig.facecolor": _BG,
            "axes.edgecolor": _GRID, "axes.grid": True, "grid.color": _GRID,
            "grid.alpha": 0.7, "font.size": 10, "axes.titlesize": 13,
        }
    )


def main() -> None:
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
    s = json.loads((results / "summary.json").read_text())
    out = results / "figures"
    out.mkdir(parents=True, exist_ok=True)
    _style()

    bs = s["batch_sweep"]
    ws = s["writer_sweep"]
    batches = [r["batch"] for r in bs]
    writers = [r["writers"] for r in ws]

    # 1. throughput vs batch size (log-log) -- batching is everything.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    ax.plot(batches, [r["throughput_eps"] for r in bs], "o-", color=_C[1], lw=2)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set(xlabel="batch size (events/commit)", ylabel="throughput (events/s)",
           title="Throughput vs batch size (commit-serialized)")
    fig.tight_layout(); fig.savefig(out / "chart_1.png", dpi=130); plt.close(fig)

    # 2. file count vs batch size -- the small-file problem.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    ax.plot(batches, [r["files"] for r in bs], "s-", color=_ACCENT, lw=2)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set(xlabel="batch size", ylabel="files produced",
           title="Files produced vs batch size (per-event commit = 4M files)")
    fig.tight_layout(); fig.savefig(out / "chart_2.png", dpi=130); plt.close(fig)

    # 3. throughput vs writers -- the plateau.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    ax.plot(writers, [r["throughput_eps"] / 1e6 for r in ws], "o-", color=_C[1], lw=2)
    ax.set(xlabel="parallel writers", ylabel="throughput (M events/s)",
           title="Throughput plateaus: the serialized commit is the bottleneck")
    fig.tight_layout(); fig.savefig(out / "chart_3.png", dpi=130); plt.close(fig)

    # 4. p99 commit latency vs writers -- contention.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    ax.plot(writers, [r["p99_commit_ms"] for r in ws], "^-", color=_ACCENT, lw=2)
    ax.set(xlabel="parallel writers", ylabel="p99 commit latency (ms)",
           title="More writers only inflate commit latency")
    fig.tight_layout(); fig.savefig(out / "chart_4.png", dpi=130); plt.close(fig)

    # 5. conflict rate vs writers.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    ax.plot(writers, [r["conflict_rate"] * 100 for r in ws], "o-", color=_C[4], lw=2)
    ax.set(xlabel="parallel writers", ylabel="commit conflict rate (%)",
           title="Optimistic-concurrency conflicts vs writers")
    ax.set_ylim(-5, 105)
    fig.tight_layout(); fig.savefig(out / "chart_5.png", dpi=130); plt.close(fig)

    # 6. throughput vs files trade-off across the batch sweep.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    for r in bs:
        ax.scatter(r["files"], r["throughput_eps"], s=120, color=_C[2])
        ax.annotate(f"B={r['batch']:,}", (r["files"], r["throughput_eps"]),
                    fontsize=8, xytext=(5, 4), textcoords="offset points")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set(xlabel="files produced", ylabel="throughput (events/s)",
           title="The throughput / small-file trade-off")
    fig.tight_layout(); fig.savefig(out / "chart_6.png", dpi=130); plt.close(fig)
    print(f"wrote 6 charts to {out}")


if __name__ == "__main__":
    main()
