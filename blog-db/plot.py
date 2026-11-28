"""Charts for the SIS #3 report from results/bench.csv.
Usage:  pip install pandas matplotlib   &&   python plot.py [--dir results]

  single_latency.png  p50 / p99 of each query alone (concurrency 1), one bar per tuning step, log scale
  mixed_latency.png   p95 / p99 of the fixed-rate T10 load (4000 reads/s + 200 writes/s) per step, log scale
"""
import argparse
import math

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--dir", default="results")
a = ap.parse_args()

df = pd.read_csv(f"{a.dir}/bench.csv")
df = df.drop_duplicates(subset=["step", "mode", "op"], keep="last")      # a re-run of a step replaces the old one
steps = list(dict.fromkeys(df["step"]))                                   # order of first appearance
COLORS = ["#c0392b", "#e67e22", "#f1c40f", "#27ae60", "#2980b9", "#8e44ad", "#7f8c8d"]
CAP = 10_000   # ms; "inf" (failed / never finished) is drawn at the cap with a marker


def bars(ax, data, value, title):
    ops = list(dict.fromkeys(data["op"]))
    w = 0.8 / len(steps)
    for i, step in enumerate(steps):
        d = data[data.step == step].set_index("op").reindex(ops)
        vals = [min(v, CAP) if not (isinstance(v, float) and math.isnan(v)) else 0 for v in d[value]]
        xs = [x + (i - (len(steps) - 1) / 2) * w for x in range(len(ops))]
        b = ax.bar(xs, vals, w, label=step, color=COLORS[i % len(COLORS)])
        for x, v, raw in zip(xs, vals, d[value]):
            if raw == float("inf"):
                ax.text(x, v, "inf", ha="center", va="bottom", fontsize=6, rotation=90)
        ax.bar_label(b, labels=[("%.3g" % v if 0 < v < CAP else "") for v in vals], fontsize=5, rotation=90, padding=2)
    ax.set_xticks(range(len(ops)))
    ax.set_xticklabels(ops, rotation=20, ha="right", fontsize=8)
    ax.set_yscale("log")
    ax.set_ylabel("ms (log scale)")
    ax.set_title(title)
    ax.legend(fontsize=7)


single = df[df["mode"] == "single"]
if len(single):
    fig, axes = plt.subplots(2, 1, figsize=(13, 9))
    bars(axes[0], single, "p50_ms", "Single query, concurrency 1: p50")
    bars(axes[1], single, "p99_ms", "Single query, concurrency 1: p99")
    fig.tight_layout()
    fig.savefig(f"{a.dir}/single_latency.png", dpi=150)

mixed = df[df["mode"] == "mixed"]
if len(mixed):
    fig, axes = plt.subplots(2, 1, figsize=(13, 9))
    bars(axes[0], mixed, "p95_ms", "T10 load (4000 reads/s + 200 writes/s): p95")
    bars(axes[1], mixed, "p99_ms", "T10 load (4000 reads/s + 200 writes/s): p99  (NFR: < 120 ms end to end)")
    for ax in axes:
        ax.axhline(120, color="black", linestyle="--", linewidth=0.8)
    fig.tight_layout()
    fig.savefig(f"{a.dir}/mixed_latency.png", dpi=150)

print("saved charts in", a.dir)
