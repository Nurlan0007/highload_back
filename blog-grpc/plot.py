"""Draw report charts from results/latency.csv and results/payload.csv.
Usage:  pip install matplotlib pandas   &&   python plot.py [--conc 10] [--dir results]
"""
import argparse
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--dir", default="results")
ap.add_argument("--conc", type=int, default=10, help="concurrency level used for the latency / throughput charts")
a = ap.parse_args()

lat = pd.read_csv(f"{a.dir}/latency.csv")
pay = pd.read_csv(f"{a.dir}/payload.csv")
COLORS = {"gRPC": "#2f6fdb", "REST": "#e08a1e"}


def grouped(ax, df, value, title, ylabel, log=False):
    pivot = df.pivot(index="scenario", columns="protocol", values=value).reindex(df["scenario"].unique())
    x = range(len(pivot))
    w = 0.38
    for i, proto in enumerate(["gRPC", "REST"]):
        bars = ax.bar([p + (i - 0.5) * w for p in x], pivot[proto], w, label=proto, color=COLORS[proto])
        ax.bar_label(bars, fmt="%.3g", fontsize=7)
    ax.set_xticks(list(x))
    ax.set_xticklabels(pivot.index, rotation=20, ha="right", fontsize=8)
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    if log:
        ax.set_yscale("log")
    ax.legend()


one = lat[lat.concurrency == a.conc]

fig, axes = plt.subplots(1, 2, figsize=(13, 4.5))
grouped(axes[0], one, "p50_ms", f"Median latency (p50), concurrency {a.conc}", "ms")
grouped(axes[1], one, "p99_ms", f"Tail latency (p99), concurrency {a.conc}", "ms")
fig.tight_layout()
fig.savefig(f"{a.dir}/latency.png", dpi=150)

fig, ax = plt.subplots(figsize=(7, 4.5))
grouped(ax, one, "rps", f"Throughput, concurrency {a.conc}", "requests / second")
fig.tight_layout()
fig.savefig(f"{a.dir}/throughput.png", dpi=150)

fig, ax = plt.subplots(figsize=(7, 4.5))
grouped(ax, pay, "response_bytes", "Response payload size (log scale)", "bytes", log=True)
fig.tight_layout()
fig.savefig(f"{a.dir}/payload.png", dpi=150)

print(f"saved latency.png, throughput.png, payload.png in {a.dir}/")
