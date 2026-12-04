"""Turns one load-test run into numbers and a chart.

  python scripts/report.py <name>

reads   results/<name>_k6.json        (k6 summary: CLIENT view, includes network + queueing)
        results/<name>_monitor.csv    (scripts/monitor.py: pods, CPU, server-side p99, cache, DB, Kafka)
writes  results/<name>_report.md      per-operation table
        results/<name>_timeline.png   pods / CPU / RPS / latency / cache / backlog over time
        results/summary.csv           one row per (run, op); a re-run replaces its rows
"""
import csv
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

name = sys.argv[1]
R = "results"
k6 = json.load(open(f"{R}/{name}_k6.json"))
M = k6["metrics"]
dur_s = k6["state"]["testRunDurationMs"] / 1000


def trend(key):
    v = M.get(key, {}).get("values", {})
    return {s: v.get(s) for s in ("count", "med", "p(95)", "p(99)", "max")}


def rate(key):
    return M.get(key, {}).get("values", {}).get("rate")


def cnt(key):
    return M.get(key, {}).get("values", {}).get("count", 0)


rows = []
for op in ["get_post", "feed", "comments", "replies", "create_post", "add_comment"]:
    t = trend(f"http_req_duration{{op:{op}}}")
    if t["count"]:
        rows.append((op, t, rate(f"http_req_failed{{op:{op}}}") or 0))
for kind in ["read", "write"]:
    t = trend(f"http_req_duration{{kind:{kind}}}")
    if t["count"]:
        rows.append((f"ALL {kind}s", t, None))
t_all = trend("http_req_duration")
rows.append(("ALL", t_all, rate("http_req_failed") or 0))

f = lambda x: "" if x is None else f"{x:.2f}"
lines = [f"# {name}", "",
         f"duration {dur_s:.0f} s, {cnt('http_reqs'):.0f} requests = {cnt('http_reqs') / dur_s:.0f} req/s achieved, "
         f"dropped iterations (k6 had no free VU) {cnt('dropped_iterations'):.0f}, "
         f"503 {cnt('resp_503'):.0f}, 429 {cnt('resp_429'):.0f}, other errors {cnt('resp_other_error'):.0f}", "",
         "| op | requests | p50 ms | p95 ms | p99 ms | max ms | errors |", "|---|---:|---:|---:|---:|---:|---:|"]
for op, t, err in rows:
    lines.append(f"| {op} | {t['count']:.0f} | {f(t['med'])} | {f(t['p(95)'])} | {f(t['p(99)'])} | {f(t['max'])} | "
                 f"{'' if err is None else f'{100 * err:.2f} %'} |")
open(f"{R}/{name}_report.md", "w").write("\n".join(lines) + "\n")
print("\n".join(lines))

# summary.csv: replace this run's rows
path = f"{R}/summary.csv"
old = []
if os.path.exists(path):
    old = [r for r in csv.DictReader(open(path)) if r["run"] != name]
fields = ["run", "op", "requests", "achieved_rps", "p50_ms", "p95_ms", "p99_ms", "max_ms", "error_pct", "dropped", "resp_503", "resp_429"]
with open(path, "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=fields)
    w.writeheader()
    w.writerows(old)
    for op, t, err in rows:
        w.writerow({"run": name, "op": op, "requests": int(t["count"]), "achieved_rps": round(t["count"] / dur_s),
                    "p50_ms": f(t["med"]), "p95_ms": f(t["p(95)"]), "p99_ms": f(t["p(99)"]), "max_ms": f(t["max"]),
                    "error_pct": "" if err is None else round(100 * err, 3), "dropped": int(cnt("dropped_iterations")),
                    "resp_503": int(cnt("resp_503")), "resp_429": int(cnt("resp_429"))})

# timeline
mon = f"{R}/{name}_monitor.csv"
if os.path.exists(mon):
    data = list(csv.DictReader(open(mon)))
    if data:
        num = lambda r, k: float(r[k]) if r.get(k) not in ("", None, "inf") else None
        t = [num(r, "t_s") for r in data]
        fig, ax = plt.subplots(5, 1, figsize=(12, 14), sharex=True)
        ax[0].step(t, [num(r, "api_pods") for r in data], where="post", label="api pods ready")
        ax[0].step(t, [num(r, "api_desired") for r in data], where="post", linestyle="--", label="HPA desired")
        ax[0].step(t, [num(r, "worker_pods") for r in data], where="post", label="worker pods")
        ax[0].set_ylabel("pods"); ax[0].legend(fontsize=8)
        ax[1].plot(t, [num(r, "api_cpu_pct") for r in data], label="api CPU % of request (HPA target 70)")
        ax[1].plot(t, [num(r, "node_cpu_pct") for r in data], label="node CPU % (whole VM)")
        ax[1].axhline(70, color="grey", linestyle=":", linewidth=0.8)
        ax[1].set_ylabel("CPU %"); ax[1].legend(fontsize=8)
        ax[2].plot(t, [num(r, "rps") for r in data], label="served req/s")
        ax[2].plot(t, [num(r, "err5xx_rps") for r in data], label="5xx req/s", color="red")
        ax[2].set_ylabel("req/s"); ax[2].legend(fontsize=8)
        for q in ("p50_ms", "p95_ms", "p99_ms"):
            ax[3].plot(t, [num(r, q) for r in data], label=f"server {q[:-3]}")
        ax[3].axhline(120, color="black", linestyle="--", linewidth=0.8, label="NFR 120 ms")
        ax[3].set_yscale("log"); ax[3].set_ylabel("ms (log)"); ax[3].legend(fontsize=8)
        ax[4].plot(t, [num(r, "cache_hit_pct") for r in data], label="cache hit %")
        a2 = ax[4].twinx()
        a2.plot(t, [num(r, "outbox_backlog") for r in data], color="purple", label="outbox backlog")
        a2.plot(t, [num(r, "kafka_lag") for r in data], color="brown", marker=".", label="kafka lag")
        ax[4].set_ylabel("hit %"); a2.set_ylabel("events")
        ax[4].legend(loc="upper left", fontsize=8); a2.legend(loc="upper right", fontsize=8)
        ax[4].set_xlabel("seconds")
        fig.suptitle(name)
        fig.tight_layout()
        fig.savefig(f"{R}/{name}_timeline.png", dpi=110)
        print(f"saved {R}/{name}_timeline.png")
