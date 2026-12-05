"""Samples the system every 5 s during a load test -> CSV (one row per sample).

  python scripts/monitor.py results/x_monitor.csv [k6-job-name]

Columns
  t_s                     seconds since start
  api_pods, api_desired   ready blog-api pods / HPA desired replicas
  api_cpu_pct             HPA's view: average CPU of api pods in % of their request (500m)
  worker_pods             ready blog-worker pods
  node_cpu_pct            whole Docker Desktop VM (kubectl top node): PostgreSQL, Kafka, k6 ... share it
  rps, p50/p95/p99_ms     SERVER-side, from the api pods' Micrometer histograms (delta between two samples)
  err5xx_rps              503/500 answers per second (load shedding, breaker open, DB errors)
  cache_hit_pct           Redis hits / (hits + misses + errors) in the interval
  pg_conns                connections of the app on the primary + replica
  outbox_backlog          events written by the API but not yet in Kafka
  kafka_lag               messages not yet processed, summed over all consumer groups (every 3rd sample)
Server-side latency excludes the k6 side and the network; the k6 summary has the client view.
"""
import csv
import json
import re
import subprocess
import sys
import threading
import time

OUT = sys.argv[1]
JOB = sys.argv[2] if len(sys.argv) > 2 else None
NS = "blog"
# labels up to the LAST "} " -- label values contain braces themselves (uri="/v1/posts/{id}"); a [^}]* pattern
# silently skipped every templated endpoint and counted only POST /v1/posts (bug in the first runs)
LINE = re.compile(r'^(\w+)\{(.*)\} ([0-9.eE+-]+|NaN)$')


def sh(*cmd, timeout=20):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout).stdout
    except Exception:
        return ""


def labels(s):
    return dict(re.findall(r'(\w+)="([^"]*)"', s))


def scrape(pod):
    """bucket counts by le, request count by status class, cache counters (cumulative) for one pod."""
    text = sh("kubectl", "get", "--raw", f"/api/v1/namespaces/{NS}/pods/{pod}:8081/proxy/actuator/prometheus")
    buckets, status, cache = {}, {}, {}
    for line in text.splitlines():
        m = LINE.match(line)
        if not m:
            continue
        name, lab, val = m.group(1), labels(m.group(2)), float(m.group(3))
        if name == "http_server_requests_seconds_bucket" and lab.get("uri", "").startswith("/v1"):
            le = float("inf") if lab["le"] == "+Inf" else float(lab["le"])
            buckets[le] = buckets.get(le, 0) + val
        elif name == "http_server_requests_seconds_count" and lab.get("uri", "").startswith("/v1"):
            k = lab.get("status", "?")[0] + "xx"
            status[k] = status.get(k, 0) + val
        elif name == "blog_cache_total":
            cache[lab["result"]] = cache.get(lab["result"], 0) + val
    return buckets, status, cache


def quantile(buckets, q):
    total = buckets.get(float("inf"), 0)
    if total <= 0:
        return ""
    for le in sorted(buckets):
        if buckets[le] >= q * total:
            return round(le * 1000, 2) if le != float("inf") else "inf"
    return ""


def db_numbers():
    q = ("select (select count(*) from pg_stat_activity where application_name like 'blog-scale%'), "
         "(select coalesce(max(id)-min(id)+1,0) from outbox)")
    p = sh("docker", "exec", "pg-primary", "psql", "-U", "blog", "-d", "blog", "-Atc", q).strip().split("|")
    r = sh("docker", "exec", "pg-replica", "psql", "-U", "blog", "-d", "blog", "-Atc",
           "select count(*) from pg_stat_activity where application_name like 'blog-scale%'").strip()
    try:
        return int(p[0]) + int(r or 0), int(p[1])
    except Exception:
        return "", ""


lag = {"value": ""}


def kafka_lag():
    out = sh("kubectl", "-n", NS, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
             "--bootstrap-server", "localhost:9092", "--describe", "--all-groups", timeout=40)
    total, seen = 0, False
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] in ("comment-counter", "cache-invalidator", "notifier") and parts[5].isdigit():
            total += int(parts[5])
            seen = True
    lag["value"] = total if seen else ""


def main():
    prev = {}
    start = time.time()
    tick = 0
    lag_thread = None
    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "api_pods", "api_desired", "api_cpu_pct", "worker_pods", "node_cpu_pct", "rps", "p50_ms",
                    "p95_ms", "p99_ms", "err5xx_rps", "cache_hit_pct", "pg_conns", "outbox_backlog", "kafka_lag"])
        while True:
            t0 = time.time()
            pods = json.loads(sh("kubectl", "-n", NS, "get", "pods", "-l", "app=blog-api", "-o", "json") or '{"items":[]}')
            ready = [p["metadata"]["name"] for p in pods["items"]
                     if any(c.get("type") == "Ready" and c.get("status") == "True" for c in p["status"].get("conditions", []))]
            hpa = json.loads(sh("kubectl", "-n", NS, "get", "hpa", "-o", "json") or '{"items":[]}')
            api_desired = api_cpu = worker_pods = ""
            for h in hpa["items"]:
                st = h.get("status", {})
                if h["metadata"]["name"] == "blog-api":
                    api_desired = st.get("desiredReplicas", "")
                    for m in st.get("currentMetrics", []) or []:
                        api_cpu = m.get("resource", {}).get("current", {}).get("averageUtilization", "")
                else:
                    worker_pods = st.get("currentReplicas", "")
            node = sh("kubectl", "top", "node", "--no-headers").split()
            node_cpu = node[2].rstrip("%") if len(node) > 2 else ""

            agg_b, agg_s, agg_c = {}, {}, {}
            for pod in ready:
                b, s, c = scrape(pod)
                pb, ps, pc = prev.get(pod, ({}, {}, {}))
                for k, v in b.items():
                    agg_b[k] = agg_b.get(k, 0) + v - pb.get(k, 0)
                for k, v in s.items():
                    agg_s[k] = agg_s.get(k, 0) + v - ps.get(k, 0)
                for k, v in c.items():
                    agg_c[k] = agg_c.get(k, 0) + v - pc.get(k, 0)
                prev[pod] = (b, s, c)
            dt = max(time.time() - t0, 1e-3) if tick == 0 else (time.time() - last)
            last = time.time()
            reqs = sum(agg_s.values())
            looked = agg_c.get("hit", 0) + agg_c.get("miss", 0) + agg_c.get("error", 0)
            hit = round(100 * agg_c.get("hit", 0) / looked, 1) if looked > 0 else ""

            if tick % 3 == 0 and (lag_thread is None or not lag_thread.is_alive()):
                lag_thread = threading.Thread(target=kafka_lag, daemon=True)
                lag_thread.start()
            conns, backlog = db_numbers()

            if tick > 0:   # the first sample only sets the baseline
                w.writerow([round(time.time() - start), len(ready), api_desired, api_cpu, worker_pods, node_cpu,
                            round(reqs / dt), quantile(agg_b, .50), quantile(agg_b, .95), quantile(agg_b, .99),
                            round(agg_s.get("5xx", 0) / dt, 1), hit, conns, backlog, lag["value"]])
                f.flush()
            tick += 1
            if JOB and tick > 2:
                done = sh("kubectl", "-n", NS, "get", "job", JOB, "-o", "jsonpath={.status.succeeded}{.status.failed}").strip()
                if done:
                    break
            time.sleep(max(0, 5 - (time.time() - t0)))


main()
