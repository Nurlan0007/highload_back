#!/usr/bin/env bash
# Cache on vs cache off at the same sustainable load, same 4 api pods (HPA pinned: a fair comparison).
#   bash scripts/run_steady_pair.sh [READ_RPS] [WRITE_RPS]
set -euo pipefail
cd "$(dirname "$0")/.."
R=${1:-1200}; W=${2:-60}

pods_ready() {   # wait until exactly 4 api pods are ready, then let the JIT settle
  kubectl -n blog rollout status deployment/blog-api --timeout=300s >/dev/null
  until [ "$(kubectl -n blog get deploy blog-api -o jsonpath='{.status.readyReplicas}')" = 4 ]; do sleep 5; done
  sleep 20
}
run() {          # $1 = run name; warm-up (DB buffers + cache) first, then the measured run
  bash scripts/run_k6.sh "warmup_$1" MODE=steady READ_RPS=500 WRITE_RPS=25 DURATION=60s > "results/warmup_$1_console.txt" 2>&1 || true
  bash scripts/cpu_sample.sh "results/$1_cpu.csv" & local S=$!
  bash scripts/run_k6.sh "$1" MODE=steady READ_RPS="$R" WRITE_RPS="$W" DURATION=3m > "results/$1_console.txt" 2>&1 || true
  kill $S 2>/dev/null || true
  sed -n '2,4p' "results/$1_console.txt"
}

kubectl -n blog patch hpa blog-api --type=merge -p '{"spec":{"minReplicas":4,"maxReplicas":4}}' >/dev/null
kubectl -n blog patch hpa blog-worker --type=merge -p '{"spec":{"minReplicas":1,"maxReplicas":1}}' >/dev/null

kubectl -n blog patch configmap blog-config --type=merge -p '{"data":{"BLOG_CACHE_ENABLED":"true"}}' >/dev/null
pods_ready
run steady_cache

kubectl -n blog patch configmap blog-config --type=merge -p '{"data":{"BLOG_CACHE_ENABLED":"false"}}' >/dev/null
kubectl -n blog rollout restart deployment/blog-api >/dev/null      # env vars are read at start
pods_ready
run steady_nocache

kubectl -n blog patch configmap blog-config --type=merge -p '{"data":{"BLOG_CACHE_ENABLED":"true"}}' >/dev/null
kubectl -n blog rollout restart deployment/blog-api >/dev/null
pods_ready
echo "cache re-enabled"
