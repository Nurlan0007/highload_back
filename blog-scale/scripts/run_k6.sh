#!/usr/bin/env bash
# Run one k6 load test as a Kubernetes Job (inside the cluster) and record what the system did meanwhile.
#   bash scripts/run_k6.sh <name> [KEY=VALUE ...]        e.g.  bash scripts/run_k6.sh steady READ_RPS=4000
# Writes results/<name>_k6.json (k6 summary) and results/<name>_monitor.csv (scripts/monitor.py, every 5 s).
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=$1; shift
# Kubernetes object names allow only [a-z0-9-]: steady_cache -> k6-steady-cache (result files keep NAME)
JOB="k6-$(echo "$NAME" | tr '[:upper:]_' '[:lower:]-')"
mkdir -p results

kubectl -n blog create configmap k6-script --from-file=load/t10.js --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n blog delete job "$JOB" --ignore-not-found --wait=true >/dev/null

ENV_YAML=""
for kv in "$@"; do
  ENV_YAML+="            - { name: \"${kv%%=*}\", value: \"${kv#*=}\" }"$'\n'
done
[ -z "$ENV_YAML" ] && ENV_YAML="            - { name: \"MODE\", value: \"steady\" }"$'\n'

kubectl apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $JOB
  namespace: blog
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 3600
  template:
    metadata:
      labels: { app: k6 }
    spec:
      restartPolicy: Never
      enableServiceLinks: false
      containers:
        - name: k6
          image: grafana/k6:0.54.0
          args: ["run", "--quiet", "--no-color", "/scripts/t10.js"]
          env:
$ENV_YAML
          resources:
            requests: { cpu: "1", memory: 512Mi }
          volumeMounts:
            - { name: script, mountPath: /scripts }
      volumes:
        - name: script
          configMap: { name: k6-script }
EOF

echo "== $JOB started $(date +%T); monitoring every 5 s"
python scripts/monitor.py "results/${NAME}_monitor.csv" "$JOB" &
MON=$!
until [ -n "$(kubectl -n blog get job "$JOB" -o jsonpath='{.status.succeeded}{.status.failed}')" ]; do sleep 5; done
sleep 6
kill $MON 2>/dev/null || true
wait $MON 2>/dev/null || true

kubectl -n blog logs "job/$JOB" > "results/${NAME}_k6.log"
python - "$NAME" <<'PY'
import sys, json
name = sys.argv[1]
log = open(f"results/{name}_k6.log", encoding="utf-8").read()
blob = log.split("=====K6_SUMMARY_JSON=====")[1].split("=====END=====")[0]
json.dump(json.loads(blob), open(f"results/{name}_k6.json", "w"), indent=1)
PY
python scripts/report.py "$NAME"
