#!/usr/bin/env bash
# Resilience test: steady load for 5 min while parts of the system are broken on a fixed timeline.
#   bash scripts/chaos.sh [READ_RPS] [WRITE_RPS]
#
#   t= 60 s  Redis down      (scale to 0)       expect: reads still 200 (breaker opens -> DB), latency up
#   t=120 s  Redis back
#   t=150 s  Kafka down      (scale to 0)       expect: writes still 201 (outbox), outbox backlog grows
#   t=210 s  Kafka back                         expect: backlog drains, consumers catch up, no event lost
#   t=240 s  api pod deleted (graceful)         expect: ~no errors (preStop + graceful shutdown)
#   t=270 s  api pod killed  (SIGKILL, no grace) expect: a burst of connection errors, then recovery
#
# Afterwards: comment_count consistency check on the hot posts (exactly-once effect despite at-least-once delivery).
set -euo pipefail
cd "$(dirname "$0")/.."
R=${1:-1000}; W=${2:-50}
EV=results/chaos_events.csv

consistency() {   # posts whose stored comment_count differs from the real number of comments
  docker exec pg-primary psql -U blog -d blog -Atc "
    select count(*) filter (where p.comment_count <> c.n), count(*)
    from post p join (select post_id, count(*) n from comment
                      where post_id >= (select max(post_id) from post where post_id < 7300000000000000) - 1000 * 40960000
                      group by post_id) c using (post_id)"
}

kubectl -n blog patch hpa blog-api --type=merge -p '{"spec":{"minReplicas":4,"maxReplicas":4}}' >/dev/null
kubectl -n blog patch hpa blog-worker --type=merge -p '{"spec":{"minReplicas":1,"maxReplicas":1}}' >/dev/null
until [ "$(kubectl -n blog get deploy blog-api -o jsonpath='{.status.readyReplicas}')" = 4 ]; do sleep 5; done

echo "consistency before (mismatched, checked): $(consistency)"
echo "t_s,event" > "$EV"
bash scripts/run_k6.sh chaos MODE=steady READ_RPS="$R" WRITE_RPS="$W" DURATION=5m > results/chaos_console.txt 2>&1 &
K6=$!
# the k6 pod needs a few seconds to start: align t=0 with the monitor's start
start=$(date +%s)
at() { local d=$(( $1 - ( $(date +%s) - start ) )); [ $d -gt 0 ] && sleep $d; echo "$1,$2" >> "$EV"; echo "t=$1 $2"; }

at 60  "redis down";   kubectl -n blog scale deployment/redis --replicas=0 >/dev/null
at 120 "redis back";   kubectl -n blog scale deployment/redis --replicas=1 >/dev/null
at 150 "kafka down";   kubectl -n blog scale statefulset/kafka --replicas=0 >/dev/null
at 210 "kafka back";   kubectl -n blog scale statefulset/kafka --replicas=1 >/dev/null
victim=$(kubectl -n blog get pods -l app=blog-api -o jsonpath='{.items[0].metadata.name}')
at 240 "api pod deleted gracefully ($victim)"; kubectl -n blog delete pod "$victim" --wait=false >/dev/null
victim=$(kubectl -n blog get pods -l app=blog-api -o jsonpath='{.items[1].metadata.name}')
at 270 "api pod killed ($victim)"; kubectl -n blog delete pod "$victim" --grace-period=0 --force >/dev/null 2>&1

wait $K6 || true
sed -n '2,20p' results/chaos_console.txt

echo "waiting for the outbox and Kafka lag to drain..."
for i in $(seq 1 60); do
  b=$(docker exec pg-primary psql -U blog -d blog -Atc "select count(*) from outbox")
  lag=$(kubectl -n blog exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group comment-counter 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}')
  [ "$b" = 0 ] && [ "$lag" = 0 ] && break
  sleep 5
done
echo "outbox backlog $b, comment-counter lag $lag"
echo "consistency after (mismatched, checked): $(consistency)"
