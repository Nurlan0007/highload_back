#!/usr/bin/env bash
# Build the image and deploy everything to Docker Desktop's Kubernetes.
#   bash scripts/deploy.sh
# Needs: Docker Desktop with Kubernetes enabled, the SIS #3 database running (cd ../blog-db && docker compose up -d)
# and sql/20_scale.sql applied once.
set -euo pipefail
cd "$(dirname "$0")/.."

MVN=${MVN:-mvn}
command -v "$MVN" >/dev/null 2>&1 || MVN="/c/Program Files/JetBrains/IntelliJ IDEA 2024.3.2.2/plugins/maven/lib/maven3/bin/mvn"

echo "== build jar + image"
"$MVN" -q -B package -DskipTests
docker build -q -t blog-scale:1.0 .

echo "== metrics-server (the HPA reads pod CPU from it)"
if ! kubectl -n kube-system get deployment metrics-server >/dev/null 2>&1; then
  kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml
  # Docker Desktop's kubelet uses a self-signed certificate: tell metrics-server not to verify it
  kubectl -n kube-system patch deployment metrics-server --type=json \
    -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi

echo "== blog namespace"
kubectl apply -f k8s/
# where PostgreSQL is: the compose containers' IPs (see k8s/15-postgres.yaml for why not host.docker.internal)
for c in pg-primary pg-replica; do
  ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$c")
  [ -n "$ip" ] || { echo "container $c is not running (cd ../blog-db && docker compose up -d)"; exit 1; }
  kubectl apply -f - <<EOF
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: $c-1
  namespace: blog
  labels: { kubernetes.io/service-name: $c }
addressType: IPv4
ports: [ { name: postgres, port: 5432 } ]
endpoints: [ { addresses: ["$ip"] } ]
EOF
done
kubectl -n blog rollout status statefulset/kafka --timeout=300s
kubectl -n blog rollout status deployment/redis --timeout=180s
# same tag, new image: restart so the pods pick up the freshly built image
kubectl -n blog rollout restart deployment/blog-api deployment/blog-worker
kubectl -n blog rollout status deployment/blog-api --timeout=300s
kubectl -n blog rollout status deployment/blog-worker --timeout=300s
kubectl -n blog get pods -o wide
# A pod can be Ready without ANY database connection (readiness deliberately ignores the DB, pools start lazily),
# so check the real thing: the app must hold connections on both databases.
sleep 5
curl -s -o /dev/null http://localhost:18081/v1/posts/7184659251200000 || true
for c in pg-primary pg-replica; do
  n=$(docker exec "$c" psql -U blog -d blog -Atc "select count(*) from pg_stat_activity where application_name like 'blog-scale%'")
  echo "app connections on $c: $n"
  [ "$n" -gt 0 ] || { echo "ERROR: the pods cannot reach $c"; exit 1; }
done
echo "API: http://localhost:18081/v1/posts/7184659251200000"
