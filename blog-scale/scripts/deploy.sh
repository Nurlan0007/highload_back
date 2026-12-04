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
kubectl -n blog rollout status statefulset/kafka --timeout=300s
kubectl -n blog rollout status deployment/redis --timeout=180s
# same tag, new image: restart so the pods pick up the freshly built image
kubectl -n blog rollout restart deployment/blog-api deployment/blog-worker
kubectl -n blog rollout status deployment/blog-api --timeout=300s
kubectl -n blog rollout status deployment/blog-worker --timeout=300s
kubectl -n blog get pods -o wide
echo "API: http://localhost:18081/v1/posts/7184659251200000"
