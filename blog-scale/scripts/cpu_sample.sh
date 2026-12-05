#!/usr/bin/env bash
# Where does the CPU go? Samples every 10 s until stopped: CPU (millicores) of every pod in namespace blog
# (kubectl top = metrics-server) and of the two PostgreSQL containers (docker stats, % of one core -> millicores).
#   bash scripts/cpu_sample.sh results/x_cpu.csv
OUT=$1
echo "t_s,name,cpu_m,mem_mi" > "$OUT"
start=$(date +%s)
while true; do
  t=$(( $(date +%s) - start ))
  kubectl -n blog top pods --no-headers 2>/dev/null | awk -v t="$t" '{gsub("m","",$2); gsub("Mi","",$3); print t","$1","$2","$3}' >> "$OUT"
  docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' pg-primary pg-replica 2>/dev/null |
    awk -F, -v t="$t" '{gsub("%","",$2); split($3,m," "); mem=m[1]; if (mem ~ /GiB/) {gsub("GiB","",mem); mem*=1024} else gsub("MiB","",mem); printf "%s,%s,%d,%d\n", t, $1, $2*10, mem}' >> "$OUT"
  sleep 10
done
