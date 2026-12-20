#!/bin/bash
set -uo pipefail
cd /opt/rfbench/rustflow/benchmarks/scripts
RES=/opt/rfbench/results/measured_kind
echo "=== final batch start $(date -u +%FT%TZ) ==="
kind delete cluster --name rfbench >/dev/null 2>&1 || true
rm -rf /opt/rfbench/results/measured_kind/w5_cron_fleet
run_one() {
  echo ">>> $(date -u +%FT%TZ) workload=$1 engines=$2 extra=${*:3}"
  ./run_suite.sh --no-build --profile kind --engines "$2" --workload "$1" "${@:3}" --results "$RES"
  echo "<<< $(date -u +%FT%TZ) rc=$? workload=$1"
}
run_one w5_cron_fleet rustflow-k8s,airflow-k8s,airflow-multi --minutes 2 --repeats 1
run_one w1_sequential rustflow-k8s,airflow-k8s,airflow-multi --pipelines w1_seq_d100ms --runs 1 --repeats 1
run_one w2_fanout_static rustflow-k8s,airflow-k8s,airflow-multi --pipelines w2_static_d1s_c16 --runs 1 --repeats 1
run_one w2_fanout_mapped rustflow-k8s,airflow-k8s,airflow-multi --pipelines w2_mapped_d1s_c16 --runs 1 --repeats 1
run_one w3_retry_timeout rustflow-k8s,airflow-k8s,airflow-multi --runs 1 --repeats 1
run_one w6_notify_branches rustflow-k8s,airflow-k8s,airflow-multi --runs 10 --repeats 1
echo "=== measured tail done $(date -u +%FT%TZ) ==="
python3 - <<'PY'
import re
t=open('/opt/rfbench/rustflow/benchmarks/scripts/run_suite.sh').read()
m=re.search(r'--user (\S+) --password (\S+)', t)
u=m.group(1); p=m.group(2).rstrip(')')
open('/opt/rfbench/idle_env.sh','w').write(f"export AIRFLOW_BENCH_USER={u!r}\nexport AIRFLOW_BENCH_PASSWORD={p!r}\n")
PY
source /opt/rfbench/idle_env.sh
cd /opt/rfbench/rustflow
echo ">>> idle single-host $(date -u +%FT%TZ)"
python3 benchmarks/scripts/idle_start.py --profile single-host \
  --engines rustflow,airflow-local,airflow-celery --modes b01,b02 \
  --idle-seconds 600 --warmup-seconds 30 --cold 10 --warm 10 \
  --out /opt/rfbench/results/idle_single
echo ">>> idle kind $(date -u +%FT%TZ)"
python3 benchmarks/scripts/idle_start.py --profile kind \
  --engines rustflow-k8s,airflow-k8s,airflow-multi --modes b01,b02 \
  --idle-seconds 600 --warmup-seconds 30 --kind-interval 15 --cold 3 --warm 3 \
  --out /opt/rfbench/results/idle_kind
echo "=== final batch done $(date -u +%FT%TZ) ==="
