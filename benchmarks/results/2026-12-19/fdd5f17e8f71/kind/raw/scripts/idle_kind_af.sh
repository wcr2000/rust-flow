#!/bin/bash
set -uo pipefail
source /opt/rfbench/idle_env.sh
cd /opt/rfbench/rustflow
python3 benchmarks/scripts/idle_start.py --profile kind \
  --engines airflow-k8s,airflow-multi --modes b01,b02 \
  --idle-seconds 600 --warmup-seconds 30 --kind-interval 15 --cold 3 --warm 3 \
  --out /opt/rfbench/results/idle_kind
echo IDLE-KIND-AF-RC=$?
