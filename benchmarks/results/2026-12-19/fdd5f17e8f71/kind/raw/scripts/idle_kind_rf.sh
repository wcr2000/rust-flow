#!/bin/bash
set -uo pipefail
source /opt/rfbench/idle_env.sh
cd /opt/rfbench/rustflow
rm -rf /opt/rfbench/results/idle_kind_rf
python3 benchmarks/scripts/idle_start.py --profile kind \
  --engines rustflow-k8s --modes b01,b02 \
  --idle-seconds 600 --warmup-seconds 30 --kind-interval 15 --cold 3 --warm 3 \
  --out /opt/rfbench/results/idle_kind_rf
echo IDLE-KIND-RF-RC=$?
