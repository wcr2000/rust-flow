#!/usr/bin/env bash
# Run one benchmark workload against one or more engines, with cold repeats
# and alternating engine order, per docs/sop/BENCHMARK_PROTOCOL.md.
#
#   benchmarks/scripts/run_suite.sh --profile single-host \
#       --engines rustflow,airflow-local,airflow-celery \
#       --workload w4_short_tasks_load --rate 30 --repeats 5
#
# Profiles and engines:
#   single-host  rustflow | airflow-local | airflow-celery   (docker compose)
#   kind         rustflow-k8s | airflow-k8s | airflow-multi  (kind + Helm)
#
# Options:
#   --pipelines a,b   only these pipelines of the workload (e.g. one w1 duration)
#   --rate R          w4: runs per minute
#   --runs N          serial workloads: runs per repeat (default from workloads.json)
#   --minutes M       w4/w5: override the window length (smoke tests only)
#   --parallel N      engine-wide task concurrency (default 32; w2 uses the pipeline's cap)
#   --status S        measurement_status written to results.csv (default measured)
#   --run-timeout S   give up waiting for triggered runs after S seconds (default 3600)
#   --results DIR     default benchmarks/results/<date>/<commit>/
#   --no-build        do not build images
#
# Requirements: docker (compose v2), python3; for kind: kind, kubectl, helm.
# Every repeat starts from empty state. Raw files stay in the repeat folder.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH="$(cd "$HERE/.." && pwd)"
REPO="$(cd "$BENCH/.." && pwd)"

PROFILE=single-host
ENGINES=""
WORKLOAD=""
PIPELINES=""
RATE=""
RUNS=""
MINUTES=""
REPEATS=5
PARALLEL=32
STATUS=measured
RUN_TIMEOUT=3600
RESULTS=""
BUILD=1
AIRFLOW_CHART_VERSION="${AIRFLOW_CHART_VERSION:-1.22.0}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) PROFILE="$2"; shift 2 ;;
    --engines) ENGINES="$2"; shift 2 ;;
    --workload) WORKLOAD="$2"; shift 2 ;;
    --pipelines) PIPELINES="$2"; shift 2 ;;
    --rate) RATE="$2"; shift 2 ;;
    --runs) RUNS="$2"; shift 2 ;;
    --minutes) MINUTES="$2"; shift 2 ;;
    --repeats) REPEATS="$2"; shift 2 ;;
    --parallel) PARALLEL="$2"; shift 2 ;;
    --status) STATUS="$2"; shift 2 ;;
    --run-timeout) RUN_TIMEOUT="$2"; shift 2 ;;
    --results) RESULTS="$2"; shift 2 ;;
    --no-build) BUILD=0; shift ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
[[ -n "$ENGINES" && -n "$WORKLOAD" ]] || { echo "--engines and --workload are required" >&2; exit 2; }

COMMIT="$(git -C "$REPO" rev-parse --short=12 HEAD 2>/dev/null || echo unknown)"
RESULTS="${RESULTS:-$BENCH/results/$(date -u +%Y-%m-%d)/$COMMIT}"
mkdir -p "$RESULTS"
RESULTS="$(cd "$RESULTS" && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/rfbench.XXXXXX")"
chmod 0777 "$WORK"
cleanup() {
  # Task containers write into the sink as their own user, so the host user may
  # not be able to delete those files; fall back to a root container.
  rm -rf "$WORK" 2>/dev/null || docker run --rm --user 0 --entrypoint /bin/rm \
    -v "$WORK:/w" rustflow-bench/rustflow:dev -rf /w/. >/dev/null 2>&1 || true
  rm -rf "$WORK" 2>/dev/null || true
}
trap cleanup EXIT
FAILED=0

TOKEN_FILE="$WORK/api-token"
python3 -c 'import secrets; print(secrets.token_hex(32))' > "$TOKEN_FILE"
chmod 0644 "$TOKEN_FILE"   # read by the container user; benchmark-only token

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }

"$HERE/env_manifest.sh" "$PROFILE" > "$RESULTS/manifest-$PROFILE.json" || log "manifest incomplete"

build_images() {
  [[ "$BUILD" == 1 ]] || return 0
  log "building images"
  docker build -q -f "$BENCH/config/rustflow/Dockerfile" -t rustflow-bench/rustflow:dev "$REPO" >/dev/null
  docker build -q -f "$BENCH/config/airflow/Dockerfile" -t rustflow-bench/airflow:3.1.7 "$REPO" >/dev/null
  BUILD=0
}

engine_label() { echo "$1"; }

# ---- single-host profile ---------------------------------------------------

sh_up() {  # engine
  local e="$1"
  export BENCH_SINK_HOST="$SINK" BENCH_PARALLELISM="$PAR" BENCH_ENGINE_LABEL="$e"
  case "$e" in
    rustflow)
      export BENCH_PIPELINES_HOST="$PIPES" BENCH_TOKEN_FILE="$TOKEN_FILE"
      docker compose -f "$BENCH/config/rustflow/compose.yaml" up -d >/dev/null
      URL=http://127.0.0.1:18081
      for _ in $(seq 1 120); do
        curl -fsS "$URL/api/v1/health/ready" >/dev/null 2>&1 && break; sleep 0.5
      done ;;
    airflow-local|airflow-celery)
      local prof=local; [[ "$e" == airflow-celery ]] && prof=celery
      export AIRFLOW_EXECUTOR=LocalExecutor; [[ "$prof" == celery ]] && export AIRFLOW_EXECUTOR=CeleryExecutor
      docker compose -f "$BENCH/config/airflow/compose.yaml" --profile "$prof" up -d >/dev/null
      URL=http://127.0.0.1:18080
      for _ in $(seq 1 180); do
        curl -fsS "$URL/api/v2/monitor/health" >/dev/null 2>&1 && break; sleep 2
      done ;;
    *) echo "engine $e is not in profile single-host" >&2; exit 2 ;;
  esac
}

sh_down() {  # engine
  case "$1" in
    rustflow) docker compose -f "$BENCH/config/rustflow/compose.yaml" down -v >/dev/null 2>&1 || true ;;
    airflow-*) docker compose -f "$BENCH/config/airflow/compose.yaml" --profile local --profile celery down -v >/dev/null 2>&1 || true ;;
  esac
}

sh_sampler_args() {
  case "$1" in
    rustflow) echo "--docker rustflow=rfbench-rustflow" ;;
    airflow-local) echo "--docker postgres=rfbench-postgres --docker api-server=rfbench-airflow-apiserver --docker scheduler=rfbench-airflow-scheduler --docker dag-processor=rfbench-airflow-dag-processor" ;;
    airflow-celery) echo "--docker postgres=rfbench-postgres --docker redis=rfbench-redis --docker api-server=rfbench-airflow-apiserver --docker scheduler=rfbench-airflow-scheduler --docker dag-processor=rfbench-airflow-dag-processor --docker worker=rfbench-airflow-worker" ;;
  esac
}

sh_collect() {  # engine dir
  local e="$1" d="$2"
  if [[ "$e" == rustflow ]]; then
    docker stop -t 30 rfbench-rustflow >/dev/null
    mkdir -p "$d/state"
    for f in rustflow.db rustflow.db-wal rustflow.db-shm; do
      docker cp "rfbench-rustflow:/state/$f" "$d/state/$f" >/dev/null 2>&1 || true
    done
    python3 "$HERE/collect.py" rustflow --db "$d/state/rustflow.db" --window "$d/window.json" --out "$d/attempts.csv"
  else
    python3 "$HERE/collect.py" airflow \
      --psql "docker exec -i rfbench-postgres psql -U airflow -d airflow" \
      --window "$d/window.json" --out "$d/attempts.csv"
    docker logs rfbench-airflow-scheduler > "$d/scheduler.log" 2>&1 || true
  fi
}

# ---- kind profile (written, not yet run) -------------------------------------

kind_setup() {
  command -v kind >/dev/null && command -v helm >/dev/null && command -v kubectl >/dev/null \
    || { echo "kind, helm and kubectl are required" >&2; exit 2; }
  if ! kind get clusters | grep -qx rfbench; then
    sed "s#\${BENCH_ROOT}#$WORK#" "$BENCH/config/airflow/kind/cluster.yaml" > "$WORK/cluster.yaml"
    kind create cluster --config "$WORK/cluster.yaml" --wait 120s
  fi
  kind load docker-image --name rfbench rustflow-bench/rustflow:dev rustflow-bench/airflow:3.1.7
  helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
  kubectl apply -f "$BENCH/config/airflow/kind/metrics-server.yaml" >/dev/null
  kubectl -n kube-system rollout status deploy/metrics-server --timeout=180s >/dev/null
}

kind_up() {
  local e="$1"
  case "$e" in
    rustflow-k8s)
      rm -rf "$WORK/pipelines"; cp -r "$PIPES" "$WORK/pipelines"
      kubectl apply -f "$BENCH/config/rustflow/k8s.yaml" >/dev/null
      kubectl -n rfbench create secret generic rfbench-token --from-file=api-token="$TOKEN_FILE" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
      kubectl -n rfbench rollout status deploy/rustflow --timeout=300s >/dev/null
      kubectl -n rfbench port-forward deploy/rustflow 18081:8080 >/dev/null 2>&1 & PF=$!
      URL=http://127.0.0.1:18081 ;;
    airflow-k8s|airflow-multi)
      kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f - >/dev/null
      local extra=(); [[ "$e" == airflow-multi ]] && extra=(-f "$BENCH/config/airflow/kind/values-multi.yaml")
      # A pre-fetched chart tarball may be supplied via AIRFLOW_CHART_TGZ so the round does not
      # depend on fetching from archive.apache.org at run time.
      local chart_ref="apache-airflow/airflow" chart_ver=(--version "$AIRFLOW_CHART_VERSION")
      if [[ -n "${AIRFLOW_CHART_TGZ:-}" ]]; then
        [[ -f "$AIRFLOW_CHART_TGZ" ]] || { echo "AIRFLOW_CHART_TGZ=$AIRFLOW_CHART_TGZ not found" >&2; exit 2; }
        chart_ref="$AIRFLOW_CHART_TGZ"; chart_ver=()
      fi
      helm upgrade --install airflow "$chart_ref" "${chart_ver[@]}" \
        -n airflow -f "$BENCH/config/airflow/kind/values-kubernetes.yaml" "${extra[@]}" \
        --wait --timeout 15m >/dev/null
      kubectl -n airflow port-forward svc/airflow-api-server 18080:8080 >/dev/null 2>&1 & PF=$!
      URL=http://127.0.0.1:18080 ;;
    *) echo "engine $e is not in profile kind" >&2; exit 2 ;;
  esac
  sleep 3
}

kind_down() {
  [[ -n "${PF:-}" ]] && kill "$PF" 2>/dev/null || true
  case "$1" in
    rustflow-k8s) kubectl delete namespace rfbench --wait=true >/dev/null 2>&1 || true ;;
    airflow-*) helm uninstall airflow -n airflow --wait >/dev/null 2>&1 || true
               kubectl delete namespace airflow --wait=true >/dev/null 2>&1 || true ;;
  esac
}

kind_collect() {
  local e="$1" d="$2"
  if [[ "$e" == rustflow-k8s ]]; then
    local pod; pod="$(kubectl -n rfbench get pod -l app=rustflow -o name | head -1)"
    mkdir -p "$d/state"
    for f in rustflow.db rustflow.db-wal rustflow.db-shm; do
      kubectl -n rfbench cp "${pod#pod/}:/state/$f" "$d/state/$f" >/dev/null 2>&1 || true
    done
    python3 "$HERE/collect.py" rustflow --db "$d/state/rustflow.db" --window "$d/window.json" --out "$d/attempts.csv"
  else
    python3 "$HERE/collect.py" airflow \
      --psql "kubectl -n airflow exec -i airflow-postgresql-0 -- env PGPASSWORD=postgres psql -U postgres -d postgres" \
      --window "$d/window.json" --out "$d/attempts.csv"
  fi
}

# ---- main loop ---------------------------------------------------------------

build_images
[[ "$PROFILE" == kind ]] && kind_setup

IFS=, read -r -a ENGINE_LIST <<< "$ENGINES"
n=${#ENGINE_LIST[@]}
for ((r = 0; r < REPEATS; r++)); do
  for ((k = 0; k < n; k++)); do
    e="${ENGINE_LIST[$(((k + r) % n))]}"   # rotate the order every repeat
    d="$RESULTS/$WORKLOAD/$e/repeat-$(printf %02d "$r")"
    mkdir -p "$d"
    if [[ "$PROFILE" == kind ]]; then
      # kind pods mount /bench/sink at a fixed path inside the node, so every
      # repeat gets a fresh 0777 sink there rather than a per-repeat host dir.
      SINK="${WORK:?}/sink"
      # The payload writes counters/ as the container user; fall back to a root container.
      rm -rf "$SINK" 2>/dev/null || docker run --rm --user 0 --entrypoint /bin/rm \
        -v "$WORK:/w" rustflow-bench/rustflow:dev -rf /w/sink >/dev/null
      mkdir -p "$SINK"; chmod 0777 "$SINK"
    else
      SINK="$WORK/sink-$r-$k"; mkdir -p "$SINK"; chmod 0777 "$SINK"   # fresh per repeat
    fi
    PIPES="$WORK/pipelines-gen"; rm -rf "$PIPES"
    PAR="$PARALLEL"
    engine_kind=airflow; [[ "$e" == rustflow* ]] && engine_kind=rustflow

    if [[ "$engine_kind" == rustflow ]]; then
      if ! python3 "$HERE/gen_rustflow.py" --workload "$WORKLOAD" --out "$PIPES" \
            --sink /bench/sink --payload-bin /usr/local/bin/rf-bench-payload \
            --engine-label "$e" 2> "$d/na.txt"; then
        log "$e $WORKLOAD: N/A ($(cat "$d/na.txt"))"; continue
      fi
      if [[ -n "$PIPELINES" ]]; then
        for f in "$PIPES"/*.yaml; do
          b="$(basename "$f" .yaml)"; [[ ",$PIPELINES," == *",$b,"* ]] || rm -f "$f"
        done
      fi
      # A pipeline's own concurrency cap (w2) becomes the engine-wide limit.
      cap="$(python3 -c 'import json,sys; m=json.load(open(sys.argv[1])); s=sys.argv[2].split(",") if sys.argv[2] else None; c=[p["concurrency"] for p in m["pipelines"] if p["concurrency"] and (not s or p["name"] in s)]; print(c[0] if len(set(c))==1 else "")' "$PIPES/meta.json" "$PIPELINES")"
      [[ -n "$cap" ]] && PAR="$cap"
    fi

    log "repeat $r: $e $WORKLOAD (parallel $PAR)"
    if [[ "$PROFILE" == kind ]]; then kind_up "$e"; else sh_up "$e"; fi
    t_ready="$(date +%s%3N)"

    sampler_args=""
    if [[ "$PROFILE" == kind ]]; then
      ns=airflow; [[ "$e" == rustflow-k8s ]] && ns=rfbench
      sampler_args="--interval 15 --kubectl $ns"
    else
      sampler_args="--interval 1 $(sh_sampler_args "$e")"
    fi
    # shellcheck disable=SC2086
    python3 "$HERE/sample_resources.py" --out "$d/samples.csv" $sampler_args & SAMPLER=$!

    drv=(python3 "$HERE/driver.py" "$engine_kind" --url "$URL" --workload "$WORKLOAD" --out "$d"
         --repeat "$r" --run-timeout "$RUN_TIMEOUT")
    [[ "$engine_kind" == rustflow ]] && drv+=(--token-file "$TOKEN_FILE") || drv+=(--user admin --password admin)
    [[ -n "$PIPELINES" ]] && drv+=(--pipelines "$PIPELINES")
    [[ -n "$RATE" ]] && drv+=(--rate "$RATE")
    [[ -n "$RUNS" ]] && drv+=(--runs "$RUNS")
    [[ -n "$MINUTES" ]] && drv+=(--minutes "$MINUTES")
    set +e; "${drv[@]}" 2>&1 | tee "$d/driver.log"; drv_rc=${PIPESTATUS[0]}; set -e

    kill -INT "$SAMPLER" 2>/dev/null || true; wait "$SAMPLER" 2>/dev/null || true
    if [[ "$drv_rc" != 0 ]]; then
      FAILED=1
      log "driver exited $drv_rc; container logs in $d/diag.log"
      if [[ "$PROFILE" == single-host ]]; then
        for c in $(docker ps -a --format '{{.Names}}' | grep '^rfbench-'); do
          { echo "=== $c"; docker logs --tail 200 "$c" 2>&1; } >> "$d/diag.log"
        done
        tail -n 120 "$d/diag.log" >&2 || true
      fi
    fi
    if [[ -f "$d/window.json" ]]; then
      if [[ "$PROFILE" == kind ]]; then kind_collect "$e" "$d"; else sh_collect "$e" "$d"; fi
      cp "$SINK/effects.jsonl" "$d/effects.jsonl" 2>/dev/null || touch "$d/effects.jsonl"
      version=3.1.7; [[ "$engine_kind" == rustflow ]] && version="$COMMIT"
      python3 "$HERE/summarize.py" --results "$d" --sink "$d" --engine-version "$version" \
        --commit "$COMMIT" --profile "$PROFILE/$e" --samples "$d/samples.csv" --status "$STATUS" \
        | tee "$d/summary.log" || { FAILED=1; log "summarize failed for $d"; }
    fi
    echo "{\"driver_exit\": $drv_rc, \"ready_at_ms\": $t_ready}" > "$d/exit.json"
    if [[ "$PROFILE" == kind ]]; then kind_down "$e"; else sh_down "$e"; fi
  done
done
[[ "$PROFILE" == kind ]] && kind delete cluster --name rfbench >/dev/null 2>&1 || true
log "results in $RESULTS"
exit "$FAILED"
