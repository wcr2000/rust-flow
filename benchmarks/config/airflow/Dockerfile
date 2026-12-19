# Airflow image for the benchmark: official 3.1.7 image plus the shared payload
# and the benchmark DAGs baked in (no git-sync, no extra pip packages).
# Build from the repository root:
#   docker build -f benchmarks/config/airflow/Dockerfile -t rustflow-bench/airflow:3.1.7 .
ARG AIRFLOW_IMAGE=apache/airflow:3.1.7-python3.12
FROM ${AIRFLOW_IMAGE}
COPY --chown=airflow:root benchmarks/payload/ /opt/bench/payload/
COPY --chown=airflow:root benchmarks/config/workloads.json /opt/bench/config/workloads.json
COPY --chown=airflow:root benchmarks/fixtures/airflow/dags/ /opt/airflow/dags/
ENV PYTHONPATH=/opt/bench/payload \
    BENCH_WORKLOADS_FILE=/opt/bench/config/workloads.json \
    BENCH_SINK=/bench/sink
