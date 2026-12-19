# Airflow image for the benchmark: the official 3.1.7 image plus the benchmark
# DAGs baked in (no git-sync) and the same native payload binary RustFlow runs.
# Build from the repository root:
#   docker build -f benchmarks/config/airflow/Dockerfile -t rustflow-bench/airflow:3.1.7 .
ARG RUST_IMAGE=rust:1.97-bookworm
ARG AIRFLOW_IMAGE=apache/airflow:3.1.7-python3.12
FROM ${RUST_IMAGE} AS payload
WORKDIR /src
COPY benchmarks/payload/ /src/
COPY rust-toolchain.toml /src/rust-toolchain.toml
RUN cargo build --release --locked

FROM ${AIRFLOW_IMAGE}
COPY --from=payload /src/target/release/rf-bench-payload /opt/bench/bin/rf-bench-payload
# bench_spec.py is harness code the DAG file imports (it reads workloads.json).
COPY --chown=airflow:root benchmarks/payload/bench_spec.py /opt/bench/harness/bench_spec.py
COPY --chown=airflow:root benchmarks/config/workloads.json /opt/bench/config/workloads.json
COPY --chown=airflow:root benchmarks/fixtures/airflow/dags/ /opt/airflow/dags/
# Benchmark-only login (admin/admin). The simple auth manager opens this file
# for appending, so it must be writable by the airflow user.
COPY --chown=airflow:root benchmarks/config/airflow/sam-passwords.json /opt/airflow/bench-sam-passwords.json
ENV PYTHONPATH=/opt/bench/harness \
    BENCH_WORKLOADS_FILE=/opt/bench/config/workloads.json \
    BENCH_PAYLOAD_BIN=/opt/bench/bin/rf-bench-payload \
    BENCH_SINK=/bench/sink \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/opt/airflow/bench-sam-passwords.json
