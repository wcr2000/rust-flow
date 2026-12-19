# RustFlow image for the benchmark: release build of this repository plus the
# same Python minor version as the Airflow image, so the payload runs on the
# same interpreter version in both engines.
# Build from the repository root:
#   docker build -f benchmarks/config/rustflow/Dockerfile -t rustflow-bench/rustflow:dev .
ARG RUST_IMAGE=rust:1.97-bookworm
ARG RUNTIME_IMAGE=python:3.12-slim-bookworm
FROM ${RUST_IMAGE} AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p rustflow-cli && strip target/release/rustflow

FROM ${RUNTIME_IMAGE}
COPY --from=build /src/target/release/rustflow /usr/local/bin/rustflow
COPY benchmarks/payload/ /opt/bench/payload/
RUN useradd --create-home --uid 50000 rustflow && mkdir -p /state /pipelines /bench/sink \
 && chown rustflow /state /pipelines /bench/sink
USER rustflow
ENV RUSTFLOW_HOME=/state
ENTRYPOINT ["/usr/local/bin/rustflow"]
