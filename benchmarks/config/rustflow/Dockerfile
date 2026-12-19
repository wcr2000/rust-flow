# RustFlow image for the benchmark: release build of this repository plus the
# native benchmark payload. No Python in the image.
# Build from the repository root:
#   docker build -f benchmarks/config/rustflow/Dockerfile -t rustflow-bench/rustflow:dev .
ARG RUST_IMAGE=rust:1.97-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim
FROM ${RUST_IMAGE} AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p rustflow-cli && strip target/release/rustflow \
 && cargo build --release --locked --manifest-path benchmarks/payload/Cargo.toml

FROM ${RUNTIME_IMAGE}
COPY --from=build /src/target/release/rustflow /usr/local/bin/rustflow
COPY --from=build /src/benchmarks/payload/target/release/rf-bench-payload /usr/local/bin/rf-bench-payload
RUN useradd --create-home --uid 50000 rustflow && mkdir -p /state /pipelines /bench/sink \
 && chown rustflow /state /pipelines /bench/sink
USER rustflow
ENV RUSTFLOW_HOME=/state
ENTRYPOINT ["/usr/local/bin/rustflow"]
