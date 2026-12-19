# RustFlow image: one static-ish binary on a small Debian base.
#
#   docker build -f deploy/container/Dockerfile -t REGISTRY/rustflow:0.1.0 .
#
# Tasks with `runtime: process` run inside the worker's container, so a
# worker image must also hold the programs your pipelines call: build it
# FROM this image and add them (see deploy/README.md). The Rust version
# matches rust-toolchain.toml.
FROM docker.io/library/rust:1.97.0-slim-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p rustflow-cli

FROM docker.io/library/debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /var/lib/rustflow --shell /usr/sbin/nologin rustflow \
    && mkdir -p /var/lib/rustflow \
    && chown rustflow /var/lib/rustflow
COPY --from=build /src/target/release/rustflow /usr/local/bin/rustflow
USER 10001
WORKDIR /var/lib/rustflow
ENTRYPOINT ["/usr/local/bin/rustflow"]
CMD ["--version"]
