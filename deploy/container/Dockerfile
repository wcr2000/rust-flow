# RustFlow image: the rustflow binary on a small Debian base.
#
#   docker build -f deploy/container/Dockerfile -t REGISTRY/rustflow:0.1.0 .
#
# Tasks with `runtime: process` run inside the worker's container, so a
# worker image must also hold the programs your pipelines call: build it
# FROM this image and add them (see deploy/README.md). The Rust version
# matches rust-toolchain.toml.
FROM docker.io/library/rust:1.97.0-slim-bookworm AS build
# Use the image's toolchain as it is; rust-toolchain.toml would otherwise
# make rustup download rustfmt and clippy, which the build does not need.
ENV RUSTUP_TOOLCHAIN=1.97.0
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p rustflow-cli

FROM docker.io/library/debian:bookworm-slim
# tini as PID 1 reaps processes that tasks leave behind.
RUN apt-get update \
    && apt-get install -y --no-install-recommends tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /var/lib/rustflow --shell /usr/sbin/nologin rustflow \
    && mkdir -p /var/lib/rustflow \
    && chown rustflow /var/lib/rustflow
COPY --from=build /src/target/release/rustflow /usr/local/bin/rustflow
USER 10001
WORKDIR /var/lib/rustflow
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/rustflow"]
CMD ["--version"]
