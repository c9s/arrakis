# syntax=docker/dockerfile:1

# arrakis CLI image.
#
#   docker build -t arrakis .
#   docker run --rm -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
#     --env-file .env.local arrakis            # = arrakis run
#   docker run --rm ... arrakis check --online
#   docker run --rm -p 50051:50051 -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
#     arrakis marketdata serve                  # gRPC + WebSocket (/ws), no keys needed
#
# Credentials come from the environment (-e / --env-file), never the image.

ARG RUST_VERSION=1

FROM rust:${RUST_VERSION}-slim-bookworm AS build
WORKDIR /src
COPY . .
# The registry and target dir are BuildKit cache mounts: rebuilds after a
# source change recompile arrakis, not every dependency.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p arrakis \
    && cp target/release/arrakis /usr/local/bin/arrakis

# glibc, CA certificates (rustls verifies against the system store), no
# shell, runs as uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.title="arrakis" \
      org.opencontainers.image.description="Crypto trading framework in Rust (a rewrite of bbgo)" \
      org.opencontainers.image.source="https://github.com/c9s/arrakis" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /usr/local/bin/arrakis /usr/local/bin/arrakis
COPY examples /etc/arrakis/examples
# Mount the config here (or pass -c). The working directory is also where
# arrakis looks for .env.local / .env if you mount one instead of --env-file.
WORKDIR /etc/arrakis
ENV ARRAKIS_CONFIG=/etc/arrakis/arrakis.toml
# `arrakis marketdata serve` (gRPC and WebSocket), at the default [marketdata] listen port.
EXPOSE 50051
# SIGTERM (docker stop) shuts down gracefully: open orders are canceled
# within runtime.shutdown_timeout_secs; give docker stop at least that long.
ENTRYPOINT ["/usr/local/bin/arrakis"]
CMD ["run"]
