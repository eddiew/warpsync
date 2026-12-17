# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --locked -p warpsync-server --bin warpsync-server \
    && strip /app/target/release/warpsync-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system warpsync \
    && useradd --system --gid warpsync --no-create-home --shell /usr/sbin/nologin warpsync

COPY --from=builder /app/target/release/warpsync-server /usr/local/bin/warpsync-server

USER warpsync

ENV WARPSYNC_BIND=0.0.0.0:4040 \
    RUST_LOG=info

EXPOSE 4040

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:4040/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/warpsync-server"]
