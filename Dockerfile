# ──────────────────────────────────────────────────────────────────
#  Stage 1 — builder
# ──────────────────────────────────────────────────────────────────
FROM rust:1-bookworm AS builder

WORKDIR /src

# Build tools for bundled crates (sqlx/postgresql_embedded, ring, musl)
RUN apt-get update && apt-get install -y --no-install-recommends musl-tools pkg-config cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release -p tgab-cli

# ──────────────────────────────────────────────────────────────────
#  Stage 2 — runtime
# ──────────────────────────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /data tgab \
    && install -d -o tgab -g tgab /data /downloads

COPY --from=builder /src/target/release/tgab /usr/local/bin/tgab

USER tgab

ENV APP_HOST=0.0.0.0 APP_PORT=8080 OPEN_BROWSER=0 \
    DOWNLOAD_DIR=/downloads SESSION_PATH=/data/telegram.session

VOLUME ["/data", "/downloads"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=5 \
  CMD ["tgab", "healthcheck", "http://127.0.0.1:8080/status"]

ENTRYPOINT ["tgab"]
CMD ["serve"]
