# =============================================================================
# SureMimi (烁耳) Production Multi-Stage Dockerfile
# =============================================================================
# Build from repository root:
#   docker build -t suremimi:latest .
#
# Quick run (with API token enforced on non-loopback bind):
#   docker run -p 8091:8091 -e SUREMIMI_API_TOKEN=change-me -v mimi-data:/data suremimi:latest
# =============================================================================

# ── Stage 1: Build Native Rust `suremimi` Release Binary ──────────────────────
FROM rust:1-bookworm AS builder
WORKDIR /src

RUN apt-get update && \
    apt-get install -y --no-install-recommends pkg-config ca-certificates git && \
    rm -rf /var/lib/apt/lists/*

ENV CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse \
    CARGO_NET_GIT_FETCH_WITH_CLI=true

COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY crates ./crates

RUN cargo build --release --bin suremimi && \
    strip /src/target/release/suremimi

# ── Stage 2: Minimal Debian Runtime (+ Python 3 for Managed Script Engine) ────
FROM debian:bookworm-slim AS runtime
WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      python3 \
      tzdata && \
    rm -rf /var/lib/apt/lists/*

ENV TZ=Asia/Shanghai \
    RUST_LOG=info,tower_http=warn \
    PYTHONPATH=/app/python/sdk \
    SUREMIMI_WAL_DIR=/data/wal

COPY --from=builder /src/target/release/suremimi /usr/local/bin/suremimi
COPY python/sdk /app/python/sdk
COPY examples/starter-line /app/examples/starter-line

RUN mkdir -p /data/wal

VOLUME ["/data"]
EXPOSE 8091

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8091/health || exit 1

ENTRYPOINT ["suremimi"]
CMD ["serve", "--bind", "0.0.0.0:8091", "--wal-dir", "/data/wal"]
