# syntax=docker/dockerfile:1.7
# Multi-stage build:
# - assets: Vite dashboard build (Node)
# - build: Rust release binary using BuildKit cache mounts for registry + target
# - runtime: minimal Debian slim image with only binary, built assets, views, CA certs

FROM node:22-bookworm-slim AS assets
WORKDIR /src/apps/openengage
COPY apps/openengage/package.json apps/openengage/package-lock.json* ./
RUN npm ci --no-audit --no-fund
COPY apps/openengage/resources ./resources
COPY apps/openengage/vite.config.ts apps/openengage/tsconfig.json ./
RUN npm run build

FROM rust:1-bookworm AS build
WORKDIR /src
# lld links release binaries faster than GNU ld on Linux CI/Docker builders.
RUN apt-get update \
    && apt-get install -y --no-install-recommends lld \
    && rm -rf /var/lib/apt/lists/*
# Copy manifests and sources; BuildKit cache mounts keep dependency artifacts
# reusable across source changes without inflating the image layer.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps/openengage ./apps/openengage
COPY sdks/server-rust ./sdks/server-rust
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    CARGO_INCREMENTAL=0 \
    RUSTFLAGS="-C link-arg=-fuse-ld=lld" \
    cargo build --locked --release -p openengage --bin openengage \
    && mkdir -p /out \
    && cp target/release/openengage /out/openengage \
    && strip --strip-debug --strip-unneeded /out/openengage

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 openengage \
    && useradd --system --uid 10001 --gid openengage --home-dir /app --shell /usr/sbin/nologin openengage \
    && mkdir -p /app/data/exports \
    && chown -R openengage:openengage /app
WORKDIR /app
COPY --from=build /out/openengage /usr/local/bin/openengage
COPY --from=assets /src/apps/openengage/public/build ./public/build
COPY --from=build /src/apps/openengage/resources/views ./resources/views
USER openengage
ENV OPENENGAGE_EXPORT_DIR=/app/data/exports
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/openengage"]
CMD ["serve", "--port=8080", "--host=0.0.0.0"]
