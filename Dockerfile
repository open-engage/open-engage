FROM node:22-bookworm-slim AS assets
WORKDIR /src/apps/openengage
COPY apps/openengage/package.json apps/openengage/package-lock.json* ./
RUN npm ci --no-audit --no-fund || npm install --no-audit --no-fund
COPY apps/openengage/resources ./resources
COPY apps/openengage/vite.config.ts apps/openengage/tsconfig.json ./
RUN npm run build

FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
COPY apps ./apps
COPY sdks/server-rust ./sdks/server-rust
COPY docs/specs/02-database-schema.sql ./docs/specs/02-database-schema.sql
RUN cargo build --release -p openengage

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/target/release/openengage /usr/local/bin/openengage
COPY --from=assets /src/apps/openengage/public/build ./public/build
COPY --from=build /src/apps/openengage/resources/views ./resources/views
EXPOSE 8080
ENTRYPOINT ["openengage"]
CMD ["serve", "--port=8080", "--host=0.0.0.0"]
