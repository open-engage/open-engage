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
COPY --from=build /src/target/release/openengage /usr/local/bin/openengage
EXPOSE 8080
ENTRYPOINT ["openengage"]
CMD ["serve"]
