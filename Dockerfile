# Multi-stage: dashboard (node) + Rust binary, then a minimal runtime image.

FROM node:22-slim AS dashboard
WORKDIR /dash
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard ./
RUN npm run build

FROM rust:1-slim AS build
WORKDIR /src
# Cache dependencies separately for fast rebuilds.
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
RUN mkdir src && echo "pub fn main() {}" > src/main.rs && cargo build --release && rm -rf src
COPY . .
# The query! macros need the committed sqlx offline cache (.sqlx/).
ENV SQLX_OFFLINE=true
RUN find src -name "*.rs" -exec touch {} + && cargo build --release --locked

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/target/release/kite /usr/local/bin/kite
COPY --from=dashboard /dash/dist /app/dashboard/dist
# non-root runtime user
RUN useradd --system --uid 10001 kite
USER kite
EXPOSE 8080
ENV KITE_BIND=0.0.0.0:8080
ENTRYPOINT ["kite"]
CMD ["serve"]
