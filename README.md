# Kite

High-throughput URL shortener with a **lossless, batched click pipeline**.
Rust · Axum · Tokio · SQLx (compile-time-checked queries) · Redis · Postgres ·
k6. Deploy target: docker-compose (a `fly.toml` template is provided for a
future Fly.io deploy — Kite is deliberately **not** on Vercel).

Read [ARCHITECTURE.md](ARCHITECTURE.md) for the design — especially the click
pipeline: redirects never write to Postgres in the request path; a background
worker batches events and `COPY`s them every `batch_size` events or
`flush_interval_ms`, whichever comes first, with a drain-everything graceful
shutdown that is proven by tests to lose zero events.

## Quick start (docker-compose)

```bash
docker compose up --build --wait
curl http://localhost:8080/health
# create a key (bootstrap key is also seeded in dev; never use it in prod)
docker compose exec kite kite bootstrap-key prod     # prints the key ONCE
KEY=...; curl -X POST http://localhost:8080/links -H "x-api-key: $KEY" \
  -H 'content-type: application/json' -d '{"target":"https://example.com"}'
# {"code":"Ab3xY9zZ","target":"https://example.com"}
curl -i http://localhost:8080/Ab3xY9zZ    # 302 -> target
```

The dashboard is served at `/` (built by the Docker image from `dashboard/`).

## API

| Route | Auth | Description |
| --- | --- | --- |
| `POST /links` | API key | Create a short link → `201 {"code","target"}`. Body: `{"target":"https://…","code":"custom-optional"}`. Target is validated (http/https, DNS-resolved, private/loopback/link-local IPs rejected — SSRF). |
| `GET /{code}` | — | `302` to the target, Redis-cached. Never blocks on Postgres; emits the click to the pipeline. |
| `GET /links/{id}/stats` | API key | Totals (24h/7d/all), per-hour buckets (48h), top-10 countries and referrers (7d). `{id}` is a link UUID or a code. |
| `WS /live/{id}` | — | Live clicks-per-second stream: `{"cps":n,"ts":"…"}` frames every second. Best-effort (lagged subscribers are skipped, never back-pressured). |
| `GET /health` | — | `{"ok":true,"rss_mb":…,"uptime_s":…,"spill_depth":…}` — non-zero `spill_depth` means the batch worker is falling behind. |

Auth: `X-API-Key: <key>` or `Authorization: Bearer <key>`. Keys are stored as
SHA-256 hashes; plaintext is shown once at creation and never logged.

## Configuration (env)

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | required | Postgres connection string. |
| `REDIS_URL` | unset | Optional. Unset → in-memory cache + limiter (single-process). Set → shared Redis cache and token buckets. |
| `KITE_BIND` | `0.0.0.0:8080` | Listen address (bound with SO_REUSEPORT). |
| `KITE_POOL_MIN` / `KITE_POOL_MAX` | `5` / `20` | SQLx pool bounds; printed at startup. |
| `KITE_BATCH_SIZE` | `1000` | COPY flush threshold (events). |
| `KITE_FLUSH_INTERVAL_MS` | `1000` | COPY flush interval. |
| `KITE_CACHE_TTL_S` | `300` | Redirect cache TTL. Unknown codes are negative-cached for 60s. |
| `KITE_RATE_CAPACITY` / `KITE_RATE_REFILL_PER_S` | `120` / `10` | Token-bucket per API key for `POST /links` (burst / refill-per-second). |
| `KITE_BOOTSTRAP_API_KEY` | unset | Dev-only: seed this key at startup. |
| `RUST_LOG` | `info` | tracing filter; logs are JSON with `request_id` per request. |

## Deployment notes

- **SO_REUSEPORT**: the listener sets it, so you can run N processes on the
  same port (e.g. one per core via `so-reuseport` in your supervisor or
  multiple compose replicas behind one host port) without a reverse proxy.
- **Keep-alive** is on by default (hyper); clients should reuse connections.
- The click pipeline applies backpressure by *spilling to memory*, never by
  blocking the redirect and never by dropping events — monitor
  `spill_depth` in `/health`.
- `clicks` has no foreign key by design (append-only hot path).

## Benchmarks

Run with `./k6/run.sh` (needs running Postgres+Redis, `k6`, cargo). Scripts
live in `k6/`, raw results in `k6/results/`. Numbers below were produced by
`./k6/run.sh` on the recorded hardware in `k6/results/hardware.txt` —
**reported as measured**, not projected. Redirect handler work per request:
cache lookup (Redis or in-memory), one MPSC `try_send`, broadcast publish,
302 — no Postgres I/O.

<!-- BENCH_RESULTS -->

## Tests

```bash
cargo test                          # unit + property (no DB needed)
DATABASE_URL=postgres://… cargo test --test integration
docker compose up --build --wait    # full-stack smoke (also run in CI)
```

- `src/pipeline.rs` — zero-event-loss tests: graceful shutdown drains channel
  + spill exactly; a stalled sink forces 80k events through the memory spill
  without blocking emitters; COPY row escaping against adversarial strings.
- `tests/integration.rs` — in-process router against real Postgres: create →
  redirect ×3 → stats aggregates (country/referrer/hour), 404 negative path,
  SSRF rejection, 429 rate limit, 401 auth, health.
- `tests/limiter_prop.rs` — proptest: 256 random schedules prove tokens stay
  in `[0, capacity]` and grants never exceed `capacity + elapsed·refill`.
- `.sqlx/` (committed offline cache) lets CI build with `SQLX_OFFLINE=true`
  without any database; the `docker-compose` CI job verifies the full stack.

## CI

GitHub Actions: fmt → clippy (`-D warnings`) → offline release build → unit +
property tests → integration (Postgres+Redis services) → docker-compose smoke
→ optional k6 bench job (artifact upload). See `.github/workflows/ci.yml`.

## Scope cuts (v0, deliberate)

- Dashboard has no auth (read-only views of codes you already know).
- Country comes from the `x-geo-country` header (CDN-provided); no GeoIP DB.
- No aggregate roll-up tables yet; stats are computed from raw clicks over a
  bounded window.
- No link deletion UI; `KvCache::del` exists for a future delete path.

## License

MIT
