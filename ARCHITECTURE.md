# Kite — Architecture

Kite is a URL shortener where **the redirect path is the product**. Everything
below is organised around one rule:

> **The redirect handler never touches Postgres.** A redirect does exactly one
> durable thing — emit a small event onto an in-process channel — and returns
> `302` immediately. Postgres writes happen exclusively in a background
> batching worker.

```
                    ┌──────────────────────────────────────────────────────┐
 GET /:code         │                                                      │
   │  cache-aside   │   redirect task                  background worker   │
   ├─ Redis get ────┼─▶ 1. resolve code (cache → singleflight → Postgres)  │
   │  (miss: SF)    │ 2. try_send(click) onto bounded MPSC  ──────────────▶│ batcher
   │  2. 302        │ 3. broadcast( click ) ──▶ WS /live/:id subscribers   │  • drains MPSC + spill
   ▼                │                                                      │  • COPY every
 302 Location       │         never blocks on Postgres ────────────────────┤    batch_size events
 target             │                                                      │    or flush_interval_ms
                    └──────────────────────────────────────────────────────┘
```

## The click pipeline (centerpiece)

**Why no writes in the request path.** A redirect that INSERTs into Postgres
costs a network round trip plus an index update inside the request; tail
latency then tracks the database, not the service. Kite's redirect handler only
`try_send`s a ~100-byte event onto a bounded `tokio::sync::mpsc` channel and
returns. The write cost is paid once per *batch* by the worker, not once per
click by the request.

**Bounded channel + memory spill — never block, never lose.** The channel is
bounded (65,536 events) so a Postgres outage cannot grow memory without limit.
If the channel is full, the handler pushes the event onto an in-memory spill
queue (a `Mutex<VecDeque>`) instead of blocking the request. The worker drains
the channel first, then the spill, so ordering is preserved and **no event is
dropped** — the trade-off is that a sustained upstream outage grows memory
until the spill's high-water mark is logged (`spill_depth` in logs, monitored
in the docs) rather than shedding load. Correctness over convenience: Kite is a
click *counter*; shedding a click would make the numbers lie.

**Batching.** The worker accumulates events and flushes when either bound is
hit first: `batch_size` events (default 1,000) or `flush_interval_ms`
(default 1,000 ms). Flushes use Postgres `COPY clicks FROM STDIN` (text
format), which is ~an order of magnitude faster than multi-row `INSERT` for
append-only data. `COPY` payload escaping (`\t`, `\n`, `\\`, `\N` for nulls)
is implemented in `pipeline::encode_copy_row` and unit-tested against
adversarial referrer/country strings.

**Failure handling.** If a `COPY` fails, the worker retries the batch once, then
falls back to per-row `INSERT`s so one malformed row cannot poison the batch;
rows that still fail are logged **with their payloads** (click rows are
non-sensitive) and counted in `events_failed`. Nothing is silently discarded.

**Graceful shutdown — zero event loss.** On SIGTERM/SIGINT the sequence is:

1. HTTP server stops accepting (axum `with_graceful_shutdown`).
2. A `Flush` control message tells the worker: drain the channel and the spill
   completely, then write one final batch, then exit.
3. `main` awaits the worker's `JoinHandle` before the process exits.

`tests/pipeline_loss.rs` proves the property end-to-end with a fake sink:
N events (including a deliberately-full channel + spill) → shutdown → the sink
contains exactly N events, none duplicated.

## Redirect read path: cache-aside + singleflight

- Redis is a **cache-aside** lookup with a TTL (default 300 s): `GET code →
  target`; on miss, Postgres is queried and the value is written back with TTL.
- A **singleflight** layer collapses concurrent misses for the same code into
  one Postgres query: in-flight lookups live in a `DashMap<code,
  Shared<OnceCell-ish future>>`. Without it, a popular code expiring under load
  becomes a thundering herd of identical `SELECT`s (cache stampede).
- Redis is optional (`REDIS_URL` unset → in-memory TTL cache, same trait).
  This keeps local development and tests dependency-free and makes Redis an
  operational choice, not a hard dependency.

## Write path: `POST /links`

API-key authenticated (`Authorization: Bearer` or `X-API-Key`). Keys are stored
as SHA-256 hex hashes (`key_hash`); the plaintext key is shown once at creation
(`kite bootstrap-key`) and never logged. Rate limiting is a token bucket per
key — capacity + refill, enforced in Redis via a small Lua script (atomic
read-modify-write) with an in-memory implementation for tests and Redis-less
deploys. Target URLs are validated at creation: absolute `http(s)`, DNS
resolution, and a private/loopback/link-local IP blocklist (SSRF); the redirect
route only ever serves stored targets, so there is no open-redirect surface
beyond what an authorized key deliberately created.

## Live clicks: `WS /live/:id`

The redirect handler also publishes each event to a `tokio::broadcast` channel.
A `/live/:id` subscriber filters for its code, aggregates events into 1-second
windows, and emits `{cps, ts}` JSON frames. Slow WS consumers are skipped (the
broadcast channel drops lagged receivers rather than back-pressuring redirects
— live view fidelity is explicitly best-effort, the counter is not).

## Stats: `GET /links/:id/stats`

Aggregates are computed from raw clicks with `date_trunc('hour')` /
`GROUP BY country` / `GROUP BY referrer` over a bounded window. Raw-row
aggregation keeps the write path schema-free; the documented scaling step (not
built) is incremental aggregate tables fed by the same worker.

## Performance posture

- SO_REUSEPORT listener: N processes can share one port for multi-core
  scale-out without a reverse proxy.
- SQLx pool bounds are set explicitly and printed at startup (documented in
  README).
- JSON structured logging with request IDs on every request/response pair
  (`x-request-id` is accepted from the edge or generated).
- Benchmarks (k6) and their hardware are published with raw results in `k6/`;
  numbers from constrained hardware are reported as measured, never projected.

## Explicit scope cuts (v0)

- Dashboard has **no auth** (it only reads stats/live for codes you know).
- No user accounts; API keys are the only authz primitive.
- Country comes from the `x-geo-country` header when present (CDN-provided);
  no bundled GeoIP database.
- No aggregate roll-up tables yet.
