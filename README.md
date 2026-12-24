# AegisFast LLM Gateway

[![CI](https://github.com/dnmohanty/aegisfast-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/dnmohanty/aegisfast-gateway/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/python-3.13-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688)

**AegisFast** is a multi-tenant, OpenAI-compatible LLM API gateway built with **FastAPI**, **PostgreSQL (`asyncpg`)**, and **Redis**. It sits between applications and upstream LLM providers (Groq, Gemini, or local chaos-testable mocks) to enforce sliding-window rate limits, atomic two-phase USD budget reservations, canonical exact-hash caching, distributed circuit breaking with mid-flight failover, and OpenTelemetry/Prometheus observability.

![AegisFast Terminal Demo](docs/demo.gif)

---

## Live Deployment

Hosted on **Render** (Docker Web Service + Render Key Value Redis) and **Neon** (PostgreSQL):

* **Base URL:** `https://aegisfast-gateway.onrender.com`
* **Interactive API Docs (Swagger):** [`/docs`](https://aegisfast-gateway.onrender.com/docs)
* **Readiness Check:** [`/readyz`](https://aegisfast-gateway.onrender.com/readyz)
* **Prometheus Metrics:** [`/metrics`](https://aegisfast-gateway.onrender.com/metrics)

> *Note: Free-tier Render instances spin down after 15 minutes of inactivity; the first cold request may take ~50 seconds to wake.*

---

## Architecture

```text
Client (OpenAI SDK / curl)
  │
  ▼
FastAPI Gateway (uvloop + httpx connection pool)
  ├── Auth & Key Policy Cache ───────────► Redis (60s TTL + instant revocation)
  ├── Sliding-Window RPM/TPM Limiter ────► Redis Lua
  ├── Two-Phase Budget Reserve/Settle ───► Redis Lua + background lease reaper
  ├── Canonical SHA-256 Exact Cache ─────► Redis (tenant-scoped, temperature=0)
  ├── Failover Executor & Circuit Breaker► Redis (CLOSED / OPEN / HALF_OPEN)
  │     ├── Primary Provider  (Groq / mock-primary)
  │     └── Fallback Provider (Gemini / mock-secondary)
  ├── Async Write-Behind Ledger Batcher ─► PostgreSQL (atomic UNNEST CTE, 100 rows / 50ms)
  └── Telemetry ─────────────────────────► OpenTelemetry GenAI spans + Prometheus /metrics
```

### Key Engineering Decisions

* **Two-Phase Budget Reservation (Zero Overspend Under Concurrency):** Before proxying, a Redis Lua script atomically checks `spent + reserved + worst_case_cost <= budget_cap_usd` and creates a TTL-tracked lease. On completion, the actual token cost is settled and excess reservation is refunded; on upstream failure or mid-stream abort, unused budget is released immediately. A background reaper sweeps orphaned leases.
* **Bounded Async Write-Behind Ledger Batcher:** Per-request synchronous PostgreSQL writes caused row-lock contention on `virtual_keys.spent_usd` under load. Replacing them with a bounded in-memory queue (`LedgerWriter`) that flushes up to 100 rows every 50ms via a single idempotent `UNNEST ... ON CONFLICT (request_id) DO NOTHING` CTE nearly doubled gateway throughput and cut p99 latency by over half while preserving exact accounting reconciliation.
* **Shielded Streaming & Prompt Abort:** Server-Sent Events (SSE) are streamed chunk-by-chunk with `flush_interval -1` proxy support. Client disconnects cancel upstream requests immediately while shielding final budget settlement and ledger recording from premature cancellation.
* **Distributed Circuit Breakers & Smart Retries:** Transient `429`/`5xx`/network failures retry with bounded jittered backoff within a strict request deadline, trip Redis-backed circuit breakers after configurable failure thresholds, shed load directly to healthy fallback providers while `OPEN`, and self-heal via `HALF_OPEN` probes. Non-retryable `400` errors fail fast without wasting fallback quota.

---

## Verified Benchmarks (`k6`)

Measured locally on Docker Compose (`20 VUs`, `15s`, `X-Cache: bypass`, `mock-fast` upstream, 0% error rate across all runs):

| Benchmark Scenario (`01_proxy_overhead.js`) | Throughput | Avg Latency | Median (p50) | p95 Latency | p99 Latency | Error Rate |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Direct Mock Upstream (`01A` baseline)** | `642.25 req/s` | `30.75ms` | `26.45ms` | `56.82ms` | `80.32ms` | `0.00%` |
| **Gateway — Before (Sync per-request PG write)** | `61.57 req/s` | `322.50ms` | `249.58ms` | `662.20ms` | `1.83s` | `0.00%` |
| **Gateway — After (Async write-behind batcher)** | `115.56 req/s` | `171.83ms` | `135.29ms` | `378.98ms` | `791.10ms` | `0.00%` |
| **Optimization Impact (Before → After)** | **+87.7% (~1.88x)** | **-46.7%** | **-45.8%** | **-42.8%** | **-56.8%** | — |

Additional `k6` verification suites in `benchmarks/`:
* `02_budget_integrity.js` — Concurrent burst against a strict `$0.002000` cap verifying `0` overspend and exact parity between Redis state, `virtual_keys.spent_usd`, and `SUM(usage_ledger.cost_usd)`.
* `03_mid_test_failover.js` — Live `429` chaos injection verifying seamless failover from `mock-primary` to `mock-secondary`.
* `04_stream_cancel.js` — Early SSE client disconnects verifying upstream abort propagation and saved tokens.

---

## Quickstart (Local Docker Stack)

### Prerequisites
* Docker & Docker Compose v2
* Python 3.13 + [`uv`](https://docs.astral.sh/uv/) (for running tests/lint locally)

### 1. Boot the Full Stack
```bash
cp .env.example .env
docker compose --profile full up -d --build
```

This starts PostgreSQL, Redis, two chaos-capable mock upstreams (`9001`, `9002`), the Gateway (`8000`), Prometheus (`9090`), and Grafana (`3000`, provisioned dashboard under **Dashboards → AegisFast LLM Gateway**).

### 2. Mint a Capped Sandbox Virtual Key
```bash
uv run python -m scripts.bootstrap_sandbox \
  --url http://127.0.0.1:8000 \
  --admin-key dev-master-key-change-me
```

### 3. Send a Streaming Chat Completion
```bash
export API_KEY="<your-agf_live-key>"

curl -iN http://127.0.0.1:8000/v1/chat/completions \
  -H "Authorization: Bearer ${API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "mock-fast",
    "stream": true,
    "max_tokens": 12,
    "messages": [{"role": "user", "content": "Hello from AegisFast"}]
  }'
```

---

## Development & Quality Gates

All checks run automatically in GitHub Actions (`.github/workflows/ci.yml`) against live PostgreSQL and Redis service containers:

```bash
docker compose up -d postgres redis
make check
```

`make check` enforces:
1. **`ruff check`** — linting & import hygiene
2. **`mypy --strict`** — full static type safety
3. **`pytest -v`** — 29 end-to-end integration tests covering auth cache invalidation, SSE streaming & shielded cancellation, sliding-window rate limits, two-phase budget integrity, lease reaping, canonical caching, circuit breaker transitions, OpenTelemetry spans, Prometheus metrics, and batch ledger idempotency

---

## Deployment Options

* **Render + Neon (Free Tier):** Blueprint defined in `render.yaml` using `deploy/Dockerfile.render` (single-container gateway + optional embedded mocks via `START_EMBEDDED_MOCKS=true`) with external Neon PostgreSQL and Render Key Value Redis.
* **Self-Hosted VPS / EC2:** Production Compose stack in `deploy/docker-compose.prod.yml` paired with `deploy/Caddyfile` for automatic Let's Encrypt HTTPS, Grafana reverse proxying, and unbuffered SSE streaming (`flush_interval -1`).
