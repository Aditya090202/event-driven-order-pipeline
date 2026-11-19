# event-driven-order-pipeline

A paper-trading order pipeline: three Go services that talk only through Kafka.
You place an order over HTTP, a worker checks buying power and fills it at the
latest **live market price from Alpaca's trade stream**, and a notifier records
the result.

The trading is the excuse. The point is a system that **never loses or
double-processes an order, even when services crash mid-stream**.

```
 client (curl/k6) ──POST /orders──► order-api ──► Postgres: orders + outbox (one transaction)
                                        │ outbox relay
 Alpaca live trades (WebSocket)
   └► market-stream ──► [ticks]          ▼      (offline: tick-replayer replays a CSV)
                            │    [orders.placed]  key = account_id
                            ▼          ▼
                  fill-worker ×3 (consumer group, idempotent, retries → [orders.dlq])
                                       ▼
                     [orders.filled] / [orders.rejected] ──► notifier ──► Postgres: ledger
                     every service exposes /metrics ──► Prometheus ──► Grafana
```

## Quick start (15 minutes)

You need **Go 1.24+**, **Docker Desktop** (or Docker Engine with Compose), and `make`.

```bash
git clone https://github.com/Aditya090202/event-driven-order-pipeline
cd event-driven-order-pipeline
make up          # Redpanda (Kafka API), Redpanda Console, Postgres
make topics      # create the 5 topics with 3 partitions each
make quickwin    # publish one event and read it back
```

`make quickwin` should end with **`round trip OK`**. Then connect live prices:

1. Create a free account at [alpaca.markets](https://alpaca.markets). In the
   **Paper Trading** dashboard, generate API keys.
2. `cp .env.example .env` and paste the key ID and secret. `.env` is git-ignored;
   never commit it.
3. Run `make stream` during market hours (about 9:30–16:00 ET, weekdays) for live
   AAPL, NVDA and SPY trades. On nights and weekends, run `make stream-test` instead:
   Alpaca's test feed sends trades for the fake symbol `FAKEPACA` around the clock.

Then:

- Open **http://localhost:8080** (Redpanda Console). Under Topics, `orders.placed`
  shows the message you sent, and `ticks` fills with live trades.
- Run `make psql`, then `select * from accounts;`. The demo accounts were seeded by
  `migrations/001_init.sql`.

That's the stack working. **Next: Weekend 1 in [docs/PLAN.md](docs/PLAN.md).**
For why the project exists and every decision behind it, see [docs/CONTEXT.md](docs/CONTEXT.md).

## What's built vs. what you build

| Part | State |
|---|---|
| `docker-compose.yml`, `migrations/001_init.sql`, `Makefile`, CI | ready |
| `internal/events`: event envelope, topic names, event types (tested) | ready |
| `cmd/quickwin`: the round-trip check | ready |
| `cmd/market-stream`: **live Alpaca trades** → `ticks`, with auth, reconnect and backoff (tested against a fake Alpaca server) | ready |
| `cmd/tick-replayer`: offline CSV → `ticks` replay, for repeatable chaos and load tests | ready |
| `cmd/order-api`: HTTP API + transactional outbox | **you: Weekend 1** (TODOs inside) |
| `cmd/fill-worker`: consumer group, fills, idempotency, retries, DLQ | **you: Weekends 1–2** |
| `cmd/notifier`: ledger writer | **you: Weekend 1** |
| Metrics, Grafana dashboard, k6 load test, Terraform | **you: Weekend 3** |

Each `TODO(W1-3)`-style comment names its weekend and step in the plan.

## Guardrails

These keep the scope small enough to finish:
- **$0 to run.** Everything is local. Prices come from Alpaca's free plan.
- **No frontend.** Grafana is the UI; curl and k6 are the client.
- **No Kubernetes.** Exactly 3 services plus the replayer.
- **Every weekend ends shippable:** tests pass, the README is updated, and there's a short demo GIF. If time runs short, cut stretch goals, not the definition of done.
- **After Weekend 3, stop** and put it on your resume.

## Price sources: when to use which

| Command | Source | Use it for |
|---|---|---|
| `make stream` | Alpaca live IEX trades | Building and demos during market hours: real prices, like a real broker |
| `make stream-test` | Alpaca test feed (`FAKEPACA`, 24/7) | Building on nights and weekends |
| `make replay` | `data/ticks.csv` | The chaos test and load test (W2-6, W3-3): the same prices every run, so results are comparable and don't depend on the market being open |

Your order-api accepts any symbol the price source sends. On the test feed, place
orders for `FAKEPACA`.

## Learn as you go

[docs/RESOURCES.md](docs/RESOURCES.md) lists the docs and articles for each step:
franz-go, pgx, the outbox pattern, idempotent consumers, DLQs, Prometheus, k6, and
Terraform.

## Results (fill in as you go)

- Sustained throughput: `[N] orders/s` on `[laptop]`
- p95 order → fill latency: `[N] ms`
- Chaos runs (kill workers mid-stream): `[N]` runs, 0 lost, 0 duplicated
- Grafana dashboard: `docs/img/dashboard.png`
