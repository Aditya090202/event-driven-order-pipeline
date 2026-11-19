# Project context

Everything a new session (or a future you) needs to pick this project up without
the conversation that started it. Last updated 2026-11-19, at commit `e1e7431`.

For **what to build next**, see [PLAN.md](PLAN.md). For **where to learn each
step**, see [RESOURCES.md](RESOURCES.md). This file covers the background: why
the project exists, what was decided and why, and what state it's in.

## 1. Why this project exists

**Who:** Aditya Mathur, early-career software engineer (B.S. CS, University at
Buffalo, May 2025).
- About a year as a Software Engineer at The Doctors Company: Python, FastAPI,
  React, REST APIs, Azure DevOps CI/CD.
- Before that, a Software Engineer intern at HP: Python automation for SQL workflows.
- Based in Boston; targeting backend and distributed-systems roles in Boston and NYC.
  His Notion "AI engineering roadmap" (Nov 16, 2026) says to focus on backend and
  distributed systems, with AI engineering as a second track.

**The gap it closes:** his job-search automation (repo
`Aditya090202/job-search-automation`, "job-autopilot") scored 193 matching job
postings from Nov 10–17, 2026. The skills postings asked for that his resume
lacks, among those he wants to pursue:

| Skill | Postings | Listed as required |
|---|---|---|
| Kafka (incl. "Apache Kafka") | 13 | 3 |
| RabbitMQ | 9 | 1 (inflated by one recruiter's near-identical posts) |
| Go | 8 | 6 |
| Distributed systems | 8 | 6 |
| Terraform | 5 | 3 |
| Grafana | 4 | 2 |

This project covers all of these except RabbitMQ, which is a stretch goal. His
resume summary already says he's "eager to grow into event-driven systems"; this
project turns that into evidence.

**Why it was chosen over other ideas:** it was picked over an AI-agent eval
harness, a Temporal durable-agents project, and an LLM-inference benchmark,
because it hits the most *required* gaps and matches his stated direction. It
merges three ideas from his Notion "Weekly Project Ideas" database:
- **Real-Time Market Streaming:** the finance theme, Kafka producers and consumers,
  DLQ, Grafana, replay mode.
- **Distributed Task Queue in Go:** worker pools and graceful shutdown.
- **Build Your Own NATS Message Broker:** a stretch goal.

**Lesson from his own notes:** all 19 projects in that Notion database are still
"Not Started". His market-streaming requirements page says past projects stalled
because the scope grew and they cost money and time. **Tight scope and a fixed
finish line are the point**, not a side constraint.

## 2. What it is

A paper-trading order pipeline: three Go services that talk only through Kafka.

1. **order-api** takes `POST /orders` and saves the order plus an outbox row in one
   Postgres transaction. A relay publishes outbox rows to `orders.placed`.
2. **fill-worker** (consumer group, 3 copies) checks buying power, fills at the
   latest trade price from `ticks`, and publishes `orders.filled` or `orders.rejected`.
3. **notifier** writes the `ledger`.
4. **Prices:** `market-stream` publishes live Alpaca trades to `ticks`;
   `tick-replayer` replays a CSV for repeatable tests.

**The guarantee it must prove:** every order is processed exactly once. It is
never lost and never filled twice, even when services crash mid-stream. The
three failure modes and their fixes are the core of the project:

| Failure | Fix | Plan step |
|---|---|---|
| API saves the order, then crashes before publishing | Transactional outbox | W1-1, W1-3 |
| Kafka redelivers (at-least-once), so the order is filled twice | Idempotent consumers (`processed_events`, same transaction as the side effect); commit offsets *after* the work | W1-5, W2-1 |
| One account's orders processed out of order | Partition key = `account_id` | W2-5 |

The proof is the chaos test (W2-6): 10,000 orders while killing workers at
random, then SQL checks that every order has exactly one outcome.

## 3. Decisions made (and why)

| Decision | Why |
|---|---|
| **Go** | Required in 6 of 8 postings that ask for it; good concurrency story |
| **Redpanda** instead of Apache Kafka | Speaks the Kafka API in one light container; every Kafka client works with it |
| **franz-go** (`github.com/twmb/franz-go`) Kafka client | Pure Go, actively maintained, good consumer-group and manual-commit support |
| **pgx v5** for Postgres | The standard Go Postgres driver. *Not yet in go.mod: add it in W1-1* |
| **coder/websocket** for Alpaca | Small, context-aware WebSocket library (successor to nhooyr/websocket) |
| **Live prices from Alpaca** (free plan, IEX feed) | Aditya's call: real prices make it look like an actual broker |
| **Alpaca test feed** (`/v2/test`, symbol `FAKEPACA`, 24/7) | The market is closed on nights and weekends, when he builds |
| **CSV replay kept** for chaos and load tests | Live prices change every run, so results wouldn't be comparable; the CSV is a synthetic random walk |
| **No frontend.** Grafana is the UI; curl and k6 are the client | Scope; he prefers backend over frontend |
| **No Kubernetes**, exactly 3 services plus price sources | Scope |
| **$0 to run.** All local in Docker Compose; Terraform uses the Docker provider | His past projects stalled on cost |
| **Three weekends, then stop** | A fixed finish line; ship to the resume, then apply |
| **He writes the services himself** | Learning plus interview ownership. Assistants explain and review, and don't write TODO steps unless asked (see CLAUDE.md) |
| **Private GitHub repo** for now | Make it public once Weekend 1 works, for the portfolio |

## 4. Current state

**Built and committed:**
- `docker-compose.yml`: Redpanda v24.2.7, Redpanda Console v2.7.2, Postgres 16.
  Prometheus v2.54.1 and Grafana 11.2.0 sit behind the `obs` profile.
- `migrations/001_init.sql`: `accounts` (3 demo accounts), `orders`, `outbox`,
  `processed_events`, `ledger`.
- `internal/events`: the envelope with a unique `event_id`, topic names, and event
  types (tested).
- `internal/config`: environment-variable helpers with local defaults.
- `internal/alpaca`: the Alpaca WebSocket client (connect, auth, subscribe to
  trades, read loop), reconnecting with backoff from 1s doubling to 30s, and
  stopping on auth errors. It's tested against a fake server speaking the
  documented protocol.
- `cmd/quickwin`: publishes one event and reads it back (`round trip OK`).
- `cmd/market-stream`: live trades → `ticks`.
- `cmd/tick-replayer`: CSV → `ticks`.
- `cmd/order-api`, `cmd/fill-worker`, `cmd/notifier`: **stubs** that start and wait,
  with `TODO(W1-n)` and `TODO(W2-n)` comments describing each step.
- Makefile, CI (build, vet, gofmt, `go test -race`), `.env.example`, README, PLAN,
  RESOURCES.

**Verified:** `go build`, `go vet`, gofmt and `go test -race ./...` pass (the
Alpaca tests ran 10 times, all passing). `docker compose config` is valid.

**Not yet verified:**
- The Docker stack has not been started (the sandbox it was built in had no
  Docker daemon). **The first job is to run `make up && make topics && make quickwin`.**
- `market-stream` has not connected to Alpaca's real servers (the sandbox
  couldn't reach them). Next is `make stream-test` with real keys.

**Next step:** PLAN.md W1-0 and W1-0b (verify the stack and Alpaca), then W1-1
in `cmd/order-api/main.go`.

## 5. Reference

**Ports:**

| Port | Service |
|---|---|
| 19092 | Kafka API (from your laptop) |
| 9092 | Kafka API (inside Docker) |
| 8080 | Redpanda Console |
| 5432 | Postgres (`orders`/`orders`, db `orders`) |
| 8081 | order-api |
| 2112, 2113, 2114 | `/metrics` for order-api, fill-worker, notifier (W3) |
| 9090 | Prometheus |
| 3000 | Grafana |

**Topics** (`make topics` creates each with 3 partitions):

| Topic | Key | Producer → consumer |
|---|---|---|
| `ticks` | symbol | market-stream or tick-replayer → fill-worker (latest-price map) |
| `orders.placed` | account_id | order-api outbox relay → fill-worker |
| `orders.filled`, `orders.rejected` | account_id | fill-worker → notifier |
| `orders.dlq` | account_id | fill-worker after 3 failed tries → `dlq-replay` CLI (W2-3) |

**Event envelope:** `{event_id (uuid), type, occurred_at, data}`. Types are
`order.placed`, `order.filled`, `order.rejected` and `tick`. See
`internal/events/events.go`.

**Environment:** `.env` is git-ignored and loaded by the Makefile.
- `ALPACA_API_KEY_ID`, `ALPACA_API_SECRET_KEY`
- Optional: `ALPACA_FEED` (`iex` or `test`), `ALPACA_SYMBOLS`, `KAFKA_BROKERS`,
  `DATABASE_URL`, `ORDER_API_ADDR`, `TICKS_FILE`, `SPEED`

**Make targets:**
- `up`, `down`, `reset` (deletes data), `topics`
- `quickwin`, `stream`, `stream-test`, `replay`
- `api`, `worker`, `notifier`, `psql`
- `test`, `lint`

## 6. Gotchas

- **Alpaca free plan:** one stream connection per account (a second
  `market-stream` gets rejected). IEX is a small share of US volume, so trades
  are sparse. Live trades only arrive in market hours (about 9:30–16:00 ET,
  weekdays); use `make stream-test` and `FAKEPACA` otherwise.
- **Commit Kafka offsets after the database work, never before.**
  `DisableAutoCommit()` and `CommitRecords` are in the fill-worker TODOs.
- The outbox relay can publish a row and crash before marking it sent. That
  causes a duplicate, and it's expected: idempotent consumers (W2-1) absorb it.
  Explaining this is a good interview answer.
- `docker compose down -v` deletes the Postgres volume. Migrations only run on a
  fresh volume, so use `make reset` after changing `001_init.sql`.
- Prometheus reaches the Go services on your laptop through
  `host.docker.internal`. Compose maps it for Linux too.
- Never commit `.env` or keys.

## 7. When it's done (back in job-autopilot)

In `Aditya090202/job-search-automation`:
1. Add a project entry with real bullets, using only measured numbers (orders/s,
   p95, chaos runs), to `data/master_resume.yaml`. Every number in a bullet must
   also be in its `metrics`.
2. Add Go, Kafka, Terraform and Grafana to `data/skills_inventory.yaml`, citing
   those bullet IDs, at level `project`.
3. Run `uv run jobpilot rescore`. Postings asking for these skills then score
   higher, and tailored resumes may claim them; the honesty checks enforce that
   only evidenced skills appear.

## 8. Links

- Repo: https://github.com/Aditya090202/event-driven-order-pipeline (private)
- Notion project page: "Event-Driven Order Pipeline in Go (Kafka)" in Weekly
  Project Ideas, https://app.notion.com/p/41cb34401e2c8179b5b4d967d9910b00
- Notion source ideas: Real-Time Market Streaming (CAREER page), Distributed Task
  Queue in Go, Build Your Own NATS Message Broker in Go
