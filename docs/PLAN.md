# Plan: three weekends, then stop

Tick the boxes as you go. Each weekend has a **done when** line: don't start the
next weekend until it's true.

## Weekend 1: the happy path, end to end (8–10 h)

- [x] **W1-0** `make up && make topics && make quickwin` prints `round trip OK`
- [x] **W1-0b** Alpaca keys in `.env`; `make stream-test` logs `trade FAKEPACA …` and `ticks` fills in Redpanda Console
- [ ] **W1-1** order-api `POST /orders`: one transaction inserts into `orders` **and** `outbox`; returns 202 + order ID
  - pgx pool: `pgxpool.New(ctx, config.DatabaseURL())`, then `pool.BeginTx` … `tx.Commit`
- [ ] **W1-2** `GET /orders/{id}` returns the order with its status
- [ ] **W1-3** Outbox relay goroutine: `SELECT … WHERE sent_at IS NULL … FOR UPDATE SKIP LOCKED`, produce, mark sent
- [ ] **W1-4** fill-worker keeps the latest price per symbol from `ticks`. Run `make stream`, or `make stream-test` outside market hours. Reject orders for a symbol with no price yet (`no price for symbol`). A real broker can't fill without a quote either
- [ ] **W1-5** fill-worker consumes `orders.placed` as consumer group `fill-worker`; fills or rejects on buying power; publishes the result; **commits after the work**
- [ ] **W1-6** notifier writes `ledger` rows from `orders.filled` / `orders.rejected`
- [ ] README: replace the diagram if yours differs; record a 30-second GIF of curl → filled order

**Done when:** `curl -X POST localhost:8081/orders -d '{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":2}'`
ends with a `filled` order in Postgres and a `ledger` row.

## Weekend 2: impossible to lose or duplicate an order (8–10 h)

- [ ] **W2-1** Idempotent consumers: insert into `processed_events` in the same transaction as the side effect; skip on conflict
- [ ] **W2-2** Retries with backoff (100 ms, 400 ms, 1.6 s), then publish to `orders.dlq` with `error` and `attempts` headers
- [ ] **W2-3** `cmd/dlq-replay`: small CLI that re-publishes DLQ messages to `orders.placed`
- [ ] **W2-4** Run 3 fill-workers (`make worker` in 3 terminals); watch partitions rebalance in Redpanda Console when one stops
- [ ] **W2-5** Ordering: write two sentences in the README on why keying by `account_id` keeps one account's orders in order, and why the partition count doesn't
- [ ] **W2-6** `scripts/chaos.sh` (run with `make replay` as the price source, so every run sees the same prices): send 10,000 orders, kill and restart workers at random, then run this check:
  ```sql
  -- every order has exactly one outcome, and no ledger duplicates
  select count(*) from orders where status = 'placed';                -- expect 0 once drained
  select order_id, count(*) from ledger group by 1 having count(*) > 1; -- expect no rows
  ```

**Done when:** the chaos script passes 3 runs in a row, and the README explains outbox, idempotency, keys, and the DLQ.

## Weekend 3: observability, load, Terraform, write-up (8–10 h)

- [ ] **W3-1** `promhttp` `/metrics` on each service (ports 2112–2114): processed total by outcome, processing-time histogram, retries, DLQ count
- [ ] **W3-2** `docker compose --profile obs up -d`; build a Grafana dashboard (throughput, p95, consumer lag, DLQ); export the JSON to `deploy/grafana-dashboard.json`
- [ ] **W3-3** `scripts/load.js` (k6), with `make replay` running: ramp to your max; record sustained orders/s and p95 in the README
- [ ] **W3-4** `terraform/`: Docker-provider module that brings up the stack (`terraform apply`); note that it could target a small VM
- [ ] **W3-5** README post-mortem: what broke, what you changed, what you'd do at 100× load

**Done when:** the dashboard screenshot and load numbers are in the README. **Stop. Apply.**

## After it's done (in job-autopilot)

1. Add real bullets with your measured numbers to `data/master_resume.yaml` (as a new project).
2. Add Go, Kafka, Terraform, and Grafana to `data/skills_inventory.yaml`, citing those bullets.
3. Run `uv run jobpilot rescore`.



## Stretch (only after Weekend 3)

- Replace Redpanda with your own NATS-protocol broker (your Notion NATS idea).
- Multi-step orders as a Temporal saga.
- A RabbitMQ consumer for notifications, to compare the two brokers.

