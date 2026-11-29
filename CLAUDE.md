# event-driven-order-pipeline

A learning and portfolio project for Aditya: a Go + Kafka (Redpanda) order
pipeline built to never lose or double-process an order.

**Start of a session: read `docs/CONTEXT.md`** (why the project exists, the
decisions and their reasons, current state, ports, topics, gotchas). The plan is
in `docs/PLAN.md`, resources are in `docs/RESOURCES.md`, and the guardrails are in
`README.md`. When a step is finished or a decision changes, update the "Current
state" section of `docs/CONTEXT.md` and tick the box in `docs/PLAN.md`.

- Aditya writes the services himself to learn. When helping, explain and review;
  don't write whole TODO steps for him unless he asks.
- Keep scope small: no frontend, no Kubernetes, $0 to run. Stretch goals only after Weekend 3.
- Prices: `cmd/market-stream` (Alpaca live or 24/7 test feed; keys in `.env`, never
  committed) or `cmd/tick-replayer` (CSV, for repeatable chaos and load tests).
- Go 1.24. Run `make lint` and `make test` before committing. Kafka client: franz-go.
  Postgres: pgx v5.
- Don't point out linter or style warnings (error-string casing, naming, etc.) in
  reviews until Aditya brings them up. Bugs and compile errors still get flagged.
