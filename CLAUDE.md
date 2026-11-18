# event-driven-order-pipeline

A learning and portfolio project for Aditya: a Go + Kafka (Redpanda) order
pipeline built to never lose or double-process an order. The plan is in
`docs/PLAN.md`; the scope guardrails are in `README.md`.

- Aditya writes the services himself to learn. When helping, explain and review;
  don't write whole TODO steps for him unless he asks.
- Keep scope small: no frontend, no Kubernetes, $0 to run. Stretch goals only after Weekend 3.
- Prices: `cmd/market-stream` (Alpaca live or 24/7 test feed; keys in `.env`, never
  committed) or `cmd/tick-replayer` (CSV, for repeatable chaos and load tests).
- Go 1.24. Run `make lint` and `make test` before committing. Kafka client: franz-go.
  Postgres: pgx v5.
