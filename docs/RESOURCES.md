# Resources, by step

Read only what the current step needs.

## Go and the Kafka client
- **franz-go** (the Kafka client used here): https://github.com/twmb/franz-go. Its
  `examples/` folder has producer, consumer-group, and manual-commit examples
  (`examples/group_consuming`), which you need for W1-5.
- franz-go API docs: https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo
- Kafka with Go, part 1 (async systems, first publisher/subscriber):
  https://dev.to/sadhakbj/kafka-with-go-part-1-understanding-async-systems-distributed-architecture-and-your-first-kafka-2al4
- Event-driven system in Go using Kafka:
  https://dev.to/yash_ammanavar_/building-an-event-driven-system-in-go-using-kafka-3p1h

## Alpaca market data (live prices)
- Streaming docs (connect, auth, subscribe, message types):
  https://docs.alpaca.markets/docs/streaming-market-data
- About the Market Data API (plans, IEX vs. SIP, limits):
  https://docs.alpaca.markets/docs/about-market-data-api
- Reading `internal/alpaca/alpaca.go` is worth 15 minutes. It's a compact example
  of a WebSocket client with a handshake, a read loop, and reconnects with
  exponential backoff, which is the same pattern your Kafka consumers use.
- Free plan notes: IEX is only a small share of US volume, so prices are real but
  trades are sparser than the full market. One stream connection per account.

## Redpanda (local Kafka)
- Docker quickstart: https://docs.redpanda.com/current/get-started/quick-start/
- `rpk` cheat sheet. Run these inside the container with `docker compose exec redpanda rpk …`:
  - `rpk topic list`
  - `rpk topic consume orders.placed`
  - `rpk group describe fill-worker` shows **consumer lag**

## Postgres from Go
- pgx v5: https://github.com/jackc/pgx. Use `pgxpool` for the connection pool, and
  `pool.BeginTx` for W1-1 and W2-1.
- `FOR UPDATE SKIP LOCKED` (the outbox relay, W1-3): https://www.postgresql.org/docs/16/sql-select.html#SQL-FOR-UPDATE-SHARE

## Patterns (Weekends 1–2)
- Transactional outbox in Go: https://toolsku.com/en/blog/go-event-driven-outbox-pattern-2026/
- Fault-tolerant Kafka pipelines in Go: reprocessing and dead-letter queues:
  https://dev.to/umohsg/building-fault-tolerant-event-driven-kafka-pipelines-in-go-reliable-reprocessing-dead-letter-333l
- Keys, not partitions, decide ordering (Conduktor blog): https://www.conduktor.io/blog
- Talk: *Building Resilient Event-Driven Architectures with Go and Kafka* (GoLab, Nov 2026):
  https://golab.io/talks/building-resilient-event-driven-architectures-eda-with-go-and-kafka
- Book, optional: *Designing Data-Intensive Applications*, ch. 11 (stream processing).

## Observability and load (Weekend 3)
- Prometheus Go client: https://github.com/prometheus/client_golang (`promauto`, `promhttp`)
- Grafana dashboards: https://grafana.com/docs/grafana/latest/dashboards/
- k6 load testing: https://grafana.com/docs/k6/latest/
- Terraform Docker provider: https://registry.terraform.io/providers/kreuzwerker/docker/latest/docs

## Going further (stretch)
- Build Your Own NATS (coding challenge): https://codingchallenges.fyi/challenges/challenge-nats
- Temporal Go SDK: https://docs.temporal.io/develop/go
