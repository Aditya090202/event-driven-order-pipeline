.PHONY: up down reset topics quickwin stream stream-test replay api worker notifier psql test lint

# Alpaca keys and other settings live in .env (git-ignored); see .env.example.
-include .env
export

up:            ## start Redpanda, its console (http://localhost:8080), and Postgres
	docker compose up -d --wait redpanda console postgres

down:          ## stop the stack (data is kept)
	docker compose down

reset:         ## stop and DELETE all data, then start fresh (re-runs migrations)
	docker compose down -v && $(MAKE) up topics

topics:        ## create topics with 3 partitions each (so 3 workers can share the load)
	for t in ticks orders.placed orders.filled orders.rejected orders.dlq; do \
	  docker compose exec -T redpanda rpk topic create $$t -p 3 || true; done

quickwin:      ## the 15-minute check: publish one event and read it back
	go run ./cmd/quickwin

stream:        ## LIVE Alpaca trades -> ticks (market hours, ~9:30-16:00 ET on weekdays)
	go run ./cmd/market-stream

stream-test:   ## Alpaca's 24/7 test feed (symbol FAKEPACA): use nights and weekends
	ALPACA_FEED=test go run ./cmd/market-stream

replay:        ## offline: replay data/ticks.csv (repeatable; use for chaos and load tests)
	go run ./cmd/tick-replayer

api:
	go run ./cmd/order-api
worker:
	go run ./cmd/fill-worker
notifier:
	go run ./cmd/notifier

psql:          ## open a SQL shell on the orders database
	docker compose exec postgres psql -U orders orders

test:
	go test -race ./...

lint:
	go vet ./...
	gofmt -l . | (! grep .)
