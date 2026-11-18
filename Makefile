.PHONY: up down reset topics quickwin replay api worker notifier psql test lint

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

replay:        ## stream data/ticks.csv into the ticks topic (SPEED=5 for faster)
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
