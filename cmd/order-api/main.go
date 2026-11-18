// order-api accepts orders over HTTP and publishes them through a transactional
// outbox. YOU build this in Weekend 1 (docs/PLAN.md). The skeleton below runs and
// answers /healthz; the TODOs are the steps.
//
//	go run ./cmd/order-api        # listens on :8081
package main

import (
	"log"
	"net/http"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	// TODO(W1-1) POST /orders {account_id, symbol, side, qty}
	//   - validate the body; 400 on bad input
	//   - in ONE Postgres transaction (pgx: pool.BeginTx):
	//       INSERT INTO orders (...)
	//       INSERT INTO outbox (event_id, topic, key, payload)   -- topic orders.placed, key account_id
	//   - return 202 with the order ID
	//   Why one transaction: if the API crashes between "save order" and "publish
	//   event", the outbox row still exists and gets published later. No lost orders.
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not built yet: see TODO(W1-1)", http.StatusNotImplemented)
	})

	// TODO(W1-2) GET /orders/{id}: return the order row (status placed/filled/rejected).

	// TODO(W1-3) outbox relay goroutine: every 200ms
	//   SELECT ... FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
	//   produce each row (Key = row.key), then UPDATE outbox SET sent_at = now().
	//   Question to answer in your README: what happens if the relay crashes after
	//   producing but before marking sent? (Answer: a duplicate. Weekend 2 handles it.)

	// TODO(W3) expose Prometheus metrics on :2112/metrics (promhttp.Handler()).

	addr := config.Env("ORDER_API_ADDR", ":8081")
	log.Printf("order-api listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
