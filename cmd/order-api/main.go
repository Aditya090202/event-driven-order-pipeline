// order-api accepts orders over HTTP and publishes them through a transactional
// outbox. YOU build this in Weekend 1 (docs/PLAN.md). The skeleton below runs and
// answers /healthz; the TODOs are the steps.
//
//	go run ./cmd/order-api        # listens on :8081
package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
)

type Order struct {
	AccountID string `json:"account_id"`
	Symbol    string `json:"symbol"`
	Side      string `json:"side"`
	Quantity  int    `json:"qty"`
}

func (o Order) Validate() error {
	if o.AccountID == "" {
		return errors.New("Account ID is required.")
	}
	if o.Side != "buy" && o.Side != "sell" {
		return errors.New("Side is suppossed to be either buy or sell.")
	}
	if o.Quantity <= 0 {
		return errors.New("Quantity can't be zero or negative.")
	}
	if o.Symbol == "" {
		return errors.New("Symbol is required.")
	}
	return nil
}

func main() {
	mux := newMux()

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

// newMux registers the HTTP routes. Tests use it to exercise the handlers
// without starting a real server.
func newMux() *http.ServeMux {
	//Created the http multiplexer which handles which patterns require which handler functions
	mux := http.NewServeMux()
	// Our first handler function initialized on the multiplexer
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("200 ok"))
	})

	// TODO(W1-1) POST /orders {account_id, symbol, side, qty}
	//   - validate the body; 400 on bad input
	//   - in ONE Postgres transaction (pgx: pool.BeginTx):
	//       INSERT INTO orders (...)
	//       INSERT INTO outbox (event_id, topic, key, payload)   -- topic orders.placed, key account_id
	//   - return 202 with the order ID
	//   Why one transaction: if the API crashes between "save order" and "publish
	//   event", the outbox row still exists and gets published later. No lost orders.
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		//validate the body of this request
		var incomingOrder Order
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		// removes any unknonwn fields that were not defined in the order type, any typos in spelling and more
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		err := dec.Decode(&incomingOrder)
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "reqeust body is bigger than 1MB", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		err = incomingOrder.Validate()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Creating a single transaction that updates the orders and outbox tables so that there are no lost orders if the API crashes in the middle sending a request to the DB

		http.Error(w, "not built yet: see TODO(W1-1)", http.StatusNotImplemented)
	})

	// TODO(W1-2) GET /orders/{id}: return the order row (status placed/filled/rejected).

	return mux
}
