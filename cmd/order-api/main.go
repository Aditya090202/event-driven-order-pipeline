// order-api accepts orders over HTTP and publishes them through a transactional
// outbox. YOU build this in Weekend 1 (docs/PLAN.md). The skeleton below runs and
// answers /healthz; the TODOs are the steps.
//
//	go run ./cmd/order-api        # listens on :8081
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"time"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Order struct {
	AccountID string `json:"account_id"`
	Symbol    string `json:"symbol"`
	Side      string `json:"side"`
	Quantity  int    `json:"qty"`
}

type OrderResponse struct {
	OrderId   uuid.UUID `json:"id"`
	AccountID string    `json:"account_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"`
	Quantity  int       `json:"qty"`
	Status    string    `json:"status"`
	FillPrice *float64  `json:"fill_price"`
	Reason    *string   `json:"reason"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
type outboxRow struct {
	id      int64
	topic   string
	key     string
	payload []byte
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
	//creating a simple connection pool in main using pgxpool
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn_pool, err := pgxpool.New(ctx, config.DatabaseURL())
	if err != nil {
		log.Fatal(err)
		return
	}
	defer conn_pool.Close()
	mux := newMux(conn_pool)

	// TODO(W1-3) outbox relay goroutine: every 200ms
	//   SELECT ... FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
	//   produce each row (Key = row.key), then UPDATE outbox SET sent_at = now().
	//   Question to answer in your README: what happens if the relay crashes after
	//   producing but before marking sent? (Answer: a duplicate. Weekend 2 handles it.)

	//create a new client with kgo
	producer, err := kgo.NewClient(kgo.SeedBrokers(config.Brokers()), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
		return
	}
	defer producer.Close()
	// TODO(W1-3) Step 4: launch 200ms ticker goroutine calling relayOnce(ctx, conn_pool, producer)
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := relayOnce(ctx, conn_pool, producer); err != nil {
					log.Printf("outbox relay: %v", err)
				}
			}

		}
	}()
	// TODO(W3) expose Prometheus metrics on :2112/metrics (promhttp.Handler()).

	addr := config.Env("ORDER_API_ADDR", ":8081")
	log.Printf("order-api listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func relayOnce(ctx context.Context, conn_pool *pgxpool.Pool, producer *kgo.Client) error {
	outbox_query := `
		SELECT id, topic, key, payload
		FROM outbox
		WHERE sent_at IS NULL
		ORDER BY id
		LIMIT 100
		FOR UPDATE SKIP LOCKED
	`
	tx, err := conn_pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())

	rows, err := tx.Query(ctx, outbox_query)
	if err != nil {
		return err
	}

	var batch []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.id, &r.topic, &r.key, &r.payload); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	if len(batch) == 0 {
		return nil
	}

	for _, r := range batch {
		record := &kgo.Record{
			Topic: r.topic,
			Key:   []byte(r.key),
			Value: r.payload,
		}
		// TODO(W1-3) Step 3.2: publish record synchronously with producer.ProduceSync(ctx, record).FirstErr()
		if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
			return err
		}
		// TODO(W1-3) Step 3.3: mark row sent on tx: UPDATE outbox SET sent_at = now() WHERE id = $1
		_, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = now() WHERE id = $1`, r.id)
		if err != nil {
			return err
		}
	}

	// TODO(W1-3) Step 3.4: return tx.Commit(ctx)
	return tx.Commit(ctx)
}

// newMux registers the HTTP routes. Tests use it to exercise the handlers
// without starting a real server.
func newMux(connection_pool *pgxpool.Pool) *http.ServeMux {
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
		trans, err := connection_pool.Begin(r.Context())

		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer trans.Rollback(context.Background())
		//create the SQL query to store the data in orders and outbox
		orders_query := `
		INSERT INTO orders (id, account_id, symbol, side, qty) VALUES ($1, $2, $3, $4, $5)
		`
		orderId := uuid.New()
		_, err = trans.Exec(r.Context(), orders_query, orderId, incomingOrder.AccountID, incomingOrder.Symbol, incomingOrder.Side, incomingOrder.Quantity)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				http.Error(w, "unknown account_id", http.StatusBadRequest)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		order_outbox := events.OrderPlaced{OrderID: orderId, AccountID: incomingOrder.AccountID, Symbol: incomingOrder.Symbol, Side: incomingOrder.Side, Qty: incomingOrder.Quantity}
		env, err := events.New(events.TypeOrderPlaced, order_outbox)
		if err != nil {
			http.Error(w, "could not create envelope for outbox transaction"+err.Error(), http.StatusBadRequest)
			return
		}
		outbox_query := `
		INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)
		`
		payload, err := json.Marshal(env)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, err = trans.Exec(r.Context(), outbox_query, env.EventID, events.TopicOrdersPlaced, incomingOrder.AccountID, payload)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		err = trans.Commit(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]uuid.UUID{
			"order_id": orderId,
		})
	})

	// TODO(W1-2) GET /orders/{id}: return the order row (status placed/filled/rejected).
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		// extract the id from the request pointer (pathValue)
		orderId := r.PathValue("id")
		//parse the UUID before sending a request to the DB
		parsedId, err := uuid.Parse(orderId)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// query the orders table for the extracted id
		var statusReturned OrderResponse
		err = connection_pool.QueryRow(
			r.Context(),
			`SELECT id, account_id, symbol, side, qty, status, fill_price::float8, reason, created_at, updated_at FROM orders WHERE id = $1`,
			parsedId,
		).Scan(
			&statusReturned.OrderId,
			&statusReturned.AccountID,
			&statusReturned.Symbol,
			&statusReturned.Side,
			&statusReturned.Quantity,
			&statusReturned.Status,
			&statusReturned.FillPrice,
			&statusReturned.Reason,
			&statusReturned.CreatedAt,
			&statusReturned.UpdatedAt,
		)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				http.Error(w, "order not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(statusReturned)

	})

	return mux
}
