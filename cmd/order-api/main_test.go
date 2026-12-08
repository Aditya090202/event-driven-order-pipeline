package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOrderValidate(t *testing.T) {
	valid := Order{AccountID: "acct-1", Symbol: "AAPL", Side: "buy", Quantity: 2}

	tests := []struct {
		name    string
		edit    func(o *Order)
		wantErr bool
	}{
		{"valid buy", func(o *Order) { o.Side = "buy" }, false},
		{"valid sell", func(o *Order) { o.Side = "sell" }, false},
		{"missing account_id", func(o *Order) { o.AccountID = "" }, true},
		{"missing symbol", func(o *Order) { o.Symbol = "" }, true},
		{"empty side", func(o *Order) { o.Side = "" }, true},
		{"unknown side", func(o *Order) { o.Side = "hold" }, true},
		{"side is case sensitive", func(o *Order) { o.Side = "Buy" }, true},
		{"zero qty", func(o *Order) { o.Quantity = 0 }, true},
		{"negative qty", func(o *Order) { o.Quantity = -3 }, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			o := valid
			tc.edit(&o)
			err := o.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestPostOrdersValidation(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"bad side", `{"account_id":"acct-1","symbol":"AAPL","side":"hold","qty":2}`, http.StatusBadRequest},
		{"missing account_id", `{"symbol":"AAPL","side":"buy","qty":2}`, http.StatusBadRequest},
		{"missing symbol", `{"account_id":"acct-1","side":"buy","qty":2}`, http.StatusBadRequest},
		{"zero qty", `{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":0}`, http.StatusBadRequest},
		{"qty wrong type", `{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":"two"}`, http.StatusBadRequest},
		{"unknown field", `{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":2,"limitprice":5}`, http.StatusBadRequest},
		{"broken JSON", `{"account_id":`, http.StatusBadRequest},
		{"empty body", ``, http.StatusBadRequest},
		{"body over 1MB", `{"account_id":"` + strings.Repeat("a", 1<<20) + `"}`, http.StatusRequestEntityTooLarge},
	}

	// Passing nil proves validation rejects bad input before ever touching Postgres.
	mux := newMux(nil)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body: %q", rec.Code, tc.wantStatus, truncate(rec.Body.String(), 200))
			}
		})
	}
}

func TestPostOrdersDBUnreachable(t *testing.T) {
	ctx := context.Background()
	deadPool, err := pgxpool.New(ctx, "postgres://orders:orders@127.0.0.1:1/orders?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer deadPool.Close()

	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":2}`))
	rec := httptest.NewRecorder()

	newMux(deadPool).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 when Postgres is down; body: %q", rec.Code, truncate(rec.Body.String(), 200))
	}
}

func TestPostOrdersTransaction(t *testing.T) {
	pool := testPool(t)
	mux := newMux(pool)

	t.Run("valid order writes orders and outbox atomically", func(t *testing.T) {
		body := `{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":2}`
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
		rec := httptest.NewRecorder()

		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want %d (202 Accepted); body: %q", rec.Code, http.StatusAccepted, truncate(rec.Body.String(), 200))
		}

		orderID := parseOrderIDResponse(t, rec.Body.Bytes())
		t.Cleanup(func() {
			ctx := context.Background()
			_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE payload->'data'->>'order_id' = $1`, orderID.String())
			_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE id = $1`, orderID)
		})

		ctx := context.Background()

		// 1. Verify the orders row exists with defaults applied and nullable fields unset.
		var (
			accountID, symbol, side, status string
			qty                             int
			fillPrice                       *float64
			reason                          *string
		)
		err := pool.QueryRow(ctx,
			`SELECT account_id, symbol, side, qty, status, fill_price::float8, reason FROM orders WHERE id = $1`,
			orderID,
		).Scan(&accountID, &symbol, &side, &qty, &status, &fillPrice, &reason)
		if err != nil {
			t.Fatalf("query orders row for %s: %v", orderID, err)
		}
		if accountID != "acct-1" || symbol != "AAPL" || side != "buy" || qty != 2 || status != "placed" {
			t.Fatalf("orders row = (%s, %s, %s, %d, %s), want (acct-1, AAPL, buy, 2, placed)", accountID, symbol, side, qty, status)
		}
		if fillPrice != nil || reason != nil {
			t.Fatalf("expected fill_price and reason to be NULL on new order, got fill_price=%v reason=%v", fillPrice, reason)
		}

		// 2. Verify the matching outbox row exists, is unsent, and carries a full Envelope.
		var (
			eventID uuid.UUID
			topic   string
			key     string
			payload []byte
			sentAt  *time.Time
		)
		err = pool.QueryRow(ctx,
			`SELECT event_id, topic, key, payload, sent_at FROM outbox WHERE payload->'data'->>'order_id' = $1`,
			orderID.String(),
		).Scan(&eventID, &topic, &key, &payload, &sentAt)
		if err != nil {
			t.Fatalf("query outbox row for order %s: %v", orderID, err)
		}
		if topic != events.TopicOrdersPlaced {
			t.Fatalf("outbox.topic = %q, want %q", topic, events.TopicOrdersPlaced)
		}
		if key != "acct-1" {
			t.Fatalf("outbox.key = %q, want %q", key, "acct-1")
		}
		if sentAt != nil {
			t.Fatalf("outbox.sent_at = %v, want NULL before relay runs", sentAt)
		}
		if eventID == orderID {
			t.Fatalf("outbox.event_id (%s) must be distinct from order_id (%s)", eventID, orderID)
		}

		var env events.Envelope
		if err := json.Unmarshal(payload, &env); err != nil {
			t.Fatalf("unmarshal outbox.payload into Envelope: %v; raw=%s", err, string(payload))
		}
		if env.EventID != eventID {
			t.Fatalf("envelope.event_id = %s, want outbox.event_id %s", env.EventID, eventID)
		}
		if env.Type != events.TypeOrderPlaced {
			t.Fatalf("envelope.type = %q, want %q", env.Type, events.TypeOrderPlaced)
		}

		var placed events.OrderPlaced
		if err := env.Decode(&placed); err != nil {
			t.Fatalf("decode OrderPlaced from envelope: %v", err)
		}
		wantPlaced := events.OrderPlaced{
			OrderID:   orderID,
			AccountID: "acct-1",
			Symbol:    "AAPL",
			Side:      "buy",
			Qty:       2,
		}
		if placed != wantPlaced {
			t.Fatalf("OrderPlaced = %+v, want %+v", placed, wantPlaced)
		}
	})

	t.Run("unknown account_id returns 400 and rolls back cleanly", func(t *testing.T) {
		const badAcct = "acct-does-not-exist"
		body := `{"account_id":"` + badAcct + `","symbol":"AAPL","side":"buy","qty":2}`
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
		rec := httptest.NewRecorder()

		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 for unknown account_id; body: %q", rec.Code, truncate(rec.Body.String(), 200))
		}

		ctx := context.Background()
		var orderCount, outboxCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE account_id = $1`, badAcct).Scan(&orderCount); err != nil {
			t.Fatalf("count orders: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE key = $1`, badAcct).Scan(&outboxCount); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if orderCount != 0 || outboxCount != 0 {
			t.Fatalf("expected 0 rows after foreign-key failure, got orders=%d outbox=%d", orderCount, outboxCount)
		}
	})
}

func TestGetOrder(t *testing.T) {
	t.Run("invalid UUID returns 400 without touching DB", func(t *testing.T) {
		rec := httptest.NewRecorder()
		newMux(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/not-a-uuid", nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body: %q", rec.Code, truncate(rec.Body.String(), 200))
		}
	})

	pool := testPool(t)
	mux := newMux(pool)

	t.Run("unknown UUID returns 404", func(t *testing.T) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/"+uuid.NewString(), nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404; body: %q", rec.Code, truncate(rec.Body.String(), 200))
		}
	})

	t.Run("created order is returned with placed status and null fill fields", func(t *testing.T) {
		postRec := httptest.NewRecorder()
		mux.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":3}`)))
		if postRec.Code != http.StatusAccepted {
			t.Fatalf("POST /orders status = %d, want 202", postRec.Code)
		}
		orderID := parseOrderIDResponse(t, postRec.Body.Bytes())
		t.Cleanup(func() {
			ctx := context.Background()
			_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE payload->'data'->>'order_id' = $1`, orderID.String())
			_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE id = $1`, orderID)
		})

		getRec := httptest.NewRecorder()
		mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/orders/"+orderID.String(), nil))
		if getRec.Code != http.StatusOK {
			t.Fatalf("GET /orders/%s status = %d, want 200; body: %q", orderID, getRec.Code, truncate(getRec.Body.String(), 200))
		}

		var got OrderResponse
		if err := json.Unmarshal(getRec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal GET response: %v; body=%q", err, getRec.Body.String())
		}
		if got.OrderId != orderID || got.AccountID != "acct-1" || got.Symbol != "AAPL" || got.Side != "buy" || got.Quantity != 3 || got.Status != "placed" {
			t.Fatalf("GET OrderResponse = %+v", got)
		}
		if got.FillPrice != nil || got.Reason != nil {
			t.Fatalf("expected nil FillPrice and Reason, got FillPrice=%v Reason=%v", got.FillPrice, got.Reason)
		}
	})
}

func TestRelayOnce(t *testing.T) {
	pool := testPool(t)
	producer := testProducer(t)
	mux := newMux(pool)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Place an order via POST /orders so outbox gets an unsent row.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":4}`)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /orders status = %d, want 202; body=%q", rec.Code, rec.Body.String())
	}
	orderID := parseOrderIDResponse(t, rec.Body.Bytes())
	t.Cleanup(func() {
		cleanCtx := context.Background()
		_, _ = pool.Exec(cleanCtx, `DELETE FROM outbox WHERE payload->'data'->>'order_id' = $1`, orderID.String())
		_, _ = pool.Exec(cleanCtx, `DELETE FROM orders WHERE id = $1`, orderID)
	})

	// 2. Run one relay pass; it should publish to Kafka and stamp sent_at.
	if err := relayOnce(ctx, pool, producer); err != nil {
		t.Fatalf("relayOnce: %v", err)
	}

	var eventID uuid.UUID
	var sentAt *time.Time
	err := pool.QueryRow(ctx,
		`SELECT event_id, sent_at FROM outbox WHERE payload->'data'->>'order_id' = $1`,
		orderID.String(),
	).Scan(&eventID, &sentAt)
	if err != nil {
		t.Fatalf("query outbox after relayOnce: %v", err)
	}
	if sentAt == nil {
		t.Fatalf("expected outbox.sent_at to be set after relayOnce, got NULL")
	}

	// 3. Consume from orders.placed and verify the published Kafka record matches.
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers()),
		kgo.ConsumeTopics(events.TopicOrdersPlaced),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	defer consumer.Close()

	var found bool
	for !found {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("timed out waiting for event %s on %s", eventID, events.TopicOrdersPlaced)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var env events.Envelope
			if json.Unmarshal(r.Value, &env) != nil || env.EventID != eventID {
				return
			}
			if string(r.Key) != "acct-1" {
				t.Errorf("record key = %q, want %q", string(r.Key), "acct-1")
			}
			var placed events.OrderPlaced
			if err := env.Decode(&placed); err != nil {
				t.Errorf("decode OrderPlaced: %v", err)
				return
			}
			if placed.OrderID != orderID || placed.Qty != 4 || placed.Symbol != "AAPL" {
				t.Errorf("OrderPlaced = %+v", placed)
			}
			found = true
		})
	}

	// 4. A second relay pass with nothing unsent should succeed cleanly without changing sent_at.
	if err := relayOnce(ctx, pool, producer); err != nil {
		t.Fatalf("second relayOnce (empty batch): %v", err)
	}
}

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestOrdersRejectsWrongMethod(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/orders", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

// testPool connects to Postgres for integration tests, or skips if Postgres
// isn't running (e.g. in CI or when `make up` hasn't been run).
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, config.DatabaseURL())
	if err != nil {
		t.Skipf("skipping Postgres integration test: pgxpool.New: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("skipping Postgres integration test (run `make up` to enable): %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// testProducer connects to Redpanda/Kafka for integration tests, or skips if
// no broker is reachable (e.g. in CI).
func testProducer(t *testing.T) *kgo.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(config.Brokers()), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Skipf("skipping Kafka integration test: kgo.NewClient: %v", err)
	}
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		t.Skipf("skipping Kafka integration test (run `make up` to enable): %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// parseOrderIDResponse extracts the UUID from JSON responses shaped like
// {"order_id":"..."} or {"id":"..."}.
func parseOrderIDResponse(t *testing.T, body []byte) uuid.UUID {
	t.Helper()
	var resp struct {
		OrderID *uuid.UUID `json:"order_id"`
		ID      *uuid.UUID `json:"id"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode 202 response JSON: %v; body=%q", err, string(body))
	}
	switch {
	case resp.OrderID != nil && *resp.OrderID != uuid.Nil:
		return *resp.OrderID
	case resp.ID != nil && *resp.ID != uuid.Nil:
		return *resp.ID
	default:
		t.Fatalf("expected non-empty \"order_id\" (or \"id\") UUID in 202 response, got: %q", string(body))
		return uuid.Nil
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
