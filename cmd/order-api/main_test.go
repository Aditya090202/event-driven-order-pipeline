package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOrderValidate(t *testing.T) {
	valid := Order{AccountID: "acct-1", Symbol: "AAPL", Side: "buy", Quantity: 2}

	tests := []struct {
		name    string
		edit    func(o *Order)
		wantErr bool
	}{
		{"valid buy", func(o *Order) {}, false},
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

func TestPostOrders(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		// 501 until the Postgres transaction exists; then this becomes 202.
		{"valid order", `{"account_id":"acct-1","symbol":"AAPL","side":"buy","qty":2}`, http.StatusNotImplemented},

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

	mux := newMux()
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

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestOrdersRejectsWrongMethod(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/orders", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
