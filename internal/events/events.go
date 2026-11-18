// Package events defines the messages services exchange over Kafka.
//
// Every message is an Envelope with a unique EventID. Consumers record EventIDs
// they've processed (table processed_events) so a redelivered message is skipped:
// that's what makes processing "effectively once" on top of Kafka's at-least-once.
package events

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Topics. Orders are keyed by account ID so one account's orders stay in order;
// ticks are keyed by symbol.
const (
	TopicTicks          = "ticks"
	TopicOrdersPlaced   = "orders.placed"
	TopicOrdersFilled   = "orders.filled"
	TopicOrdersRejected = "orders.rejected"
	TopicOrdersDLQ      = "orders.dlq"
)

// Event types carried in Envelope.Type.
const (
	TypeOrderPlaced   = "order.placed"
	TypeOrderFilled   = "order.filled"
	TypeOrderRejected = "order.rejected"
	TypeTick          = "tick"
)

// Envelope wraps every message.
type Envelope struct {
	EventID    uuid.UUID       `json:"event_id"`
	Type       string          `json:"type"`
	OccurredAt time.Time       `json:"occurred_at"`
	Data       json.RawMessage `json:"data"`
}

// New wraps data in an Envelope with a fresh EventID.
func New(eventType string, data any) (Envelope, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{EventID: uuid.New(), Type: eventType, OccurredAt: time.Now().UTC(), Data: raw}, nil
}

// Decode unmarshals the envelope's Data into v.
func (e Envelope) Decode(v any) error { return json.Unmarshal(e.Data, v) }

// OrderPlaced is published by order-api (through the outbox).
type OrderPlaced struct {
	OrderID   uuid.UUID `json:"order_id"`
	AccountID string    `json:"account_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"` // "buy" or "sell"
	Qty       int       `json:"qty"`
}

// OrderFilled is published by fill-worker.
type OrderFilled struct {
	OrderID   uuid.UUID `json:"order_id"`
	AccountID string    `json:"account_id"`
	Price     float64   `json:"price"`
	Qty       int       `json:"qty"`
}

// OrderRejected is published by fill-worker.
type OrderRejected struct {
	OrderID   uuid.UUID `json:"order_id"`
	AccountID string    `json:"account_id"`
	Reason    string    `json:"reason"`
}

// Tick is published by tick-replayer.
type Tick struct {
	Symbol string  `json:"symbol"`
	Price  float64 `json:"price"`
	Volume int     `json:"volume"`
}
