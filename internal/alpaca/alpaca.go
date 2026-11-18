// Package alpaca reads live trades from Alpaca's market-data WebSocket stream.
//
// Protocol (https://docs.alpaca.markets/docs/streaming-market-data):
//
//	connect  wss://stream.data.alpaca.markets/v2/{feed}    feed: "iex" (free plan) or "test"
//	server → [{"T":"success","msg":"connected"}]
//	client → {"action":"auth","key":"<key id>","secret":"<secret key>"}
//	server → [{"T":"success","msg":"authenticated"}]
//	client → {"action":"subscribe","trades":["AAPL","NVDA"]}
//	server → [{"T":"subscription","trades":["AAPL","NVDA"],...}]
//	server → [{"T":"t","S":"AAPL","p":228.31,"s":100,"t":"2026-11-18T15:04:05.123Z",...}, ...]
//
// Every server frame is a JSON array of messages. "T" is the message type:
// "t" trade, "q" quote, "b" bar, "success", "subscription", "error".
// The "test" feed streams the fake symbol FAKEPACA around the clock, which is
// handy when the market is closed (nights and weekends).
package alpaca

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// DefaultURL is the stream address for a feed ("iex" or "test").
func DefaultURL(feed string) string {
	return "wss://stream.data.alpaca.markets/v2/" + feed
}

// Message is one element of a server frame. Only the fields this project uses
// are decoded; trades also carry an ID, exchange, conditions, and tape.
type Message struct {
	Type   string    `json:"T"`
	Symbol string    `json:"S"`
	Price  float64   `json:"p"`
	Size   int       `json:"s"`
	Time   time.Time `json:"t"`
	Msg    string    `json:"msg"`
	Code   int       `json:"code"`
}

// Trade is a single executed trade on the exchange.
type Trade struct {
	Symbol string
	Price  float64
	Size   int
	Time   time.Time
}

// Config for one streaming session.
type Config struct {
	URL     string   // DefaultURL(feed), or a test server
	KeyID   string   // ALPACA_API_KEY_ID
	Secret  string   // ALPACA_API_SECRET_KEY
	Symbols []string // e.g. AAPL, NVDA, SPY (or FAKEPACA on the test feed)
}

// ErrAuth means Alpaca rejected the credentials or the subscription. Retrying
// won't help, so Run returns it instead of reconnecting.
var ErrAuth = errors.New("alpaca: authentication or subscription refused")

// Stream connects, authenticates, subscribes to trades, and calls onTrade for
// each one until ctx is cancelled or the connection drops. It returns the error
// that ended the session; Run wraps it with reconnects.
func Stream(ctx context.Context, cfg Config, onTrade func(Trade)) error {
	conn, _, err := websocket.Dial(ctx, cfg.URL, nil)
	if err != nil {
		return fmt.Errorf("dial %s: %w", cfg.URL, err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)

	if err := expect(ctx, conn, "success", "connected"); err != nil {
		return err
	}
	auth := map[string]string{"action": "auth", "key": cfg.KeyID, "secret": cfg.Secret}
	if err := wsjson.Write(ctx, conn, auth); err != nil {
		return err
	}
	if err := expect(ctx, conn, "success", "authenticated"); err != nil {
		return err
	}
	sub := map[string]any{"action": "subscribe", "trades": cfg.Symbols}
	if err := wsjson.Write(ctx, conn, sub); err != nil {
		return err
	}
	if err := expect(ctx, conn, "subscription", ""); err != nil {
		return err
	}

	for {
		var frame []Message
		if err := wsjson.Read(ctx, conn, &frame); err != nil {
			return err
		}
		for _, m := range frame {
			switch m.Type {
			case "t":
				onTrade(Trade{Symbol: m.Symbol, Price: m.Price, Size: m.Size, Time: m.Time})
			case "error":
				return fmt.Errorf("alpaca error %d: %s", m.Code, m.Msg)
			}
		}
	}
}

// expect reads one frame and checks its first message is the given type (and,
// if msg is set, has that msg). An "error" message becomes ErrAuth for the codes
// that mean bad credentials or plan (401-406, 409).
func expect(ctx context.Context, conn *websocket.Conn, typ, msg string) error {
	var frame []Message
	if err := wsjson.Read(ctx, conn, &frame); err != nil {
		return err
	}
	if len(frame) == 0 {
		return fmt.Errorf("alpaca: empty frame, wanted %s", typ)
	}
	m := frame[0]
	if m.Type == "error" {
		if (m.Code >= 401 && m.Code <= 406) || m.Code == 409 {
			return fmt.Errorf("%w: %d %s", ErrAuth, m.Code, m.Msg)
		}
		return fmt.Errorf("alpaca error %d: %s", m.Code, m.Msg)
	}
	if m.Type != typ || (msg != "" && m.Msg != msg) {
		return fmt.Errorf("alpaca: wanted %s %q, got %s %q", typ, msg, m.Type, m.Msg)
	}
	return nil
}

// Run calls Stream and reconnects with exponential backoff (1s doubling to 30s)
// until ctx is cancelled. It stops for good on ErrAuth. logf reports reconnects.
func Run(ctx context.Context, cfg Config, onTrade func(Trade), logf func(string, ...any)) error {
	backoff := time.Second
	for {
		started := time.Now()
		err := Stream(ctx, cfg, onTrade)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, ErrAuth) {
			return err
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second // the session was healthy; start the backoff over
		}
		logf("stream ended (%v); reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}
