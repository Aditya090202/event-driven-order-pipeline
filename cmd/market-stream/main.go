// market-stream publishes LIVE trades from Alpaca's market-data stream to the
// "ticks" topic, keyed by symbol. This is the real-world price source; the
// fill-worker fills orders at the latest trade price it has seen.
//
//	make stream        # live IEX trades for ALPACA_SYMBOLS (market hours only)
//	make stream-test   # Alpaca's 24/7 test feed (symbol FAKEPACA): nights and weekends
//
// Needs a free Alpaca account: put ALPACA_API_KEY_ID and ALPACA_API_SECRET_KEY in
// .env (see .env.example). The free plan allows ONE stream connection per account,
// so run only one market-stream at a time.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/alpaca"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	feed := config.Env("ALPACA_FEED", "iex") // "iex" (free, live) or "test" (FAKEPACA, 24/7)
	defaultSymbols := "AAPL,NVDA,SPY"
	if feed == "test" {
		defaultSymbols = "FAKEPACA"
	}
	cfg := alpaca.Config{
		URL:     config.Env("ALPACA_STREAM_URL", alpaca.DefaultURL(feed)),
		KeyID:   os.Getenv("ALPACA_API_KEY_ID"),
		Secret:  os.Getenv("ALPACA_API_SECRET_KEY"),
		Symbols: strings.Split(config.Env("ALPACA_SYMBOLS", defaultSymbols), ","),
	}
	if cfg.KeyID == "" || cfg.Secret == "" {
		log.Fatal("set ALPACA_API_KEY_ID and ALPACA_API_SECRET_KEY in .env (see .env.example)")
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(config.Brokers()), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var published int
	onTrade := func(tr alpaca.Trade) {
		env, err := events.New(events.TypeTick, events.Tick{Symbol: tr.Symbol, Price: tr.Price, Volume: tr.Size})
		if err != nil {
			log.Printf("encode: %v", err)
			return
		}
		value, _ := json.Marshal(env)
		client.Produce(ctx, &kgo.Record{Topic: events.TopicTicks, Key: []byte(tr.Symbol), Value: value},
			func(_ *kgo.Record, err error) {
				if err != nil && ctx.Err() == nil {
					log.Printf("produce: %v", err)
				}
			})
		if published++; published%100 == 1 {
			log.Printf("trade %s %.2f x%d (%d published)", tr.Symbol, tr.Price, tr.Size, published)
		}
	}

	log.Printf("streaming %s trades for %v from %s", feed, cfg.Symbols, cfg.URL)
	err = alpaca.Run(ctx, cfg, onTrade, log.Printf)
	if errors.Is(err, alpaca.ErrAuth) {
		log.Fatalf("%v: check your keys, and that only one stream is connected", err)
	}
	log.Printf("stopped after %d trades", published)
}
