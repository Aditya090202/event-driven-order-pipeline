// fill-worker consumes orders.placed, checks buying power, and fills orders at the
// latest replayed price. YOU build this in Weekends 1-2 (docs/PLAN.md).
//
//	go run ./cmd/fill-worker      # run 3 copies for a consumer group (Weekend 2)
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

type conc_Map struct {
	mu    sync.RWMutex
	cache map[string]float64
}

func (c *conc_Map) Set(symbol string, price float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache[symbol] = price
}

func (c *conc_Map) Get(symbol string) (float64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.cache[symbol]
	return p, ok
}

func main() {
	// Graceful shutdown (from your Distributed Task Queue idea): stop taking new
	// work on SIGINT/SIGTERM, finish what's in flight, commit offsets, then exit.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// TODO(W1-4) latest prices: consume "ticks" (its own client, no consumer group,
	//   start at the end) and keep map[symbol]price behind a sync.RWMutex.
	// This is where I will create the background go routine that creates a ticker cache or a thread safe map
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers()),
		kgo.ConsumeTopics(events.TopicTicks),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		log.Fatal(err)
		return
	}
	defer consumer.Close()

	// for {
	// 	fetches := consumer.PollFetches(ctx)
	// 	if ctx.Err() != nil {
	// 		log.Fatal("timed out waiting for the event to come back")
	// 	}
	// 	var found bool
	// 	fetches.EachRecord(func(r *kgo.Record) {
	// 		var env events.Envelope
	// 		if json.Unmarshal(r.Value)
	// 	})
	}

	// TODO(W1-5) orders: a kgo client with ConsumerGroup("fill-worker"),
	//   ConsumeTopics(events.TopicOrdersPlaced), DisableAutoCommit().
	//   For each record: decode the Envelope -> OrderPlaced; look up the price;
	//   buy: reject if qty*price > buying_power, else fill and reduce buying_power;
	//   update orders; publish OrderFilled / OrderRejected (key = account_id);
	//   then CommitRecords. Commit AFTER the work, never before.

	// TODO(W2-1) idempotency: in the same DB transaction as the fill,
	//   INSERT INTO processed_events (consumer, event_id) ... ON CONFLICT DO NOTHING;
	//   if 0 rows were inserted, it's a redelivery: skip the side effects.

	// TODO(W2-2) retries: up to 3 attempts with backoff (100ms, 400ms, 1.6s); then
	//   produce the original record to orders.dlq with headers "error" and "attempts".

	// TODO(W3) Prometheus on :2113/metrics: orders_processed_total{outcome},
	//   processing_seconds histogram, retries_total, dlq_total.

	log.Println("fill-worker: not built yet (see the TODOs in cmd/fill-worker/main.go)")
	<-ctx.Done()
}
