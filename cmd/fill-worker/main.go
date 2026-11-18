// fill-worker consumes orders.placed, checks buying power, and fills orders at the
// latest replayed price. YOU build this in Weekends 1-2 (docs/PLAN.md).
//
//	go run ./cmd/fill-worker      # run 3 copies for a consumer group (Weekend 2)
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	// Graceful shutdown (from your Distributed Task Queue idea): stop taking new
	// work on SIGINT/SIGTERM, finish what's in flight, commit offsets, then exit.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// TODO(W1-4) latest prices: consume "ticks" (its own client, no consumer group,
	//   start at the end) and keep map[symbol]price behind a sync.RWMutex.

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
