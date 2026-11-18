// notifier consumes orders.filled and orders.rejected and writes the ledger.
// YOU build this in Weekend 1 (docs/PLAN.md); it's the simplest consumer, so it's
// a good place to get the consume -> write -> commit loop right first.
//
//	go run ./cmd/notifier
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// TODO(W1-6) consumer group "notifier" on orders.filled + orders.rejected.
	//   For each event: INSERT INTO ledger (order_id, account_id, outcome, amount)
	//   ON CONFLICT (order_id) DO NOTHING; then commit the offset.
	//   (ON CONFLICT here is already a small dose of idempotency.)

	// TODO(W3) Prometheus on :2114/metrics.

	log.Println("notifier: not built yet (see the TODOs in cmd/notifier/main.go)")
	<-ctx.Done()
}
