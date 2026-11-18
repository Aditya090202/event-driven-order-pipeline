// tick-replayer publishes market prices from data/ticks.csv to the "ticks" topic,
// keyed by symbol, at the pace recorded in the file, looping forever. This is the
// "replay mode" from your market-streaming idea: realistic price movement with no
// paid market-data API. (The bundled CSV is a synthetic random walk.)
//
//	go run ./cmd/tick-replayer            # TICKS_FILE and SPEED are optional
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
)

type row struct {
	offset time.Duration
	tick   events.Tick
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rows, err := load(config.Env("TICKS_FILE", "data/ticks.csv"))
	if err != nil {
		log.Fatal(err)
	}
	speed, _ := strconv.ParseFloat(config.Env("SPEED", "1"), 64) // 2 = twice as fast
	if speed <= 0 {
		speed = 1
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(config.Brokers()), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	log.Printf("replaying %d ticks (speed x%g); Ctrl+C to stop", len(rows), speed)
	for loop := 1; ctx.Err() == nil; loop++ {
		start := time.Now()
		for _, r := range rows {
			wait := time.Duration(float64(r.offset)/speed) - time.Since(start)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			env, _ := events.New(events.TypeTick, r.tick)
			value, _ := json.Marshal(env)
			client.Produce(ctx, &kgo.Record{Topic: events.TopicTicks, Key: []byte(r.tick.Symbol), Value: value},
				func(_ *kgo.Record, err error) {
					if err != nil && ctx.Err() == nil {
						log.Printf("produce: %v", err)
					}
				})
		}
		log.Printf("loop %d done", loop)
	}
}

func load(path string) ([]row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	var rows []row
	for _, rec := range records[1:] { // header: ts_offset_ms,symbol,price,volume
		ms, _ := strconv.Atoi(rec[0])
		price, _ := strconv.ParseFloat(rec[2], 64)
		volume, _ := strconv.Atoi(rec[3])
		rows = append(rows, row{time.Duration(ms) * time.Millisecond,
			events.Tick{Symbol: rec[1], Price: price, Volume: volume}})
	}
	return rows, nil
}
