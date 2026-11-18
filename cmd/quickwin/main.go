// quickwin: the 15-minute first step. Publishes one OrderPlaced event to
// orders.placed, then reads it back from Kafka. If this prints "round trip OK",
// your stack works and you're ready for Weekend 1.
//
//	make up && make quickwin
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Aditya090202/event-driven-order-pipeline/internal/config"
	"github.com/Aditya090202/event-driven-order-pipeline/internal/events"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	env, err := events.New(events.TypeOrderPlaced, events.OrderPlaced{
		OrderID: uuid.New(), AccountID: "acct-1", Symbol: "AAPL", Side: "buy", Qty: 1,
	})
	if err != nil {
		log.Fatal(err)
	}
	value, _ := json.Marshal(env)

	producer, err := kgo.NewClient(kgo.SeedBrokers(config.Brokers()), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()
	record := &kgo.Record{Topic: events.TopicOrdersPlaced, Key: []byte("acct-1"), Value: value}
	if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
		log.Fatalf("produce failed (is `make up` running?): %v", err)
	}
	fmt.Printf("published event %s to %s (partition %d, offset %d)\n",
		env.EventID, record.Topic, record.Partition, record.Offset)

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers()),
		kgo.ConsumeTopics(events.TopicOrdersPlaced),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()
	for {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			log.Fatal("timed out waiting for the event to come back")
		}
		var found bool
		fetches.EachRecord(func(r *kgo.Record) {
			var got events.Envelope
			if json.Unmarshal(r.Value, &got) == nil && got.EventID == env.EventID {
				fmt.Printf("consumed it back: key=%s value=%s\nround trip OK\n", r.Key, r.Value)
				found = true
			}
		})
		if found {
			return
		}
	}
}
