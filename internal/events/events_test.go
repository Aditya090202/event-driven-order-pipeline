package events

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	placed := OrderPlaced{OrderID: uuid.New(), AccountID: "acct-1", Symbol: "AAPL", Side: "buy", Qty: 3}
	env, err := New(TypeOrderPlaced, placed)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var back Envelope
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	var got OrderPlaced
	if err := back.Decode(&got); err != nil {
		t.Fatal(err)
	}
	if back.EventID != env.EventID || back.Type != TypeOrderPlaced || got != placed {
		t.Fatalf("round trip changed the event: %+v / %+v", back, got)
	}
}

func TestEveryEventGetsItsOwnID(t *testing.T) {
	a, _ := New(TypeTick, Tick{Symbol: "SPY"})
	b, _ := New(TypeTick, Tick{Symbol: "SPY"})
	if a.EventID == b.EventID {
		t.Fatal("two events share an ID; consumers would drop the second as a duplicate")
	}
}
