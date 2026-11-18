package alpaca

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// fakeAlpaca plays the server side of the documented handshake, then sends frames.
func fakeAlpaca(t *testing.T, authOK bool, frames ...string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		_ = c.Write(ctx, websocket.MessageText, []byte(`[{"T":"success","msg":"connected"}]`))
		var auth map[string]string
		if wsjson.Read(ctx, c, &auth) != nil || auth["action"] != "auth" {
			return
		}
		if !authOK || auth["key"] != "key-id" || auth["secret"] != "secret" {
			_ = c.Write(ctx, websocket.MessageText, []byte(`[{"T":"error","code":402,"msg":"auth failed"}]`))
			return
		}
		_ = c.Write(ctx, websocket.MessageText, []byte(`[{"T":"success","msg":"authenticated"}]`))
		var sub map[string]any
		if wsjson.Read(ctx, c, &sub) != nil || sub["action"] != "subscribe" {
			return
		}
		_ = c.Write(ctx, websocket.MessageText, []byte(`[{"T":"subscription","trades":["AAPL"]}]`))
		for _, f := range frames {
			_ = c.Write(ctx, websocket.MessageText, []byte(f))
		}
		<-ctx.Done()
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestStreamDeliversTradesAfterTheHandshake(t *testing.T) {
	url := fakeAlpaca(t, true,
		`[{"T":"t","S":"AAPL","i":1,"x":"V","p":228.31,"s":100,"c":["@"],"t":"2026-11-18T15:04:05.123Z","z":"C"},
		  {"T":"q","S":"AAPL","bp":228.3,"ap":228.32}]`,
		`[{"T":"t","S":"AAPL","p":228.4,"s":5,"t":"2026-11-18T15:04:06Z"}]`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var got []Trade
	err := Stream(ctx, Config{URL: url, KeyID: "key-id", Secret: "secret", Symbols: []string{"AAPL"}},
		func(tr Trade) {
			got = append(got, tr)
			if len(got) == 2 {
				cancel()
			}
		})
	if ctx.Err() == nil {
		t.Fatalf("stream ended early: %v", err)
	}
	if len(got) != 2 || got[0].Symbol != "AAPL" || got[0].Price != 228.31 || got[0].Size != 100 {
		t.Fatalf("unexpected trades (quotes must be ignored): %+v", got)
	}
	if want := time.Date(2026, 11, 18, 15, 4, 5, 123e6, time.UTC); !got[0].Time.Equal(want) {
		t.Fatalf("time = %s, want %s", got[0].Time, want)
	}
}

func TestBadCredentialsStopRunWithoutReconnecting(t *testing.T) {
	url := fakeAlpaca(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Run(ctx, Config{URL: url, KeyID: "wrong", Secret: "wrong"}, func(Trade) {},
		func(string, ...any) { t.Error("must not reconnect after an auth error") })
	if !errors.Is(err, ErrAuth) {
		t.Fatalf("want ErrAuth, got %v", err)
	}
}
