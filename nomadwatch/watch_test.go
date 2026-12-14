package nomadwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func config(addr string) Config {
	return Config{Address: addr, Token: "test-secret", Namespace: "runner", Poll: 40 * time.Millisecond, MinRefresh: 5 * time.Millisecond, Reconnect: 10 * time.Millisecond, StreamLifetime: 2 * time.Second}
}
func makeClient(t *testing.T, addr string) *Client {
	t.Helper()
	c, err := New(config(addr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}
func TestInventory(t *testing.T) {
	var mode atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Nomad-Token") != "test-secret" {
			t.Error("missing token")
		}
		switch r.URL.Path {
		case "/v1/nodes":
			switch mode.Load() {
			case 1:
				fmt.Fprint(w, `null`)
			case 2:
				fmt.Fprint(w, `[{"ID":"a"},{"ID":"a"}]`)
			case 3:
				w.Header().Set("X-Nomad-NextToken", "next")
				fmt.Fprint(w, `[]`)
			default:
				fmt.Fprint(w, `[{"ID":"a","Status":"ready","SchedulingEligibility":"eligible","Attributes":{"secret":"not-output"}},{"ID":"b","Status":"ready","SchedulingEligibility":"eligible","Drain":true},{"ID":"c","Status":"down"}]`)
			}
		case "/v1/allocations":
			if r.URL.Query().Get("namespace") != "runner" || r.URL.Query().Get("task_states") != "false" {
				t.Error("incorrect namespace or task states")
			}
			fmt.Fprint(w, `[{"ID":"a","ClientStatus":"pending"},{"ID":"b","ClientStatus":"running"},{"ID":"c","ClientStatus":"complete"}]`)
		default:
			t.Error("unexpected endpoint")
			w.WriteHeader(404)
		}
	}))
	defer s.Close()
	c := makeClient(t, s.URL)
	inv, err := c.Inventory(context.Background())
	if err != nil || inv != (Inventory{3, 1, 1, 1}) {
		t.Fatalf("inventory %+v %v", inv, err)
	}
	b, _ := json.Marshal(inv)
	if strings.Contains(string(b), "secret") {
		t.Fatal("leaked metadata")
	}
	for i := int32(1); i <= 3; i++ {
		mode.Store(i)
		if inv, err := c.Inventory(context.Background()); err == nil || inv != (Inventory{}) {
			t.Fatalf("invalid inventory accepted: mode %d %+v %v", i, inv, err)
		}
	}
}
func TestRedirectAndTransport(t *testing.T) {
	var got atomic.Bool
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got.Store(true) }))
	defer dest.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, dest.URL, 302) }))
	defer src.Close()
	c := makeClient(t, src.URL)
	_, err := c.Inventory(context.Background())
	if err == nil || got.Load() {
		t.Fatal("redirect allowed")
	}
	for _, addr := range []string{"http://example.org", "https://user:secret@example.org", "https://example.org/?token=secret"} {
		if _, err := New(config(addr)); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("unsafe address accepted or exposed")
		}
	}
}
func TestStreamBurstAndReconnect(t *testing.T) {
	var connects atomic.Int32
	var calls atomic.Int32
	var running atomic.Int32
	burstDone := make(chan struct{})
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	reconnected := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := connects.Add(1)
		if r.URL.Path != "/v1/event/stream" || len(r.URL.Query()["topic"]) != 2 || r.URL.Query().Get("index") != "0" {
			t.Error("bad event request")
		}
		w.WriteHeader(200)
		f := w.(http.Flusher)
		f.Flush()
		if n == 1 {
			<-firstStarted
			for i := 0; i < 100000; i++ {
				if _, err := fmt.Fprintln(w, `{"Index":9,"Events":[{"Topic":"Allocation","Payload":{"secret":"discarded"}}]}`); err != nil {
					break
				}
			}
			f.Flush()
			close(burstDone)
			<-firstRelease
			fmt.Fprintln(w, `invalid-json`)
			f.Flush()
			return
		}
		if n == 2 {
			close(reconnected)
		}
		<-r.Context().Done()
	}))
	defer s.Close()
	cfg := config(s.URL)
	cfg.StreamLifetime = 10 * time.Second
	cfg.Poll = time.Second
	cfg.MinRefresh = 100 * time.Millisecond
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx, func(ctx context.Context) error {
			if running.Add(1) != 1 {
				t.Error("overlapping refresh")
			}
			defer running.Add(-1)
			n := calls.Add(1)
			if n == 1 {
				close(firstStarted)
				select {
				case <-burstDone:
				case <-ctx.Done():
				}
				close(firstRelease)
			}
			return nil
		}, nil)
	}()
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal("did not reconnect after malformed event")
	}
	deadline := time.Now().Add(time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if n := calls.Load(); n < 2 || n > 30 {
		t.Fatalf("100k events caused %d refreshes", n)
	}
	t.Logf("100000 HTTP event frames, %d refreshes, %d connections", calls.Load(), connects.Load())
}
func TestPeriodicWithoutEvents(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer s.Close()
	c := makeClient(t, s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n := 0
	reported := 0
	err := c.Run(ctx, func(context.Context) error {
		n++
		if n == 4 {
			cancel()
		}
		return errors.New("refresh failure")
	}, func(error) { reported++ })
	if !errors.Is(err, context.Canceled) || n != 4 || reported != 4 {
		t.Fatalf("periodic retries: %d %d %v", n, reported, err)
	}
}
