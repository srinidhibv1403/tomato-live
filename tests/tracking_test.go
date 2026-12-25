package tests

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

type sseEvent struct {
	name, id string
	data     map[string]any
}

// subscribe opens a real SSE connection and parses frames into a channel.
func (e *env) subscribe(path, token, lastID string) (<-chan sseEvent, context.CancelFunc) {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.ctx)
	req, _ := http.NewRequestWithContext(ctx, "GET", e.srv.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := http.DefaultClient.Do(req)
	must(e.t, err)
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
		e.t.Fatalf("SSE: %d %s", res.StatusCode, res.Header.Get("Content-Type"))
	}
	ch := make(chan sseEvent, 100)
	go func() {
		defer close(ch)
		defer res.Body.Close()
		var ev sseEvent
		sc := bufio.NewScanner(res.Body)
		for sc.Scan() {
			k, v, _ := strings.Cut(sc.Text(), ": ")
			switch k {
			case "event":
				ev.name = v
			case "id":
				ev.id = v
			case "data":
				_ = json.Unmarshal([]byte(v), &ev.data)
			case "":
				if ev.name != "" {
					ch <- ev
				}
				ev = sseEvent{}
			}
		}
	}()
	e.t.Cleanup(cancel)
	return ch, cancel
}

func waitEvent(t *testing.T, ch <-chan sseEvent, what string, match func(sseEvent) bool) sseEvent {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("stream closed while waiting for %s", what)
			}
			if match(ev) {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %s event", what)
		}
	}
}

func statusIs(s string) func(sseEvent) bool {
	return func(ev sseEvent) bool { return ev.name == "status" && ev.data["status"] == s }
}

func TestTrackingStream(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	_, _, strangers := e.actors(0, 0, 1, 1)
	id := e.order(rest, cust)
	path := "/api/orders/" + id + "/track"

	e.do("GET", path, strangers[0].token, nil).want(t, 403, "FORBIDDEN")
	e.do("GET", path, "", nil).want(t, 401, "UNAUTHORIZED")

	ch, _ := e.subscribe(path, cust.token, "")
	snap := waitEvent(t, ch, "snapshot", statusIs("PLACED"))
	if snap.id == "" || snap.data["timestamp"] == nil || snap.data["order_id"] != id {
		t.Fatalf("snapshot lacks id or timestamp: %+v", snap)
	}
	waitEvent(t, ch, "eta", func(ev sseEvent) bool { return ev.name == "eta" })

	e.pay(id)
	waitEvent(t, ch, "payment", func(ev sseEvent) bool { return ev.data["type"] == "PAYMENT_VERIFIED" })
	e.status(rest, id, "ACCEPTED").want(t, 200, "")
	accepted := waitEvent(t, ch, "ACCEPTED", statusIs("ACCEPTED"))
	e.status(rest, id, "READY").want(t, 200, "")
	waitEvent(t, ch, "READY", statusIs("READY"))

	rider := e.riderAt(1, 1)
	e.process(id)
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	waitEvent(t, ch, "assignment", func(ev sseEvent) bool { return ev.data["type"] == "RIDER_ASSIGNED" })

	e.ping(rider, at(0.4))
	loc := waitEvent(t, ch, "location", func(ev sseEvent) bool { return ev.name == "location" })
	pos := loc.data["location"].(map[string]any)
	if d := pos["lat"].(float64) - at(0.4).Lat; d > 1e-5 || d < -1e-5 {
		t.Fatalf("location = %v", pos)
	}
	eta := loc.data["eta"].(map[string]any)
	if eta["estimated"] != true || !strings.Contains(eta["method"].(string), "no_live_traffic") {
		t.Fatalf("eta must be labelled as an estimate: %v", eta)
	}

	// A client that dropped after ACCEPTED gets exactly what it missed.
	again, _ := e.subscribe(path, cust.token, accepted.id)
	if ev := <-again; ev.name != "status" || ev.data["type"] != "STATUS_CHANGED" || ev.data["status"] != "READY" {
		t.Fatalf("first event after reconnect: %+v", ev)
	}

	e.status(rider, id, "PICKED_UP").want(t, 200, "")
	e.status(rider, id, "DELIVERED").want(t, 200, "")
	waitEvent(t, ch, "DELIVERED", statusIs("DELIVERED"))
	waitEvent(t, ch, "end", func(ev sseEvent) bool { return ev.name == "end" })
	if _, open := <-ch; open {
		t.Fatal("the stream must close after delivery")
	}
	eventually(t, 3*time.Second, "topics to be released", func() bool { return e.hub.Topics() == 0 })
}

func TestStreamCleanupOnDisconnect(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	id := e.order(rest, cust)
	var cancels []context.CancelFunc
	for range 25 {
		ch, cancel := e.subscribe("/api/orders/"+id+"/track", cust.token, "")
		waitEvent(t, ch, "snapshot", statusIs("PLACED"))
		cancels = append(cancels, cancel)
	}
	if e.hub.Topics() != 1 {
		t.Fatalf("25 viewers should share one Redis topic, have %d", e.hub.Topics())
	}
	for _, c := range cancels {
		c()
	}
	eventually(t, 3*time.Second, "clean-up", func() bool { return e.hub.Topics() == 0 })
}

func TestStreamEndsOnShutdown(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	ch, _ := e.subscribe("/api/orders/"+e.order(rest, cust)+"/track", cust.token, "")
	waitEvent(t, ch, "snapshot", statusIs("PLACED"))
	e.hub.Close()
	eventually(t, 3*time.Second, "stream to close", func() bool {
		select {
		case _, open := <-ch:
			return !open
		default:
			return false
		}
	})
}

func TestRiderOfferStream(t *testing.T) {
	e := newEnv(t)
	rest, cust := e.kitchen()
	rider := e.riderAt(1, 1)
	ch, _ := e.subscribe("/api/riders/"+rider.id.String()+"/offers/stream", rider.token, "")
	<-ch
	e.process(e.readyOrder(rest, cust))
	waitEvent(t, ch, "offer push", func(ev sseEvent) bool { l, _ := ev.data["offers"].([]any); return len(l) == 1 })
}
