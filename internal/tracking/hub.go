package tracking

import (
	"context"
	"log/slog"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"tomatolive/internal/platform"
)

// Hub fans Redis Pub/Sub out to this process's SSE clients over a single Redis
// connection, however many clients are connected. A topic is subscribed when
// its first listener arrives and dropped with its last.
type Hub struct {
	prefix string
	log    *slog.Logger
	ps     *redis.PubSub

	mu     sync.Mutex
	topics map[string]*topic
	closed bool
	done   chan struct{}
}

type topic struct {
	subs  map[*Sub]struct{}
	ready chan struct{} // closed once Redis confirms the subscription
}

type Message struct{ Topic, Payload string }

// Sub is one listener. C is bounded: a slow client loses the oldest messages
// instead of slowing down everybody else.
type Sub struct {
	C      chan Message
	hub    *Hub
	topics map[string]bool
}

func NewHub(rdb *redis.Client, prefix string, log *slog.Logger) *Hub {
	h := &Hub{prefix: prefix, log: log, ps: rdb.Subscribe(context.Background()),
		topics: map[string]*topic{}, done: make(chan struct{})}
	go h.run()
	return h
}

func (h *Hub) run() {
	for m := range h.ps.ChannelWithSubscriptions(redis.WithChannelSize(1000)) {
		switch m := m.(type) {
		case *redis.Subscription:
			if m.Kind != "subscribe" {
				continue
			}
			name := strings.TrimPrefix(m.Channel, h.prefix)
			h.mu.Lock()
			if t := h.topics[name]; t != nil {
				select {
				case <-t.ready:
				default:
					close(t.ready)
				}
			}
			h.mu.Unlock()
			// After a reconnect messages may have been missed: an empty nudge
			// makes listeners re-read the database.
			h.fanOut(Message{name, ""})
		case *redis.Message:
			h.fanOut(Message{strings.TrimPrefix(m.Channel, h.prefix), m.Payload})
		}
	}
}

func (h *Hub) fanOut(m Message) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.topics[m.Topic]
	if t == nil {
		return
	}
	for s := range t.subs {
		for {
			select {
			case s.C <- m:
			default:
				select {
				case <-s.C:
					platform.SSEDropped.Inc()
				default:
				}
				continue
			}
			break
		}
	}
}

func (h *Hub) NewSub() *Sub { return h.newSub(32) }

func (h *Hub) newSub(buffer int) *Sub { return &Sub{make(chan Message, buffer), h, map[string]bool{}} }

// Add subscribes to a topic and waits until Redis has confirmed it, so that a
// snapshot read afterwards cannot miss a change in between.
func (s *Sub) Add(ctx context.Context, name string) error {
	if s.topics[name] {
		return nil
	}
	ready, err := s.join(ctx, name)
	if err != nil {
		return err
	}
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// request subscribes without waiting. The empty message that follows Redis's
// confirmation tells the listener to read again.
func (s *Sub) request(ctx context.Context, name string) error {
	if s.topics[name] {
		return nil
	}
	_, err := s.join(ctx, name)
	return err
}

func (s *Sub) join(ctx context.Context, name string) (ready <-chan struct{}, err error) {
	h := s.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.topics[name]
	if t == nil {
		t = &topic{map[*Sub]struct{}{}, make(chan struct{})}
		if err := h.ps.Subscribe(ctx, h.prefix+name); err != nil {
			return nil, err
		}
		h.topics[name] = t
	}
	t.subs[s] = struct{}{}
	s.topics[name] = true
	return t.ready, nil
}

func (s *Sub) Remove(name string) {
	h := s.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	if t := h.topics[name]; t != nil && s.topics[name] {
		delete(t.subs, s)
		if len(t.subs) == 0 {
			delete(h.topics, name)
			if err := h.ps.Unsubscribe(context.Background(), h.prefix+name); err != nil && !h.closed {
				h.log.Warn("unsubscribe failed", "topic", name, "err", err)
			}
		}
	}
	delete(s.topics, name)
}

func (s *Sub) Close() {
	for name := range s.topics {
		s.Remove(name)
	}
}

// Done is closed on server shutdown so streams can end cleanly.
func (h *Hub) Done() <-chan struct{} { return h.done }

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed {
		h.closed = true
		close(h.done)
		h.ps.Close()
	}
}

// Topics reports how many topics are live (used by the clean-up test).
func (h *Hub) Topics() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.topics)
}
