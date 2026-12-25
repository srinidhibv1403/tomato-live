package tests

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"tomatolive/internal/config"
	"tomatolive/internal/support"
)

// fakeLLM stands in for a model: f plays its role and may call tools.
type fakeLLM func(ctx context.Context, question string, run support.RunTool) (string, error)

func (f fakeLLM) Name() string { return "fake" }
func (f fakeLLM) Answer(ctx context.Context, _, q string, _ []support.Tool, run support.RunTool) (string, error) {
	return f(ctx, q, run)
}

func withLLM(p support.Provider) option {
	return func(_ *config.Config, dst *support.Provider) { *dst = p }
}

func (e *env) ask(a actor, orderID, q string) resp {
	return e.do("POST", "/api/support/ask", a.token, map[string]string{"order_id": orderID, "question": q})
}

func TestSupportRules(t *testing.T) {
	e := newEnv(t) // no LLM configured
	rest, cust := e.kitchen()
	_, _, strangers := e.actors(0, 0, 1, 1)
	id := e.order(rest, cust)

	r := e.ask(cust, id, "Where is my order?").want(t, 200, "")
	if r.str("source") != "rules" || r.str("status") != "PLACED" || !strings.Contains(r.str("answer"), "payment") {
		t.Fatalf("%s", r.raw)
	}
	// Missing and foreign orders are indistinguishable.
	a := e.ask(strangers[0], id, "Where is my order?").want(t, 404, "ORDER_NOT_FOUND")
	b := e.ask(cust, uuid.NewString(), "Where is my order?").want(t, 404, "ORDER_NOT_FOUND")
	if a.body["error"].(map[string]any)["message"] != b.body["error"].(map[string]any)["message"] {
		t.Fatal("responses reveal whether an order exists")
	}
	e.do("POST", "/api/support/ask", "", map[string]string{"question": "hi"}).want(t, 401, "UNAUTHORIZED")
	e.ask(cust, id, "").want(t, 422, "VALIDATION_FAILED")
	// order_id may be omitted: the customer's current order is used.
	if got := e.ask(cust, "", "Has my rider been assigned?").want(t, 200, ""); got.str("order_id") != id || !strings.Contains(got.str("answer"), "No rider") {
		t.Fatalf("%s", got.raw)
	}

	// Delay reasons come from recorded timestamps.
	category := func() any {
		return e.ask(cust, id, "Why is my order late?").want(t, 200, "").body["delay"].(map[string]any)["delay_category"]
	}
	e.exec(`UPDATE orders SET created_at = now() - interval '10 minutes'`)
	if c := category(); c != "PAYMENT_DELAY" {
		t.Fatalf("unpaid: %v", c)
	}
	e.pay(id)
	e.status(rest, id, "ACCEPTED").want(t, 200, "")
	e.exec(`UPDATE orders SET created_at = now() - interval '51 minutes', paid_at = now() - interval '51 minutes', accepted_at = now() - interval '50 minutes'`)
	if c := category(); c != "RESTAURANT_PREPARATION_DELAY" {
		t.Fatalf("slow kitchen: %v", c)
	}
	e.status(rest, id, "READY").want(t, 200, "")
	e.exec(`UPDATE orders SET created_at = now() - interval '25 minutes', paid_at = now() - interval '25 minutes', accepted_at = now() - interval '24 minutes', ready_at = now() - interval '10 minutes'`)
	if c := category(); c != "RIDER_UNAVAILABLE" {
		t.Fatalf("no riders: %v", c)
	}
	rider := e.riderAt(1, 1)
	e.process(id)
	if c := category(); c != "DISPATCH_DELAY" {
		t.Fatalf("offers pending: %v", c)
	}
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	e.exec(`UPDATE orders SET created_at = now() - interval '5 minutes', paid_at = now() - interval '5 minutes', accepted_at = now() - interval '5 minutes', ready_at = now()`)
	must(t, e.app.Redis.Del(e.ctx, e.cfg.RedisPrefix+"hb:"+rider.id.String()).Err())
	if c := category(); c != "RIDER_LOCATION_STALE" {
		t.Fatalf("silent rider: %v", c)
	}
}

func TestSupportLLMUsesRealToolData(t *testing.T) {
	e := newEnv(t, withLLM(fakeLLM(func(ctx context.Context, _ string, run support.RunTool) (string, error) {
		// An injected order id must be ignored: tools are bound to the authorised order.
		out, err := run(ctx, "get_order_status", json.RawMessage(`{"order_id":"`+uuid.NewString()+`"}`))
		if err != nil {
			return "", err
		}
		var v struct{ Status string }
		_ = json.Unmarshal([]byte(out), &v)
		return "Your order is " + v.Status + ".", nil
	})))
	rest, cust := e.kitchen()
	id := e.order(rest, cust)
	r := e.ask(cust, id, "status?").want(t, 200, "")
	if r.str("source") != "llm" || r.str("answer") != "Your order is PLACED." || len(r.body["tools_used"].([]any)) != 1 {
		t.Fatalf("%s", r.raw)
	}
}

func TestSupportRejectsUngroundedAnswers(t *testing.T) {
	for name, say := range map[string]string{"invented status": "Your order is DELIVERED.", "invented eta": "It arrives in 7777 minutes.", "empty": "",
		"invented delivery": "Good news, it has been delivered!", "invented rider": "A rider has been assigned.", "invented traffic": "There is heavy traffic."} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, withLLM(fakeLLM(func(ctx context.Context, _ string, run support.RunTool) (string, error) {
				_, err := run(ctx, "get_order_status", nil)
				return say, err
			})))
			rest, cust := e.kitchen()
			r := e.ask(cust, e.order(rest, cust), "status?").want(t, 200, "")
			if r.str("source") != "rules" || r.str("status") != "PLACED" || strings.Contains(r.str("answer"), "7777") {
				t.Fatalf("%s", r.raw)
			}
		})
	}
	t.Run("no tool call", func(t *testing.T) {
		e := newEnv(t, withLLM(fakeLLM(func(context.Context, string, support.RunTool) (string, error) { return "All good!", nil })))
		rest, cust := e.kitchen()
		if r := e.ask(cust, e.order(rest, cust), "status?").want(t, 200, ""); r.str("source") != "rules" {
			t.Fatalf("%s", r.raw)
		}
	})
}

func TestSupportLLMUnavailable(t *testing.T) {
	e := newEnv(t, withLLM(fakeLLM(func(context.Context, string, support.RunTool) (string, error) { return "", errors.New("503") })))
	rest, cust := e.kitchen()
	r := e.ask(cust, e.order(rest, cust), "When will my order arrive?").want(t, 200, "")
	if r.str("source") != "rules" || !strings.Contains(r.str("answer"), "minutes") {
		t.Fatalf("%s", r.raw)
	}
}

// Failures of a real HTTP provider, end to end: each must produce a correct
// rule-based answer, and quickly.
func TestSupportProviderFailures(t *testing.T) {
	for name, h := range map[string]http.HandlerFunc{
		"timeout":        func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		"server error":   func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) },
		"bad key":        func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(401) },
		"not JSON":       func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "<html>oops") },
		"empty response": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") },
	} {
		for _, provider := range []string{"anthropic", "openai"} {
			t.Run(provider+" "+name, func(t *testing.T) {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body) // lets the server notice a disconnect
					w.Header().Set("Content-Type", "application/json")
					h(w, r)
				}))
				t.Cleanup(s.Close)
				p, err := support.NewProvider(config.Config{LLMProvider: provider, LLMKey: "test", LLMModel: "m", LLMBaseURL: s.URL})
				must(t, err)
				e := newEnv(t, withLLM(p), func(c *config.Config, _ *support.Provider) { c.LLMTimeout = time.Second })
				rest, cust := e.kitchen()
				start := time.Now()
				r := e.ask(cust, e.order(rest, cust), "What is my current order status?").want(t, 200, "")
				if r.str("source") != "rules" || r.str("status") != "PLACED" || time.Since(start) > 4*time.Second {
					t.Fatalf("after %s: %s", time.Since(start), r.raw)
				}
			})
		}
	}
}

// The model must not even be called for an order the caller may not see.
func TestSupportAuthorisesBeforeCallingModel(t *testing.T) {
	e := newEnv(t, withLLM(fakeLLM(func(context.Context, string, support.RunTool) (string, error) {
		t.Error("the model was called")
		return "", nil
	})))
	rest, cust := e.kitchen()
	_, _, strangers := e.actors(0, 0, 1, 1)
	e.ask(strangers[0], e.order(rest, cust), "Where is my order?").want(t, 404, "ORDER_NOT_FOUND")
	e.ask(cust, uuid.NewString(), "Where is my order?").want(t, 404, "ORDER_NOT_FOUND")
}

// Talks to the real provider. Runs only when LLM_PROVIDER and LLM_API_KEY are
// set, and costs a few API calls:
//
//	go test ./tests -run TestRealProvider -v
func TestRealProvider(t *testing.T) {
	c := config.Config{LLMProvider: os.Getenv("LLM_PROVIDER"), LLMKey: os.Getenv("LLM_API_KEY"), LLMModel: os.Getenv("LLM_MODEL"), LLMBaseURL: os.Getenv("LLM_BASE_URL")}
	if c.LLMProvider == "" || c.LLMKey == "" {
		t.Skip("set LLM_PROVIDER and LLM_API_KEY to test a real model")
	}
	p, err := support.NewProvider(c)
	must(t, err)
	e := newEnv(t, withLLM(p), func(c *config.Config, _ *support.Provider) { c.LLMTimeout = 30 * time.Second })
	rest, cust := e.kitchen()
	id := e.readyOrder(rest, cust)
	rider := e.riderAt(1, 1)
	e.process(id)
	e.accept(rider, e.offers(rider)[0].OfferID).want(t, 200, "")
	for _, q := range []string{"Where is my order?", "Why is my order late?", "When will my food arrive?", "Has a rider been assigned?", "What is my current order status?"} {
		r := e.ask(cust, id, q).want(t, 200, "")
		t.Logf("%s\n  [%s %v] %s", q, r.str("source"), r.body["tools_used"], r.str("answer"))
		if r.str("source") != "llm" {
			t.Errorf("%q fell back to rules", q)
		}
	}
}

// The provider clients are exercised against stub servers that speak each
// wire format: one tool call, then a final text.
func TestProviderToolLoops(t *testing.T) {
	stub := func(first, second string) *httptest.Server {
		n := 0
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			if n++; n == 1 {
				_, _ = io.WriteString(w, first)
				return
			}
			if !strings.Contains(string(b), "tool-output-42") {
				t.Errorf("the tool result was not sent back: %s", b)
			}
			_, _ = io.WriteString(w, second)
		}))
		t.Cleanup(s.Close)
		return s
	}
	servers := map[string]*httptest.Server{
		"anthropic": stub(
			`{"id":"m1","type":"message","role":"assistant","model":"x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"t1","name":"get_order_status","input":{"order_id":"o"}}],"usage":{"input_tokens":1,"output_tokens":1}}`,
			`{"id":"m2","type":"message","role":"assistant","model":"x","stop_reason":"end_turn","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":1,"output_tokens":1}}`),
		"openai": stub(
			`{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"t1","type":"function","function":{"name":"get_order_status","arguments":"{\"order_id\":\"o\"}"}}]}}]}`,
			`{"choices":[{"message":{"role":"assistant","content":"done"}}]}`),
	}
	for name, s := range servers {
		p, err := support.NewProvider(config.Config{LLMProvider: name, LLMKey: "test", LLMModel: "test-model", LLMBaseURL: s.URL})
		must(t, err)
		called := ""
		got, err := p.Answer(context.Background(), "sys", "q", []support.Tool{{Name: "get_order_status", Description: "d"}},
			func(_ context.Context, tool string, _ json.RawMessage) (string, error) {
				called = tool
				return `"tool-output-42"`, nil
			})
		if err != nil || got != "done" || called != "get_order_status" {
			t.Errorf("%s: %q %v (called %q)", name, got, err, called)
		}
	}
}
