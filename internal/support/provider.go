package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"tomatolive/internal/config"
	"tomatolive/internal/domain"
)

// Tool is a read-only function the model may call. Every tool takes order_id.
type Tool struct{ Name, Description string }

// RunTool executes a tool and returns its JSON result.
type RunTool func(ctx context.Context, name string, input json.RawMessage) (string, error)

// Provider runs one question through a model, looping over tool calls.
type Provider interface {
	Name() string // "<provider>/<model>"
	Answer(ctx context.Context, system, question string, tools []Tool, run RunTool) (string, error)
}

const (
	maxRounds  = 5
	maxRetries = 1 // per request, for rate limits, server errors and lost connections
)

var errRounds = errors.New("model did not finish within the tool-call limit")

// NewProvider returns nil when no LLM is configured; the rule-based fallback then answers.
func NewProvider(c config.Config) (Provider, error) {
	switch c.LLMProvider {
	case "", "none":
		return nil, nil
	case "anthropic":
		if c.LLMKey == "" || c.LLMModel == "" {
			return nil, errors.New("LLM_PROVIDER=anthropic needs LLM_API_KEY and LLM_MODEL")
		}
		opts := []option.RequestOption{option.WithAPIKey(c.LLMKey), option.WithMaxRetries(maxRetries)}
		if c.LLMBaseURL != "" {
			opts = append(opts, option.WithBaseURL(c.LLMBaseURL))
		}
		return &claude{anthropic.NewClient(opts...), c.LLMModel}, nil
	case "openai": // any OpenAI-compatible chat-completions endpoint
		if c.LLMKey == "" || c.LLMModel == "" {
			return nil, errors.New("LLM_PROVIDER=openai needs LLM_API_KEY and LLM_MODEL")
		}
		base := c.LLMBaseURL
		if base == "" {
			base = "https://api.openai.com/v1"
		}
		return &openAI{strings.TrimRight(base, "/"), c.LLMKey, c.LLMModel, &http.Client{Timeout: 30 * time.Second}}, nil
	}
	return nil, fmt.Errorf("unknown LLM_PROVIDER %q", c.LLMProvider)
}

var orderIDProp = map[string]any{"order_id": map[string]any{"type": "string", "description": "The order's UUID"}}

// runOne converts tool failures into results the model can read.
func runOne(ctx context.Context, run RunTool, name string, in json.RawMessage) (string, bool) {
	out, err := run(ctx, name, in)
	if e, ok := domain.As(err); ok { // the model can correct its call
		b, _ := json.Marshal(map[string]string{"error": e.Message})
		return string(b), true
	}
	if err != nil {
		return `{"error":"tool unavailable"}`, true
	}
	return out, false
}

type claude struct {
	client anthropic.Client
	model  string
}

func (c *claude) Name() string { return "anthropic/" + c.model }

func (c *claude) Answer(ctx context.Context, system, question string, tools []Tool, run RunTool) (string, error) {
	defs := make([]anthropic.ToolUnionParam, len(tools))
	for i, t := range tools {
		defs[i] = anthropic.ToolUnionParam{OfTool: &anthropic.ToolParam{Name: t.Name, Description: anthropic.String(t.Description),
			InputSchema: anthropic.ToolInputSchemaParam{Properties: orderIDProp, Required: []string{"order_id"}}}}
	}
	msgs := []anthropic.MessageParam{anthropic.NewUserMessage(anthropic.NewTextBlock(question))}
	for range maxRounds {
		resp, err := c.client.Messages.New(ctx, anthropic.MessageNewParams{
			Model: c.model, MaxTokens: 4096, System: []anthropic.TextBlockParam{{Text: system}}, Messages: msgs, Tools: defs,
			// A short factual lookup: low effort keeps the reply fast.
			OutputConfig: anthropic.OutputConfigParam{Effort: anthropic.OutputConfigEffortLow},
		})
		if err != nil {
			return "", err
		}
		msgs = append(msgs, resp.ToParam())
		var text strings.Builder
		var results []anthropic.ContentBlockParamUnion
		for _, b := range resp.Content {
			switch v := b.AsAny().(type) {
			case anthropic.TextBlock:
				text.WriteString(v.Text)
			case anthropic.ToolUseBlock:
				if resp.StopReason == anthropic.StopReasonToolUse {
					out, failed := runOne(ctx, run, v.Name, json.RawMessage(v.JSON.Input.Raw()))
					results = append(results, anthropic.NewToolResultBlock(v.ID, out, failed))
				}
			}
		}
		switch resp.StopReason {
		case anthropic.StopReasonToolUse:
			msgs = append(msgs, anthropic.NewUserMessage(results...))
		case anthropic.StopReasonEndTurn:
			return text.String(), nil
		default: // refusal, max_tokens, ...: the rule-based fallback takes over
			return "", fmt.Errorf("model stopped: %s", resp.StopReason)
		}
	}
	return "", errRounds
}

type openAI struct {
	base, key, model string
	http             *http.Client
}

func (o *openAI) Name() string { return "openai/" + o.model }

type chatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []chatCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type chatCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func (o *openAI) Answer(ctx context.Context, system, question string, tools []Tool, run RunTool) (string, error) {
	defs := make([]map[string]any, len(tools))
	for i, t := range tools {
		defs[i] = map[string]any{"type": "function", "function": map[string]any{"name": t.Name, "description": t.Description,
			"parameters": map[string]any{"type": "object", "properties": orderIDProp, "required": []string{"order_id"}}}}
	}
	msgs := []chatMessage{{Role: "system", Content: system}, {Role: "user", Content: question}}
	for range maxRounds {
		reply, err := o.call(ctx, map[string]any{"model": o.model, "messages": msgs, "tools": defs})
		if err != nil {
			return "", err
		}
		if len(reply.ToolCalls) == 0 {
			return reply.Content, nil
		}
		msgs = append(msgs, reply)
		for _, c := range reply.ToolCalls {
			out, _ := runOne(ctx, run, c.Function.Name, json.RawMessage(c.Function.Arguments))
			msgs = append(msgs, chatMessage{Role: "tool", ToolCallID: c.ID, Content: out})
		}
	}
	return "", errRounds
}

// call sends one request and repeats it once if that may help.
func (o *openAI) call(ctx context.Context, body any) (chatMessage, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return chatMessage{}, err
	}
	for n := 0; ; n++ {
		m, retry, err := o.send(ctx, b)
		if err == nil || !retry || n == maxRetries {
			return m, err
		}
		select {
		case <-ctx.Done():
			return m, ctx.Err()
		case <-time.After(300*time.Millisecond<<n + rand.N(200*time.Millisecond)):
		}
	}
}

func (o *openAI) send(ctx context.Context, b []byte) (_ chatMessage, retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.base+"/chat/completions", bytes.NewReader(b))
	if err != nil {
		return chatMessage{}, false, err
	}
	req.Header.Set("Authorization", "Bearer "+o.key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.http.Do(req)
	if err != nil {
		return chatMessage{}, ctx.Err() == nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return chatMessage{}, false, err
	}
	if resp.StatusCode != http.StatusOK {
		return chatMessage{}, resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500, fmt.Errorf("LLM HTTP %d", resp.StatusCode)
	}
	var out struct {
		Choices []struct {
			Message chatMessage `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return chatMessage{}, false, err
	}
	if len(out.Choices) == 0 {
		return chatMessage{}, false, errors.New("LLM returned no choices")
	}
	return out.Choices[0].Message, false, nil
}
