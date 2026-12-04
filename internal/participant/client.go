package participant

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/tobibamidele/txncoord/internal/idempotency"
)

// Client is the coordinator's view of a participant. The three methods
// correspond to the three things a coordinator must be able to do: ask for an
// effect, ask for its reversal, and ask what happened to a key.
//
// Error semantics are the contract:
//   - (Response{OK:false}, nil) is a definitive refusal. The action did not run.
//   - (Response{}, ErrStaleToken) means the request was fenced off. It did not
//     run, but the caller has lost the lease and must stop driving.
//   - (Response{}, any other error) means the outcome is unknown. The caller
//     must treat the step as UNCERTAIN, never as FAILED.
type Client interface {
	Action(ctx context.Context, addr string, req Request) (Response, error)
	Compensate(ctx context.Context, addr string, req Request) (Response, error)
	Inquire(ctx context.Context, addr, key string) (idempotency.Record, bool, error)
}

// HTTPClient talks to a participant over JSON/HTTP.
type HTTPClient struct {
	http *http.Client
}

// NewHTTPClient wraps an *http.Client. A nil client gets a 10s timeout; a
// coordinator should pass its own so deadlines and transport tuning are
// explicit.
func NewHTTPClient(c *http.Client) *HTTPClient {
	if c == nil {
		c = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPClient{http: c}
}

func (c *HTTPClient) Action(ctx context.Context, addr string, req Request) (Response, error) {
	return c.post(ctx, addr, "/v1/action", req)
}

func (c *HTTPClient) Compensate(ctx context.Context, addr string, req Request) (Response, error) {
	return c.post(ctx, addr, "/v1/compensate", req)
}

func (c *HTTPClient) Inquire(ctx context.Context, addr, key string) (idempotency.Record, bool, error) {
	u := endpoint(addr, "/v1/records") + "?key=" + url.QueryEscape(key)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return idempotency.Record{}, false, fmt.Errorf("%w: %v", ErrNoAnswer, err)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return idempotency.Record{}, false, fmt.Errorf("%w: %v", ErrNoAnswer, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return idempotency.Record{}, false, fmt.Errorf("%w: read: %v", ErrNoAnswer, err)
	}

	switch {
	case resp.StatusCode == http.StatusOK:
		var rec idempotency.Record
		if err := json.Unmarshal(raw, &rec); err != nil {
			return idempotency.Record{}, false, fmt.Errorf("%w: decode: %v", ErrNoAnswer, err)
		}
		return rec, true, nil
	case resp.StatusCode == http.StatusNotFound:
		return idempotency.Record{}, false, nil
	case resp.StatusCode >= 500:
		return idempotency.Record{}, false, fmt.Errorf("%w: status %d: %s", ErrNoAnswer, resp.StatusCode, errorMessage(raw))
	default:
		return idempotency.Record{}, false, fmt.Errorf("participant: inquire failed: status %d: %s", resp.StatusCode, errorMessage(raw))
	}
}

func (c *HTTPClient) post(ctx context.Context, addr, path string, req Request) (Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Response{}, fmt.Errorf("participant: encode request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint(addr, path), bytes.NewReader(body))
	if err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrNoAnswer, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrNoAnswer, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return Response{}, fmt.Errorf("%w: read: %v", ErrNoAnswer, err)
	}

	switch {
	case resp.StatusCode == http.StatusOK:
		var out Response
		if err := json.Unmarshal(raw, &out); err != nil {
			return Response{}, fmt.Errorf("%w: decode: %v", ErrNoAnswer, err)
		}
		return out, nil

	case resp.StatusCode == http.StatusConflict:
		return Response{}, fmt.Errorf("%w: %s", ErrStaleToken, errorMessage(raw))

	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		// A definitive refusal: the server rejected the request before
		// touching state, so the action did not run.
		return Response{OK: false, Message: errorMessage(raw)}, nil

	default:
		// 5xx and anything unexpected may have happened after the effect was
		// applied. The caller must not assume it did not run.
		return Response{}, fmt.Errorf("%w: status %d: %s", ErrNoAnswer, resp.StatusCode, errorMessage(raw))
	}
}

func endpoint(addr, path string) string {
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	return strings.TrimRight(addr, "/") + path
}

func errorMessage(raw []byte) string {
	var e errorBody
	if err := json.Unmarshal(raw, &e); err == nil && e.Error != "" {
		return e.Error
	}
	if msg := strings.TrimSpace(string(raw)); msg != "" {
		return msg
	}
	return "no message"
}

// compile-time check that the concrete client satisfies the contract.
var _ Client = (*HTTPClient)(nil)
