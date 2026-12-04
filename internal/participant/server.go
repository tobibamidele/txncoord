package participant

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/tobibamidele/txncoord/internal/idempotency"
	"github.com/tobibamidele/txncoord/internal/lock"
)

// maxBody bounds one request or response. A participant should never receive
// a step payload large enough to exhaust memory.
const maxBody = 1 << 20 // 1 MiB

var (
	// ErrNoAnswer means the request may or may not have been applied. The
	// coordinator must treat the step as UNCERTAIN, not FAILED.
	ErrNoAnswer = errors.New("participant: no answer")

	// ErrStaleToken means the request was fenced off and definitely did not
	// run. The coordinator has lost the lease and must stop driving.
	ErrStaleToken = errors.New("participant: stale fencing token")
)

// Request is one action, compensation, or inquiry.
//
// For an action, Key is the action's idempotency key. For a compensation, Key
// is the compensation key and Ref is the action key being undone.
type Request struct {
	Key     string   `json:"key"`
	Ref     string   `json:"ref,omitempty"`
	Keys    []string `json:"keys,omitempty"`
	Token   uint64   `json:"token"`
	Payload []byte   `json:"payload,omitempty"`
}

// Response is the participant's definitive answer. OK=false is a refusal, not
// a transport failure: the action definitively did not run and may be
// compensated as failed.
type Response struct {
	OK      bool   `json:"ok"`
	Body    []byte `json:"body,omitempty"`
	Message string `json:"message,omitempty"`
}

// Logic is a participant's application.
//
// Decide and Undo must only compute an answer; they must not change state.
// Apply is the only place state changes, and it is called after the answer is
// durable and again for every record during replay. That split is what makes
// "decision + effect" atomic across a crash.
type Logic interface {
	// Decide answers one action. Returning OK=false is a definitive refusal
	// and is remembered, so a later retry cannot succeed.
	Decide(key string, payload []byte) idempotency.Decision

	// Undo answers one compensation. The action record is provided so the
	// undo can reverse exactly what ran.
	Undo(action idempotency.Record, payload []byte) idempotency.Decision

	// Apply changes participant state for a durable record. It is called for
	// every record found at Open, so replay rebuilds state from the log alone.
	Apply(rec idempotency.Record)
}

// OpenTable opens a participant's idempotency log with Apply wired to logic.
// Always use this instead of calling idempotency.Open directly: forgetting
// Apply means state silently fails to rebuild after a restart.
func OpenTable(path string, logic Logic) (*idempotency.Table, error) {
	if logic == nil {
		return nil, errors.New("participant: logic is required")
	}
	return idempotency.Open(path, idempotency.Options{Apply: logic.Apply})
}

// Handler is the participant's HTTP surface.
//
// Order matters: fence first, then idempotency. A stale holder must be turned
// away before its request can touch the table, and a duplicate must be
// answered from the table without running the action again.
type Handler struct {
	logic Logic
	table *idempotency.Table
	fence *lock.Fence
}

// NewHandler builds a handler around an already-open table and fence.
func NewHandler(logic Logic, table *idempotency.Table, fence *lock.Fence) (*Handler, error) {
	if logic == nil || table == nil || fence == nil {
		return nil, errors.New("participant: handler needs logic, table, and fence")
	}
	return &Handler{logic: logic, table: table, fence: fence}, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/action":
		h.action(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/compensate":
		h.compensate(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/records":
		h.inquire(w, r)
	default:
		writeError(w, http.StatusNotFound, "unknown route")
	}
}

func (h *Handler) action(w http.ResponseWriter, r *http.Request) {
	req, ok := decode(w, r)
	if !ok {
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}
	if err := h.checkFence(req); err != nil {
		writeFenceError(w, err)
		return
	}

	rec, _, err := h.table.Execute(req.Key, func() idempotency.Decision {
		return h.logic.Decide(req.Key, req.Payload)
	})
	if err != nil {
		// The action was not applied: the table commits before applying.
		// The client still sees an error and treats the outcome as unknown.
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, Response{OK: rec.OK, Body: rec.Body, Message: rec.Message})
}

func (h *Handler) compensate(w http.ResponseWriter, r *http.Request) {
	req, ok := decode(w, r)
	if !ok {
		return
	}
	if req.Key == "" || req.Ref == "" {
		writeError(w, http.StatusBadRequest, "key and ref are required")
		return
	}
	if req.Key == req.Ref {
		writeError(w, http.StatusBadRequest, "action and compensation keys must differ")
		return
	}
	if err := h.checkFence(req); err != nil {
		writeFenceError(w, err)
		return
	}

	rec, _, err := h.table.Compensate(req.Ref, req.Key, func(action idempotency.Record) idempotency.Decision {
		return h.logic.Undo(action, req.Payload)
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, Response{OK: rec.OK, Body: rec.Body, Message: rec.Message})
}

func (h *Handler) inquire(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}
	rec, found := h.table.Get(key)
	if !found {
		writeError(w, http.StatusNotFound, "no record for key")
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (h *Handler) checkFence(req Request) error {
	if req.Token == 0 {
		return fmt.Errorf("%w: token is required", lock.ErrNoToken)
	}
	if len(req.Keys) == 0 {
		return errors.New("keys are required")
	}
	return h.fence.Check(req.Keys, req.Token)
}

func decode(w http.ResponseWriter, r *http.Request) (Request, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	var req Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return Request{}, false
	}
	return req, true
}

type errorBody struct {
	Error string `json:"error"`
}

func writeFenceError(w http.ResponseWriter, err error) {
	if errors.Is(err, lock.ErrStaleToken) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeError(w, http.StatusBadRequest, err.Error())
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorBody{Error: msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
