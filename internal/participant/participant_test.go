package participant

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tobibamidele/txncoord/internal/idempotency"
	"github.com/tobibamidele/txncoord/internal/lock"
)

// ledger is a tiny participant: it moves an integer amount when an action is
// applied and moves it back when a compensation is applied. Apply rebuilds the
// balance from records alone, so opening the same log twice is safe.
type ledger struct {
	mu      sync.Mutex
	balance int
}

func (l *ledger) Decide(key string, payload []byte) idempotency.Decision {
	amount, err := strconv.Atoi(string(payload))
	if err != nil || amount < 0 {
		return idempotency.Decision{OK: false, Message: "amount must be a non-negative integer"}
	}
	return idempotency.Decision{OK: true, Body: payload}
}

func (l *ledger) Undo(action idempotency.Record, payload []byte) idempotency.Decision {
	return idempotency.Decision{OK: true, Body: action.Body, Message: "reversed " + action.Key}
}

func (l *ledger) Apply(rec idempotency.Record) {
	if !rec.Effect {
		return
	}
	amount, err := strconv.Atoi(string(rec.Body))
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	switch rec.Kind {
	case idempotency.KindAction:
		l.balance += amount
	case idempotency.KindCompensation:
		l.balance -= amount
	}
}

func (l *ledger) Balance() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.balance
}

func newParticipant(t *testing.T, dir string, logic Logic) (*httptest.Server, *idempotency.Table) {
	t.Helper()

	table, err := OpenTable(filepath.Join(dir, "idempotency.wal"), logic)
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(logic, table, lock.NewFence())
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.Close()
		table.Close()
	})
	return srv, table
}

func actionRequest(key, amount string, token uint64) Request {
	return Request{Key: key, Keys: []string{"account"}, Token: token, Payload: []byte(amount)}
}

func compRequest(compKey, actionKey string, token uint64) Request {
	return Request{Key: compKey, Ref: actionKey, Keys: []string{"account"}, Token: token}
}

func TestActionRunsAtMostOnce(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())
	req := actionRequest("t1/reserve/action", "10", 1)

	first, err := c.Action(context.Background(), srv.URL, req)
	if err != nil {
		t.Fatal(err)
	}
	if !first.OK || string(first.Body) != "10" {
		t.Fatalf("first = %+v, want OK with body 10", first)
	}

	second, err := c.Action(context.Background(), srv.URL, req)
	if err != nil {
		t.Fatal(err)
	}
	if !second.OK || string(second.Body) != "10" {
		t.Fatalf("retry = %+v, want the stored answer", second)
	}
	if got := logic.Balance(); got != 10 {
		t.Fatalf("balance = %d, want 10 (effect applied once)", got)
	}
}

func TestStaleTokenIsRejectedBeforeAnyEffect(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())

	if _, err := c.Action(context.Background(), srv.URL, actionRequest("a", "10", 5)); err != nil {
		t.Fatal(err)
	}

	_, err := c.Action(context.Background(), srv.URL, actionRequest("b", "10", 4))
	if !errors.Is(err, ErrStaleToken) {
		t.Fatalf("err = %v, want ErrStaleToken", err)
	}
	if got := logic.Balance(); got != 10 {
		t.Fatalf("balance = %d, want 10 (stale action must not run)", got)
	}
}

func TestCompensationReversesTheAction(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())

	if _, err := c.Action(context.Background(), srv.URL, actionRequest("a", "10", 1)); err != nil {
		t.Fatal(err)
	}
	got, err := c.Compensate(context.Background(), srv.URL, compRequest("a/compensate", "a", 1))
	if err != nil {
		t.Fatal(err)
	}
	if !got.OK {
		t.Fatalf("compensation = %+v, want OK", got)
	}
	if balance := logic.Balance(); balance != 0 {
		t.Fatalf("balance = %d, want 0", balance)
	}
}

func TestCompensationBeforeActionTombstonesIt(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())

	// The undo arrives first. It must succeed (there is nothing to undo) and
	// must make the late action impossible.
	got, err := c.Compensate(context.Background(), srv.URL, compRequest("a/compensate", "a", 1))
	if err != nil {
		t.Fatal(err)
	}
	if !got.OK {
		t.Fatalf("compensation = %+v, want OK", got)
	}

	late, err := c.Action(context.Background(), srv.URL, actionRequest("a", "10", 1))
	if err != nil {
		t.Fatal(err)
	}
	if late.OK {
		t.Fatalf("late action = %+v, want a rejection", late)
	}
	if balance := logic.Balance(); balance != 0 {
		t.Fatalf("balance = %d, want 0 (tombstoned action must not run)", balance)
	}
}

func TestInquireFindsStoredAnswer(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())

	ctx := context.Background()
	if _, err := c.Action(ctx, srv.URL, actionRequest("a", "10", 1)); err != nil {
		t.Fatal(err)
	}

	rec, ok, err := c.Inquire(ctx, srv.URL, "a")
	if err != nil {
		t.Fatal(err)
	}
	if !ok || !rec.OK || rec.Kind != idempotency.KindAction {
		t.Fatalf("record = %+v, ok = %v, want stored action", rec, ok)
	}

	if _, ok, err := c.Inquire(ctx, srv.URL, "never-seen"); err != nil || ok {
		t.Fatalf("unknown key: ok = %v, err = %v; want false, nil", ok, err)
	}
}

func TestRestartKeepsTheAnswerAndTheEffect(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "idempotency.wal")
	req := actionRequest("a", "10", 1)

	first := &ledger{}
	table, err := OpenTable(path, first)
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(first, table, lock.NewFence())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	c := NewHTTPClient(srv.Client())
	if _, err := c.Action(context.Background(), srv.URL, req); err != nil {
		t.Fatal(err)
	}
	srv.Close()
	table.Close()

	// A fresh process: new logic, same log. Replay must rebuild the balance.
	second := &ledger{}
	table2, err := OpenTable(path, second)
	if err != nil {
		t.Fatal(err)
	}
	defer table2.Close()
	if got := second.Balance(); got != 10 {
		t.Fatalf("balance after replay = %d, want 10", got)
	}

	h2, err := NewHandler(second, table2, lock.NewFence())
	if err != nil {
		t.Fatal(err)
	}
	srv2 := httptest.NewServer(h2)
	defer srv2.Close()
	c2 := NewHTTPClient(srv2.Client())

	got, err := c2.Action(context.Background(), srv2.URL, req)
	if err != nil {
		t.Fatal(err)
	}
	if !got.OK || second.Balance() != 10 {
		t.Fatalf("retry after restart = %+v, balance = %d; want stored answer, 10", got, second.Balance())
	}
}

func TestClientTreatsServerErrorAsUnknown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	_, err := NewHTTPClient(srv.Client()).Action(context.Background(), srv.URL, actionRequest("a", "1", 1))
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("err = %v, want ErrNoAnswer", err)
	}
}

func TestClientTreatsTimeoutAsUnknown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(100 * time.Millisecond):
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := NewHTTPClient(srv.Client()).Action(ctx, srv.URL, actionRequest("a", "1", 1))
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("err = %v, want ErrNoAnswer", err)
	}
}

func TestBadRequestIsDefinitive(t *testing.T) {
	logic := &ledger{}
	srv, _ := newParticipant(t, t.TempDir(), logic)
	c := NewHTTPClient(srv.Client())

	got, err := c.Action(context.Background(), srv.URL, Request{Token: 1})
	if err != nil {
		t.Fatalf("err = %v, want a definitive rejection with nil error", err)
	}
	if got.OK {
		t.Fatalf("response = %+v, want rejection", got)
	}
}
