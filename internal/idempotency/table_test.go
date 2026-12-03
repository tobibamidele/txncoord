package idempotency

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tobibamidele/txncoord/internal/wal"
)

var fixedNow = time.Unix(1700000000, 0).UTC()

const (
	actionKey = "t1/reserve/action"
	compKey   = "t1/reserve/compensate"
)

// applied collects what the table hands to Apply, in order.
type applied struct{ recs []Record }

func openTable(t *testing.T, path string, a *applied) *Table {
	t.Helper()
	tbl, err := Open(path, Options{
		Apply: func(r Record) { a.recs = append(a.recs, r) },
		Now:   func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

func newPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "idem.wal")
}

func grant(body string, calls *int32) func() Decision {
	return func() Decision {
		atomic.AddInt32(calls, 1)
		return Decision{OK: true, Body: []byte(body)}
	}
}

func mustNotRun(t *testing.T) func() Decision {
	return func() Decision {
		t.Helper()
		t.Fatal("decide ran, but the answer was already stored")
		return Decision{}
	}
}

func TestExecuteRunsOnce(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	var calls int32
	first, replayed, err := tbl.Execute(actionKey, grant("r-1", &calls))
	if err != nil || replayed {
		t.Fatalf("first: err=%v replayed=%v", err, replayed)
	}
	second, replayed, err := tbl.Execute(actionKey, grant("r-2", &calls))
	if err != nil || !replayed {
		t.Fatalf("retry: err=%v replayed=%v", err, replayed)
	}

	if calls != 1 {
		t.Fatalf("decide ran %d times, want 1", calls)
	}
	if string(second.Body) != "r-1" || string(first.Body) != "r-1" {
		t.Fatalf("retry returned %q, want the original r-1", second.Body)
	}
	if len(a.recs) != 1 {
		t.Fatalf("applied %d records, want 1", len(a.recs))
	}
}

func TestRejectionIsRemembered(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	refuse := func() Decision { return Decision{OK: false, Message: "insufficient stock"} }
	rec, _, err := tbl.Execute(actionKey, refuse)
	if err != nil || rec.OK || rec.Effect {
		t.Fatalf("rec = %+v, err = %v; want a refusal with no effect", rec, err)
	}

	// Stock is replenished, but the coordinator was already told "no".
	// The retry must get the same answer.
	again, replayed, err := tbl.Execute(actionKey, mustNotRun(t))
	if err != nil || !replayed || again.OK {
		t.Fatalf("retry = %+v replayed=%v err=%v; want the stored refusal", again, replayed, err)
	}
}

func TestSurvivesRestart(t *testing.T) {
	path := newPath(t)

	var first applied
	tbl := openTable(t, path, &first)
	var calls int32
	if _, _, err := tbl.Execute(actionKey, grant("r-1", &calls)); err != nil {
		t.Fatal(err)
	}
	tbl.Close()

	var second applied
	tbl = openTable(t, path, &second)
	defer tbl.Close()

	// The participant's state is rebuilt by replaying through Apply.
	if len(second.recs) != 1 || second.recs[0].Key != actionKey || !second.recs[0].Effect {
		t.Fatalf("replayed records = %+v", second.recs)
	}
	rec, replayed, err := tbl.Execute(actionKey, mustNotRun(t))
	if err != nil || !replayed || string(rec.Body) != "r-1" {
		t.Fatalf("after restart: rec=%+v replayed=%v err=%v", rec, replayed, err)
	}
}

func TestCompensateUndoesCompletedAction(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	var calls int32
	if _, _, err := tbl.Execute(actionKey, grant("r-1", &calls)); err != nil {
		t.Fatal(err)
	}

	var undoCalls int32
	undo := func(action Record) Decision {
		atomic.AddInt32(&undoCalls, 1)
		return Decision{OK: true, Body: action.Body, Message: "released"}
	}
	rec, replayed, err := tbl.Compensate(actionKey, compKey, undo)
	if err != nil || replayed {
		t.Fatalf("err=%v replayed=%v", err, replayed)
	}
	if rec.Kind != KindCompensation || rec.Ref != actionKey || !rec.OK || !rec.Effect {
		t.Fatalf("rec = %+v", rec)
	}
	if len(a.recs) != 2 || a.recs[1].Kind != KindCompensation || string(a.recs[1].Body) != "r-1" {
		t.Fatalf("applied = %+v; Apply must see the undo with what it needs to reverse", a.recs)
	}

	if _, replayed, err := tbl.Compensate(actionKey, compKey, undo); err != nil || !replayed {
		t.Fatalf("retry: err=%v replayed=%v", err, replayed)
	}
	if undoCalls != 1 {
		t.Fatalf("undo ran %d times, want 1", undoCalls)
	}
}

// The scenario this whole package exists for: the compensation overtakes the
// action it is meant to undo.
func TestTombstoneBlocksLateAction(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	neverUndo := func(Record) Decision {
		t.Fatal("undo ran, but there was nothing to undo")
		return Decision{}
	}
	rec, _, err := tbl.Compensate(actionKey, compKey, neverUndo)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.OK || rec.Effect {
		t.Fatalf("rec = %+v, want OK with no effect", rec)
	}
	if tomb, ok := tbl.Get(actionKey); !ok || tomb.Kind != KindTombstone {
		t.Fatalf("action key record = %+v, %v; want a tombstone", tomb, ok)
	}

	// The delayed original request finally arrives.
	late, replayed, err := tbl.Execute(actionKey, mustNotRun(t))
	if err != nil || !replayed || late.Kind != KindTombstone || late.OK {
		t.Fatalf("late action = %+v replayed=%v err=%v; want the tombstone refusal", late, replayed, err)
	}
	for _, r := range a.recs {
		if r.Effect {
			t.Fatalf("a record with an effect reached Apply: %+v", r)
		}
	}
}

func TestTombstoneSurvivesRestart(t *testing.T) {
	path := newPath(t)

	var first applied
	tbl := openTable(t, path, &first)
	if _, _, err := tbl.Compensate(actionKey, compKey, func(Record) Decision { return Decision{} }); err != nil {
		t.Fatal(err)
	}
	tbl.Close()

	var second applied
	tbl = openTable(t, path, &second)
	defer tbl.Close()

	late, replayed, err := tbl.Execute(actionKey, mustNotRun(t))
	if err != nil || !replayed || late.Kind != KindTombstone {
		t.Fatalf("after restart: %+v replayed=%v err=%v; the tombstone was lost", late, replayed, err)
	}
}

func TestCompensatingARejectedActionDoesNothing(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	if _, _, err := tbl.Execute(actionKey, func() Decision { return Decision{OK: false} }); err != nil {
		t.Fatal(err)
	}
	rec, _, err := tbl.Compensate(actionKey, compKey, func(Record) Decision {
		t.Fatal("undo ran for an action that never had an effect")
		return Decision{}
	})
	if err != nil || !rec.OK || rec.Effect {
		t.Fatalf("rec = %+v err = %v; want OK with no effect", rec, err)
	}
}

func TestKeyMisuseIsRejected(t *testing.T) {
	tbl := openTable(t, newPath(t), &applied{})
	defer tbl.Close()

	var calls int32
	if _, _, err := tbl.Execute(actionKey, grant("r-1", &calls)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tbl.Compensate(actionKey, compKey, func(a Record) Decision { return Decision{OK: true} }); err != nil {
		t.Fatal(err)
	}

	if _, _, err := tbl.Execute(compKey, grant("x", &calls)); !errors.Is(err, ErrKeyKind) {
		t.Fatalf("executing a compensation key: err = %v, want ErrKeyKind", err)
	}
	if _, _, err := tbl.Compensate(compKey, "t1/other/compensate", func(Record) Decision { return Decision{} }); !errors.Is(err, ErrKeyKind) {
		t.Fatalf("compensating a compensation: err = %v, want ErrKeyKind", err)
	}
	if _, _, err := tbl.Execute("", grant("x", &calls)); err == nil {
		t.Fatal("empty key should be rejected")
	}
	if _, _, err := tbl.Compensate("same", "same", func(Record) Decision { return Decision{} }); err == nil {
		t.Fatal("identical action and compensation keys should be rejected")
	}
}

func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	defer tbl.Close()

	var calls int32
	var wg sync.WaitGroup
	bodies := make([]string, 40)
	for i := range bodies {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec, _, err := tbl.Execute(actionKey, grant("r-1", &calls))
			if err != nil {
				t.Error(err)
				return
			}
			bodies[i] = string(rec.Body)
		}(i)
	}
	wg.Wait()

	if calls != 1 {
		t.Fatalf("decide ran %d times, want 1", calls)
	}
	for i, b := range bodies {
		if b != "r-1" {
			t.Fatalf("caller %d got %q, want r-1", i, b)
		}
	}
	if len(a.recs) != 1 {
		t.Fatalf("applied %d records, want 1", len(a.recs))
	}
}

func TestFailedPersistChangesNothing(t *testing.T) {
	var a applied
	tbl := openTable(t, newPath(t), &a)
	tbl.Close() // every later append now fails

	var calls int32
	_, _, err := tbl.Execute(actionKey, grant("r-1", &calls))
	if !errors.Is(err, wal.ErrClosed) {
		t.Fatalf("err = %v, want wal.ErrClosed", err)
	}
	if _, ok := tbl.Get(actionKey); ok {
		t.Fatal("a record was stored even though it was never made durable")
	}
	if len(a.recs) != 0 {
		t.Fatal("Apply ran for a record that was never made durable")
	}
}
