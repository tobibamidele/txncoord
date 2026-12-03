package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/tobibamidele/txncoord/internal/txn"
)

var now = time.Unix(1700000000, 0).UTC()

func createdEvent(id string) txn.Event {
	return txn.Event{
		Type:  txn.EventTxnCreated,
		TxnID: id,
		Time:  now,
		Txn: &txn.Transaction{
			ID: id,
			Steps: []txn.Step{
				{Name: "reserve", Participant: "localhost:9001", Payload: []byte(`{"qty":1}`)},
			},
		},
	}
}

func openStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPersistAndReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coord.wal")

	s := openStore(t, path)
	err := s.Append(
		createdEvent("t1"),
		txn.TxnEvent(txn.EventTxnStarted, "t1", now),
		txn.StepEvent(txn.EventStepDispatched, "t1", "reserve", now),
	)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()

	s = openStore(t, path)
	defer s.Close()

	got, ok := s.Get("t1")
	if !ok {
		t.Fatal("t1 missing after reload")
	}
	if got.State != txn.StateRunning || got.Steps[0].State != txn.StepInFlight {
		t.Fatalf("got %s / %s, want RUNNING / IN_FLIGHT", got.State, got.Steps[0].State)
	}
	if got.Version != 3 {
		t.Fatalf("version = %d, want 3", got.Version)
	}
	if len(s.Active()) != 1 {
		t.Fatalf("active = %d, want 1", len(s.Active()))
	}
}

func TestInvalidEventIsNotPersisted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coord.wal")

	s := openStore(t, path)
	if err := s.Append(createdEvent("t1")); err != nil {
		t.Fatal(err)
	}
	// Succeeding a step that was never dispatched is invalid.
	if err := s.Append(txn.StepEvent(txn.EventStepSucceeded, "t1", "reserve", now)); err == nil {
		t.Fatal("expected error")
	}
	s.Close()

	// If the bad event had reached the log, reopening would fail here.
	s = openStore(t, path)
	defer s.Close()

	got, _ := s.Get("t1")
	if got.Version != 1 || got.Steps[0].State != txn.StepPending {
		t.Fatalf("version = %d, step = %s, want 1 / PENDING", got.Version, got.Steps[0].State)
	}
}

func TestBatchValidationIsAllOrNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coord.wal")

	s := openStore(t, path)
	err := s.Append(
		createdEvent("t1"),
		txn.TxnEvent(txn.EventTxnStarted, "t1", now),
		txn.StepEvent(txn.EventStepSucceeded, "t1", "reserve", now), // invalid
	)
	if err == nil {
		t.Fatal("expected error")
	}
	if _, ok := s.Get("t1"); ok {
		t.Fatal("t1 exists even though its batch was rejected")
	}
	s.Close()

	s = openStore(t, path)
	defer s.Close()
	if len(s.List()) != 0 {
		t.Fatal("rejected batch leaked into the log")
	}
}

func TestDuplicateCreateRejected(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "coord.wal"))
	defer s.Close()

	if err := s.Append(createdEvent("t1")); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(createdEvent("t1")); err == nil {
		t.Fatal("second create should fail")
	}
}

func TestGetReturnsACopy(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "coord.wal"))
	defer s.Close()

	if err := s.Append(createdEvent("t1")); err != nil {
		t.Fatal(err)
	}
	a, _ := s.Get("t1")
	a.Steps[0].State = txn.StepDone // tamper with the snapshot

	b, _ := s.Get("t1")
	if b.Steps[0].State != txn.StepPending {
		t.Fatal("store state was changed through a snapshot")
	}
}
