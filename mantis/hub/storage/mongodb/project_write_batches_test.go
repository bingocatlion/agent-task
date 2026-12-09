// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoProjectBatchCommitsTwoCommandsTogether(t *testing.T) {
	ok := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	insert := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}}
	store, commands := mockTaskStore(t, write, insert, insert, ok)
	store.writeAdmission = true
	two := make([]*projectBatchCommand, 0, 2)
	type requestKey struct{}
	for _, id := range []string{"first", "second"} {
		two = append(two, &projectBatchCommand{
			ctx:  context.WithValue(t.Context(), requestKey{}, id),
			done: make(chan error, 1),
			apply: func(tx context.Context) error {
				if tx.Value(requestKey{}) != id {
					t.Fatal("batch did not preserve the caller's operation context")
				}
				_, err := store.db.Collection(receiptCollection).InsertOne(tx, bson.D{{Key: "_id", Value: id}})
				return err
			},
		})
	}
	if !store.commitProjectBatch(projectID{Tenant: "test", Project: "test"}, two) {
		t.Fatal("a committed batch should give the next writer a chance to enter")
	}
	for _, command := range two {
		if err := <-command.done; err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"update", "insert", "insert", "commitTransaction"}
	if len(*commands) != len(want) {
		t.Fatalf("commands: got %d, want %d", len(*commands), len(want))
	}
	txn := (*commands)[0].Command.Lookup("txnNumber").Int64()
	for i, command := range *commands {
		if command.CommandName != want[i] || command.Command.Lookup("txnNumber").Int64() != txn {
			t.Fatalf("command %d escaped the batch transaction: %v", i, command.Command)
		}
	}
	if (*commands)[3].Command.Lookup("writeConcern", "w").StringValue() != "majority" {
		t.Fatal("batch commit did not use majority write concern")
	}
}

func TestMongoProjectBatchAbortsBeforeRetryingIndividually(t *testing.T) {
	ok := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	store, commands := mockTaskStore(t, write, ok)
	store.writeAdmission = true
	bad := fault("LEASE_LOST", "stale lease")
	replayed := 0
	first := &projectBatchCommand{ctx: t.Context(), done: make(chan error, 1),
		apply: func(context.Context) error { return nil },
		runAlone: func() error {
			if len(*commands) != 2 || (*commands)[1].CommandName != "abortTransaction" {
				t.Fatal("individual retry started before the failed transaction aborted")
			}
			replayed++
			return nil
		},
	}
	second := &projectBatchCommand{ctx: t.Context(), done: make(chan error, 1),
		apply: func(context.Context) error { return bad },
		runAlone: func() error {
			replayed++
			return bad
		},
	}
	if store.commitProjectBatch(projectID{Tenant: "test", Project: "test"}, []*projectBatchCommand{first, second}) {
		t.Fatal("an aborted batch should not delay the next batch")
	}
	if firstErr, secondErr := <-first.done, <-second.done; firstErr != nil || !errors.Is(secondErr, bad) || replayed != 2 {
		t.Fatalf("unexpected individual replay results: %v / %v, retries=%d", firstErr, secondErr, replayed)
	}
}

func TestMongoProjectBatchReconcilesEachReceiptAfterUncertainCommit(t *testing.T) {
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 1}, {Key: "errmsg", Value: "uncertain fixture commit"},
		{Key: "errorLabels", Value: bson.A{unknownTransactionCommit}}}
	rejected := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}, {Key: "errmsg", Value: "fixture cannot confirm"}}
	store, commands := mockTaskStore(t, write, unknown, rejected)
	store.writeAdmission = true
	applied, reconciled := 0, 0
	batch := make([]*projectBatchCommand, 0, 2)
	for range 2 {
		batch = append(batch, &projectBatchCommand{
			ctx:   t.Context(),
			done:  make(chan error, 1),
			apply: func(context.Context) error { applied++; return nil },
			recover: func(err error) error {
				var domain *storage.TaskClaimError
				if !errors.As(err, &domain) || domain.Code != "COMMIT_UNKNOWN" {
					t.Fatalf("readback did not receive the original uncertainty: %v", err)
				}
				reconciled++
				return nil
			},
		})
	}
	if store.commitProjectBatch(projectID{Tenant: "test", Project: "test"}, batch) {
		t.Fatal("an unknown batch commit should not schedule a new wait")
	}
	for _, cmd := range batch {
		if err := <-cmd.done; err != nil {
			t.Fatal(err)
		}
	}
	if applied != 2 || reconciled != 2 || len(*commands) < 3 ||
		(*commands)[1].CommandName != "commitTransaction" || (*commands)[2].CommandName != "commitTransaction" {
		t.Fatalf("uncertain batch was not reconciled per command: applied=%d reconciled=%d commands=%v", applied, reconciled, *commands)
	}
}

func TestMongoProjectBatchCancelBeforeCommitRetriesOnlyLiveCommand(t *testing.T) {
	ok := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	store, commands := mockTaskStore(t, write, ok)
	store.writeAdmission = true
	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	retried := false
	first := &projectBatchCommand{
		ctx: t.Context(), done: make(chan error, 1),
		apply: func(context.Context) error { cancel(); return nil },
		runAlone: func() error {
			if len(*commands) != 2 || (*commands)[1].CommandName != "abortTransaction" {
				t.Fatal("individual retry started before aborting the canceled batch")
			}
			retried = true
			return nil
		},
	}
	second := &projectBatchCommand{
		ctx: canceled, done: make(chan error, 1),
		apply: func(context.Context) error {
			t.Fatal("canceled command ran in the batch")
			return nil
		},
		runAlone: func() error {
			t.Fatal("canceled command was retried")
			return nil
		},
	}
	store.commitProjectBatch(projectID{Tenant: "test", Project: "test"}, []*projectBatchCommand{first, second})
	if firstErr, secondErr := <-first.done, <-second.done; firstErr != nil || !errors.Is(secondErr, context.Canceled) || !retried {
		t.Fatalf("wrong outcomes after cancellation: %v, %v, retried=%t", firstErr, secondErr, retried)
	}
}

func TestMongoProjectBatchTimeoutBeforeCommitPreservesUnavailable(t *testing.T) {
	ok := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	store, commands := mockTaskStore(t, write, ok)
	store.writeAdmission = true
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	_, err := runProjectBatchCommand(ctx, store, projectID{Tenant: "test", Project: "test"}, "keyed-claim", true,
		func(tx context.Context, _ bool) (bool, error) {
			<-tx.Done()
			return false, tx.Err()
		})
	var domain *storage.TaskClaimError
	if !errors.As(err, &domain) || domain.Code != "STORAGE_UNAVAILABLE" {
		t.Fatalf("pre-commit deadline must be unavailable, got %v", err)
	}
	if len(*commands) != 2 || (*commands)[0].CommandName != "update" || (*commands)[1].CommandName != "abortTransaction" {
		t.Fatalf("expected admission and abort, got %v", *commands)
	}
}

func TestMongoProjectBatchServesCommittedReceiptBeforeRetryingContendedWrite(t *testing.T) {
	conflict := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: mongoWriteConflictCode},
		{Key: "errmsg", Value: "fixture conflict"}, {Key: "errorLabels", Value: bson.A{transientTransaction}}}
	ok := bson.D{{Key: "ok", Value: 1}}
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	store, _ := mockTaskStore(t, conflict, ok, write, ok)
	store.writeAdmission = true
	old := &projectBatchCommand{
		ctx: t.Context(), done: make(chan error, 1),
		lookup: func(context.Context) (bool, error) { return true, nil },
		apply: func(context.Context) error {
			t.Fatal("a committed receipt was replayed as a write")
			return nil
		},
	}
	fresh := &projectBatchCommand{
		ctx: t.Context(), done: make(chan error, 1),
		lookup: func(context.Context) (bool, error) { return false, nil },
		apply: func(context.Context) error {
			select {
			case err := <-old.done:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("receipt lookup did not complete ahead of the write retry")
			}
			return nil
		},
	}
	store.commitProjectBatch(projectID{Tenant: "test", Project: "test"}, []*projectBatchCommand{old, fresh})
	if err := <-fresh.done; err != nil {
		t.Fatal(err)
	}
}

func TestMongoProjectBatchMixedKeyedAndLegacyUncertainCommit(t *testing.T) {
	write := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}}
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 1}, {Key: "errmsg", Value: "uncertain fixture commit"},
		{Key: "errorLabels", Value: bson.A{unknownTransactionCommit}}}
	rejected := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}, {Key: "errmsg", Value: "fixture cannot confirm"}}
	store, _ := mockTaskStore(t, write, unknown, rejected)
	store.writeAdmission = true
	scope := projectID{Tenant: "test", Project: "test"}
	store.projectBatches.pending = map[projectID][]*projectBatchCommand{scope: nil}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	type response struct {
		value int
		err   error
	}
	keyed, legacy := make(chan response, 1), make(chan response, 1)
	go func() {
		value, err := runProjectBatchCommand(ctx, store, scope, "keyed", true, func(_ context.Context, recoverOnly bool) (int, error) {
			if recoverOnly {
				return 42, nil
			}
			return 9, nil
		})
		keyed <- response{value, err}
	}()
	go func() {
		value, err := runProjectBatchCommand(ctx, store, scope, "", true, func(_ context.Context, recoverOnly bool) (int, error) {
			if recoverOnly {
				t.Error("the unkeyed command must not guess a receipt")
			}
			return 7, nil
		})
		legacy <- response{value, err}
	}()
	for {
		store.projectBatches.mu.Lock()
		ready := len(store.projectBatches.pending[scope]) == 2
		store.projectBatches.mu.Unlock()
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("both commands did not enter the project batch")
		case <-time.After(time.Millisecond):
		}
	}
	go store.drainProjectBatches(scope)

	if got := <-keyed; got.err != nil || got.value != 42 {
		t.Fatalf("keyed command did not recover its own receipt: %+v", got)
	}
	got := <-legacy
	if got.err == nil || got.err.Error() != "MongoDB could not confirm the transaction" || got.value != 0 {
		t.Fatalf("legacy command changed its no-receipt semantics: %+v", got)
	}
}
