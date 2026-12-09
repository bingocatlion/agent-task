// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

func TestMongoTransactionCancellationBeforeCommitIsNotAmbiguous(t *testing.T) {
	store, commands := mockTaskStore(t, findTasksReply(taskCollection), mongoWriteAccepted())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := runTransaction(ctx, store.db.Client(), "keyed-command", func(tx context.Context) (bool, error) {
		_, err := store.db.Collection(taskCollection).Find(tx, bson.D{})
		cancel()
		return true, err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("callback canceled before any commit attempt: got %v, want context cancellation", err)
	}
	for _, command := range *commands {
		if command.CommandName == "commitTransaction" {
			t.Fatal("the canceled callback attempted to commit")
		}
	}
}

func TestMongoCommitTimeoutWithNoRequestIDKeepsTheGenericFailure(t *testing.T) {
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture timed-out commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	store, commands := mockTaskStore(t, findTasksReply(taskCollection), unknown, mongoWriteAccepted())
	_, err := runTransaction(t.Context(), store.db.Client(), "", func(tx context.Context) (bool, error) {
		_, err := store.db.Collection(taskCollection).Find(tx, bson.D{})
		return true, err
	})
	var public *storage.TaskClaimError
	if err == nil || errors.As(err, &public) {
		t.Fatalf("an unkeyed and unconfirmed commit must preserve the generic failure: %v", err)
	}
	if len(*commands) != 3 || (*commands)[1].CommandName != "commitTransaction" || (*commands)[2].CommandName != "abortTransaction" {
		t.Fatalf("expected one commit attempt and session cleanup, got %d commands", len(*commands))
	}
}

func TestMongoTransactionRetriesCommitWithoutReplayingTheCallback(t *testing.T) {
	unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 1}, {Key: "errmsg", Value: "unknown fixture commit"},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	store, commands := mockTaskStore(t, findTasksReply(taskCollection), unknown, mongoWriteAccepted())
	callbacks := 0
	out, err := runTransaction(t.Context(), store.db.Client(), "keyed-command", func(tx context.Context) (int, error) {
		callbacks++
		cursor, err := store.db.Collection(taskCollection).Find(tx, bson.D{})
		if err != nil {
			return 0, err
		}
		return 7, cursor.Close(tx)
	})
	if err != nil || out != 7 || callbacks != 1 || len(*commands) != 3 ||
		(*commands)[1].CommandName != "commitTransaction" || (*commands)[2].CommandName != "commitTransaction" {
		t.Fatalf("expected one callback and two commits, got %d callbacks, %d commands and result %d: %v",
			callbacks, len(*commands), out, err)
	}
}

func TestMongoWriteConflictBacksOffBeforeReplaying(t *testing.T) {
	store, _ := mockTaskStore(t)
	conflict := mongo.CommandError{Code: 112, Labels: []string{transientTransaction}}
	start := time.Now()
	attempts := 0
	waits := make(map[storage.WriteConflictPhase]int)
	var totalWait time.Duration
	ctx := storage.WithWriteConflictTiming(t.Context(), func(phase storage.WriteConflictPhase, wait time.Duration) {
		waits[phase]++
		totalWait += wait
	})
	value, err := runTransaction(ctx, store.db.Client(), "", func(context.Context) (int, error) {
		attempts++
		if attempts <= 3 {
			return 0, mongoAdmissionError{conflict}
		}
		if attempts <= 6 {
			return 0, conflict
		}
		return 42, nil
	})
	if err != nil || value != 42 || attempts != 7 {
		t.Fatalf("write conflict did not replay successfully: value=%d attempts=%d err=%v", value, attempts, err)
	}
	if spent := time.Since(start); spent < 20*time.Millisecond {
		t.Fatalf("six write conflicts replayed without backoff in %v", spent)
	}
	if waits[storage.WriteConflictAdmission] != 3 || waits[storage.WriteConflictMutation] != 3 || len(waits) != 2 || totalWait <= 0 || totalWait > time.Since(start) {
		t.Fatalf("expected three waits in each retry phase, got %v in %v", waits, totalWait)
	}
}
