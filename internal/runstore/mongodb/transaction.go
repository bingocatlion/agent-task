// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

var errWriteRace = errors.New("concurrent MongoDB execution write")

const operationTimeout = 15 * time.Second

// MongoDB 8.0 is the verified baseline for nontransactional snapshot
// commands on the execution replica. Older deployments retain the existing
// read-only transactions.
const mongoSnapshotReadWireVersion = 25

func readExecutionSnapshot[T any](ctx context.Context, client *mongo.Client, read func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	session, err := client.StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		var zero T
		return zero, err
	}
	defer session.EndSession(ctx)
	return read(mongo.NewSessionContext(ctx, session))
}

// transaction retries a known aborted transaction. An unknown commit result
// retries the same commit only. If its deadline expires, a caller can reconcile
// the result by sending the original dispatch key.
func transaction[T any](ctx context.Context, client *mongo.Client, apply func(context.Context) (T, error)) (T, error) {
	return transactionWithWriteConcern(ctx, client, writeconcern.Majority(), apply)
}

func transactionWithWriteConcern[T any](ctx context.Context, client *mongo.Client, concern *writeconcern.WriteConcern,
	apply func(context.Context) (T, error),
) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	session, err := client.StartSession()
	if err != nil {
		return zero, err
	}
	defer session.EndSession(ctx)

	opts := options.Transaction().
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(concern)
	tx := mongo.NewSessionContext(ctx, session)
	backoff := 2 * time.Millisecond
	timing := dispatchRetryTiming(ctx)
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if err := session.StartTransaction(opts); err != nil {
			return zero, err
		}
		var started time.Time
		if timing != nil {
			started = time.Now()
		}
		result, err := apply(tx)
		if timing != nil {
			timing.body += time.Since(started)
		}
		if err != nil {
			abortCtx, cancelAbort := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = session.AbortTransaction(abortCtx)
			cancelAbort()
		} else {
			if timing != nil {
				started = time.Now()
			}
			err = commit(ctx, session)
			if timing != nil {
				timing.commit += time.Since(started)
			}
			if err == nil {
				return result, nil
			}
			dispatchOperationError(ctx, dispatchRetryCommit, err)
		}
		if !mongoErrorLabel(err, "TransientTransactionError") && !errors.Is(err, errWriteRace) {
			return zero, err
		}
		if timing != nil {
			timing.identifyConflict(err)
		}
		if err := waitForRetry(ctx, &backoff); err != nil {
			return zero, err
		}
	}
}

func commit(ctx context.Context, session *mongo.Session) error {
	backoff := 2 * time.Millisecond
	timing := dispatchRetryTiming(ctx)
	for {
		var started time.Time
		if timing != nil {
			started = time.Now()
		}
		err := session.CommitTransaction(ctx)
		if !mongoErrorLabel(err, "UnknownTransactionCommitResult") {
			return err
		}
		if err := waitForRetry(ctx, &backoff); err != nil {
			return err
		}
		if timing != nil {
			timing.commitRetry += time.Since(started)
		}
	}
}

func mongoErrorLabel(err error, label string) bool {
	var serverError mongo.ServerError
	return errors.As(err, &serverError) && serverError.HasErrorLabel(label)
}

func waitForRetry(ctx context.Context, backoff *time.Duration) error {
	timer := time.NewTimer(*backoff)
	defer timer.Stop()
	*backoff = min(*backoff*2, 50*time.Millisecond)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
