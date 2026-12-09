// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
)

const (
	taskTransactionTimeout    = 10 * time.Second
	transactionAbortTimeout   = time.Second
	transientTransaction      = "TransientTransactionError"
	unknownTransactionCommit  = "UnknownTransactionCommitResult"
	mongoWriteConflictCode    = 112
	initialWriteConflictDelay = 4 * time.Millisecond
	maxWriteConflictDelay     = 32 * time.Millisecond
)

func snapshotTransaction() *options.TransactionOptionsBuilder {
	return options.Transaction().SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())
}

// runTransaction can repeat the callback, which must perform only transactional database operations.
func runTransaction[T any](ctx context.Context, client *mongo.Client, requestID string, apply func(context.Context) (T, error)) (T, error) {
	return executeTransaction(ctx, client, requestID, true, false, apply, nil)
}

// runSingleTransaction never replays callbacks that have external side effects.
func runSingleTransaction[T any](ctx context.Context, client *mongo.Client, requestID string, apply func(context.Context) (T, error)) (T, error) {
	return executeTransaction(ctx, client, requestID, false, false, apply, nil)
}

type mongoSnapshotRead struct{}

// runReadSnapshot pins a majority-committed timestamp outside a transaction.
// Its callback must only read from the database.
func runReadSnapshot[T any](ctx context.Context, client *mongo.Client, read func(context.Context) (T, error)) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	session, err := client.StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return zero, errors.New("could not start the MongoDB read snapshot")
	}
	defer session.EndSession(ctx)
	snapshot := context.WithValue(mongo.NewSessionContext(ctx, session), mongoSnapshotRead{}, true)
	out, err := read(snapshot)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return zero, publicTransactionError(ctx, err)
	}
	return out, nil
}

// runReceiptSnapshot closes a read-only receipt check without a commit request.
func runReceiptSnapshot[T any](ctx context.Context, client *mongo.Client, read func(context.Context) (T, error)) (T, error) {
	ctx = context.WithValue(ctx, mongoReceiptRecovery{}, true)
	return executeTransaction(ctx, client, "", true, true, read, nil)
}

type retryableMongoTransaction struct{}

type mongoAdmissionError struct{ error }

func (err mongoAdmissionError) Unwrap() error { return err.error }

// executeTransaction uses one deadline for database commands and commit retries.
// An uncommitted transaction gets a short, independent cleanup window.
func executeTransaction[T any](ctx context.Context, client *mongo.Client, requestID string, retry, readOnly bool,
	apply func(context.Context) (T, error), readAfterConflict func(context.Context) (T, bool, error),
) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	session, err := client.StartSession()
	if err != nil {
		return zero, errors.New("could not start the MongoDB transaction session")
	}
	defer func() {
		// A timed-out commit can leave an active transaction in the driver.
		// EndSession can clean it up without changing the reported uncertainty.
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), transactionAbortTimeout)
		defer stop()
		session.EndSession(cleanup)
	}()
	tx := context.WithValue(mongo.NewSessionContext(ctx, session), retryableMongoTransaction{}, retry)
	backoff := initialWriteConflictDelay
	maxBackoff := maxWriteConflictDelay
	if batched, _ := ctx.Value(projectBatchRetryKey{}).(bool); batched {
		// Each Hub already limits a project to one active batch. Let contenders
		// retry sooner after a completed project write releases the fence.
		maxBackoff = projectBatchWriterYield
	}
	for ctx.Err() == nil {
		if err := session.StartTransaction(snapshotTransaction()); err != nil {
			return zero, publicTransactionError(ctx, err)
		}
		result, err := apply(tx)
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			abort, done := context.WithTimeout(context.WithoutCancel(tx), transactionAbortTimeout)
			_ = session.AbortTransaction(abort)
			done()
			if retry && ctx.Err() == nil && errors.Is(err, errRetryProjectEventWithoutBulk) {
				continue
			}
			if retry && ctx.Err() == nil && !mongo.IsTimeout(err) && hasMongoLabel(err, transientTransaction) {
				if readAfterConflict != nil {
					prior, found, readErr := readAfterConflict(ctx)
					readAfterConflict = nil
					if found || readErr != nil {
						return prior, readErr
					}
				}
				phase := storage.WriteConflictMutation
				var admission mongoAdmissionError
				if errors.As(err, &admission) {
					phase = storage.WriteConflictAdmission
				}
				waitAfterWriteConflict(ctx, err, &backoff, maxBackoff, phase)
				continue
			}
			return zero, publicTransactionError(ctx, err)
		}
		if readOnly {
			// EndSession aborts the active read-only transaction after the snapshot is consumed.
			return result, nil
		}
		if err = commitTransaction(tx, session, retry); err == nil {
			return result, nil
		}
		if retry && ctx.Err() == nil && !ambiguousMongoCommit(err) && hasMongoLabel(err, transientTransaction) {
			waitAfterWriteConflict(ctx, err, &backoff, maxBackoff, storage.WriteConflictCommit)
			continue
		}
		return zero, commitTransactionError(ctx, requestID, err)
	}
	return zero, publicTransactionError(ctx, ctx.Err())
}

func isMongoWriteConflict(err error) bool {
	var server mongo.ServerError
	return errors.As(err, &server) && server.HasErrorCode(mongoWriteConflictCode)
}

// waitAfterWriteConflict spaces retries that would compete for the same hot records.
func waitAfterWriteConflict(ctx context.Context, err error, backoff *time.Duration, maxBackoff time.Duration, phase storage.WriteConflictPhase) {
	if !isMongoWriteConflict(err) {
		return
	}
	if observe := storage.WriteConflictTiming(ctx); observe != nil {
		started := time.Now()
		defer func() { observe(phase, time.Since(started)) }()
	}
	half := *backoff / 2
	timer := time.NewTimer(half + rand.N(half))
	defer timer.Stop()
	*backoff = min(*backoff*2, maxBackoff)
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// commitTransaction retries only the commit after an uncertain reply.
func commitTransaction(ctx context.Context, session *mongo.Session, retry bool) error {
	var earlier error
	for {
		err := session.CommitTransaction(ctx)
		if err == nil {
			return nil
		}
		if !retry || ctx.Err() != nil || mongo.IsTimeout(err) || !hasMongoLabel(err, unknownTransactionCommit) {
			if earlier != nil {
				return errors.Join(earlier, err)
			}
			return err
		}
		earlier = err
	}
}

// ambiguousMongoCommit recognizes transport failures and unknown commit replies.
func ambiguousMongoCommit(err error) bool {
	return mongo.IsNetworkError(err) || mongo.IsTimeout(err) || hasMongoLabel(err, unknownTransactionCommit)
}

// hasMongoLabel inspects driver errors without exposing their raw diagnostics.
func hasMongoLabel(err error, label string) bool {
	var marked mongo.LabeledError
	return errors.As(err, &marked) && marked.HasErrorLabel(label)
}

// commitTransactionError preserves the original request key when a commit could have succeeded.
func commitTransactionError(ctx context.Context, requestID string, err error) error {
	if ctx.Err() != nil || ambiguousMongoCommit(err) {
		if requestID != "" {
			return fault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
		}
		return probeError(ctx, "MongoDB could not confirm the transaction")
	}
	return publicTransactionError(ctx, err)
}

// publicTransactionError preserves domain faults without exposing raw database diagnostics.
func publicTransactionError(ctx context.Context, err error) error {
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) {
		return domain
	}
	if ctx.Err() == context.Canceled || errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if ctx.Err() == context.DeadlineExceeded || mongo.IsTimeout(err) || mongo.IsNetworkError(err) {
		return fault("STORAGE_UNAVAILABLE", "MongoDB could not complete the request within the storage budget.")
	}
	return probeError(ctx, "MongoDB could not complete the transaction")
}
