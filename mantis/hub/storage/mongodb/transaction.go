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
	"mantis.local/mantis/hub/storage"
)

const taskTransactionTimeout = 10 * time.Second

func snapshotTransaction() *options.TransactionOptionsBuilder {
	return options.Transaction().SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())
}

// runTransaction lets the driver retry transient transactions and ambiguous commits.
// The callback performs only database operations so it can be retried safely.
func runTransaction[T any](ctx context.Context, client *mongo.Client, requestID string, apply func(context.Context) (T, error)) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	session, err := client.StartSession()
	if err != nil {
		return zero, errors.New("could not start the MongoDB transaction session")
	}
	defer session.EndSession(ctx)
	ready := false
	out, err := session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		value, err := apply(ctx)
		ready = err == nil
		return value, err
	}, snapshotTransaction())
	if err == nil {
		return out.(T), nil
	}
	return zero, resolveTransactionError(ctx, requestID, ready, err)
}

// runSingleTransaction never replays callbacks that have external side effects.
func runSingleTransaction[T any](ctx context.Context, client *mongo.Client, requestID string, apply func(context.Context) (T, error)) (T, error) {
	var zero, result T
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	session, err := client.StartSession()
	if err != nil {
		return zero, probeError(ctx, "Could not start the MongoDB transaction session")
	}
	defer session.EndSession(ctx)
	ready := false
	err = mongo.WithSession(ctx, session, func(ctx context.Context) error {
		if err := session.StartTransaction(snapshotTransaction()); err != nil {
			return err
		}
		next, err := apply(ctx)
		if err != nil {
			return err
		}
		result = next
		ready = true
		return session.CommitTransaction(ctx)
	})
	if err != nil {
		return zero, resolveTransactionError(ctx, requestID, ready, err)
	}
	return result, nil
}

// resolveTransactionError distinguishes a rejected callback from an ambiguous keyed commit.
func resolveTransactionError(ctx context.Context, requestID string, ready bool, err error) error {
	var server mongo.ServerError
	if requestID != "" && ready && (mongo.IsNetworkError(err) || mongo.IsTimeout(err) || ctx.Err() != nil ||
		(errors.As(err, &server) && server.HasErrorLabel("UnknownTransactionCommitResult"))) {
		return fault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return publicTransactionError(ctx, err)
}

// publicTransactionError preserves domain faults without exposing raw database diagnostics.
func publicTransactionError(ctx context.Context, err error) error {
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) {
		return domain
	}
	return probeError(ctx, "MongoDB could not complete the transaction")
}
