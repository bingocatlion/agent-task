// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// recoverMongoCutoverCommit confirms the operation only on the original
// physical database and only if its matching receipt is readable.
func recoverMongoCutoverCommit[T any](ctx context.Context, s *Store, targetID string, result T, commitErr error,
	readReceipt func(context.Context) (T, error)) (T, error) {
	var uncertain *storage.TaskClaimError
	if !errors.As(commitErr, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return result, commitErr
	}
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	physicalID, err := s.freezeSourceID(ctx)
	if err != nil || physicalID != targetID {
		return result, commitErr
	}
	ctx, end, err := s.startMongoCutoverSnapshot(ctx, targetID)
	if err != nil {
		return result, commitErr
	}
	defer end()
	confirmed, err := readReceipt(ctx)
	if err != nil {
		return result, commitErr
	}
	return confirmed, nil
}

func (s *Store) startMongoCutoverSnapshot(ctx context.Context, targetID string) (context.Context, func(), error) {
	session, err := s.db.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return nil, nil, probeError(ctx, "MongoDB return verification session could not be started")
	}
	scope := mongoReturnVerification{store: s, session: session, targetID: targetID}
	scoped := context.WithValue(mongo.NewSessionContext(ctx, session), mongoReturnVerificationKey{}, scope)
	return scoped, func() { session.EndSession(ctx) }, nil
}
