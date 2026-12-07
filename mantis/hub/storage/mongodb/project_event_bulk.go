// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	mongoProjectEventBulkWireVersion = 25 // MongoDB 8.0 introduced cross-collection bulkWrite.
	mongoCommandNotFound             = 59
	mongoCommandNotSupported         = 115
	mongoIDLUnknownField             = 40415
)

var errRetryProjectEventWithoutBulk = errors.New("MongoDB primary does not support the batched project event command")

func (s *Store) enableProjectEventBulk() {
	s.bulkProjectEvents = new(atomic.Bool)
	s.bulkProjectEvents.Store(true)
}

func (s *Store) canBulkWriteProjectEvent(ctx context.Context) bool {
	retry, _ := ctx.Value(retryableMongoTransaction{}).(bool)
	return retry && s.bulkProjectEvents != nil && s.bulkProjectEvents.Load()
}

// Use the command response so the transaction runner sees server retry labels.
func (s *Store) writeCombinedProjectEvent(ctx context.Context, project projectID, update bson.D, row eventDocument) error {
	command := bson.D{{Key: "bulkWrite", Value: 1}, {Key: "ordered", Value: true}, {Key: "errorsOnly", Value: true},
		{Key: "ops", Value: bson.A{
			bson.D{{Key: "update", Value: 0}, {Key: "filter", Value: bson.D{{Key: "_id", Value: project}}}, {Key: "updateMods", Value: update}},
			bson.D{{Key: "insert", Value: 1}, {Key: "document", Value: row}},
		}},
		{Key: "nsInfo", Value: bson.A{
			bson.D{{Key: "ns", Value: s.db.Name() + "." + projectCollection}},
			bson.D{{Key: "ns", Value: s.db.Name() + "." + eventCollection}},
		}},
	}
	var result struct {
		Matched  int64    `bson:"nMatched"`
		Inserted int64    `bson:"nInserted"`
		Errors   int64    `bson:"nErrors"`
		Labels   []string `bson:"errorLabels"`
		Cursor   struct {
			ID    int64 `bson:"id"`
			Batch []struct {
				Code    int32    `bson:"code"`
				Message string   `bson:"errmsg"`
				Labels  []string `bson:"errorLabels"`
			} `bson:"firstBatch"`
		} `bson:"cursor"`
	}
	if err := s.db.Client().Database("admin").RunCommand(ctx, command).Decode(&result); err != nil {
		var rejected mongo.CommandError
		if errors.As(err, &rejected) && projectEventBulkUnsupported(rejected) {
			// A new primary may have a lower wire version than the one seen
			// at startup. Abort this transaction before using the legacy path.
			s.bulkProjectEvents.Store(false)
			return errRetryProjectEventWithoutBulk
		}
		return err
	}
	if len(result.Cursor.Batch) != 0 {
		first := result.Cursor.Batch[0]
		return mongo.CommandError{Code: first.Code, Message: first.Message, Labels: append(result.Labels, first.Labels...)}
	}
	if result.Errors != 0 || result.Cursor.ID != 0 || result.Matched != 1 || result.Inserted != 1 {
		return errors.New("MongoDB did not publish the fenced project cursor and event")
	}
	return nil
}

func projectEventBulkUnsupported(err mongo.CommandError) bool {
	// MongoDB 7 parses the experimental command before checking its feature flag.
	return err.Code == mongoCommandNotFound || err.Code == mongoCommandNotSupported ||
		(err.Code == mongoIDLUnknownField && strings.Contains(err.Message, "'bulkWrite.errorsOnly'"))
}
