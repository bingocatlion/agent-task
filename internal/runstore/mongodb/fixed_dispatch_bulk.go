// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	mongoDispatchBulkWireVersion = 25 // MongoDB 8.0, verified with the Execution role.
	dispatchBulkCommandHeadroom  = 16 * 1024
)

type fixedDispatchBulkSupport struct {
	maxCommandBytes int
	maxOperations   int
	enabled         atomic.Bool
}

func dispatchBulkSupport(primary executionReplicaPrimary) *fixedDispatchBulkSupport {
	// Leave room for the driver's session, cluster time and wire metadata.
	maxCommandBytes := min(primary.MaxBSONObjectSize, primary.MaxMessageSizeBytes)
	if primary.MaxWireVersion != mongoDispatchBulkWireVersion || maxCommandBytes <= dispatchBulkCommandHeadroom || primary.MaxWriteBatchSize <= 0 {
		return nil
	}
	support := &fixedDispatchBulkSupport{maxCommandBytes: maxCommandBytes - dispatchBulkCommandHeadroom, maxOperations: primary.MaxWriteBatchSize}
	support.enabled.Store(true)
	return support
}

func (s *fixedDispatchBulkSupport) command(database string, entries []dispatchCommand, snapshots []runSnapshot, history []runEntry) bson.Raw {
	operationCount := 2*len(entries) + len(snapshots) + len(history)
	if operationCount > s.maxOperations {
		return nil
	}
	// Avoid marshaling one large command when its existing payloads alone
	// exceed the limit. The old per-collection path supports driver batching.
	payloadBytes := 0
	for _, snapshot := range snapshots {
		payloadBytes += len(snapshot.Payload)
	}
	for _, entry := range history {
		payloadBytes += len(entry.Payload) + len(entry.Body) + len(entry.StreamNode)
	}
	if payloadBytes >= s.maxCommandBytes {
		return nil
	}
	namespaces := bson.A{
		bson.D{{Key: "ns", Value: database + "." + dispatchCommands}},
		bson.D{{Key: "ns", Value: database + "." + runSnapshots}},
		bson.D{{Key: "ns", Value: database + "." + runEntries}},
		bson.D{{Key: "ns", Value: database + "." + dispatchKeys}},
	}
	// Preserve collection order and the original order within each collection.
	operations := make(bson.A, 0, operationCount)
	operations = appendDispatchBulkInserts(operations, 0, entries)
	operations = appendDispatchBulkInserts(operations, 1, snapshots)
	// InsertMany supplies an ObjectID for each history document. Match that
	// behavior when using RunCommand, which does not generate IDs in the driver.
	for _, entry := range history {
		document := struct {
			ID    bson.ObjectID `bson:"_id"`
			Entry runEntry      `bson:",inline"`
		}{ID: bson.NewObjectID(), Entry: entry}
		operations = append(operations, bson.D{{Key: "insert", Value: 2}, {Key: "document", Value: document}})
	}
	operations = appendDispatchBulkInserts(operations, 3, entries)
	command, err := bson.Marshal(bson.D{
		{Key: "bulkWrite", Value: 1}, {Key: "ordered", Value: true}, {Key: "errorsOnly", Value: true},
		{Key: "ops", Value: operations}, {Key: "nsInfo", Value: namespaces},
	})
	if err != nil || len(command) > s.maxCommandBytes {
		return nil
	}
	return bson.Raw(command)
}

func appendDispatchBulkInserts[T any](operations bson.A, namespace int, documents []T) bson.A {
	for _, document := range documents {
		operations = append(operations, bson.D{{Key: "insert", Value: namespace}, {Key: "document", Value: document}})
	}
	return operations
}

type dispatchBulkWriteError struct {
	Index   *int     `bson:"idx"`
	Code    int32    `bson:"code"`
	Message string   `bson:"errmsg"`
	Labels  []string `bson:"errorLabels"`
}

type dispatchBulkWriteResult struct {
	Inserted          int                     `bson:"nInserted"`
	Errors            int                     `bson:"nErrors"`
	Labels            []string                `bson:"errorLabels"`
	WriteConcernError *dispatchBulkWriteError `bson:"writeConcernError"`
	Cursor            struct {
		ID    int64                    `bson:"id"`
		Batch []dispatchBulkWriteError `bson:"firstBatch"`
	} `bson:"cursor"`
}

func (r *RunsRepo) insertFixedDispatchBulk(ctx context.Context, command bson.Raw, commandCount, historyCount int) error {
	var result dispatchBulkWriteResult
	phase := startDispatchPhase(ctx)
	err := r.db.Client().Database("admin").RunCommand(ctx, command).Decode(&result)
	phase.end(dispatchRetryInsert)
	if err != nil {
		var rejected mongo.CommandError
		if errors.As(err, &rejected) && dispatchBulkUnsupported(rejected) {
			r.fixedDispatchBulk.enabled.Store(false)
			// The server rejected the command itself. The transaction runner
			// aborts this attempt before retrying with collection inserts.
			return fmt.Errorf("MongoDB primary rejected fixed dispatch bulkWrite: %w", errWriteRace)
		}
		return err
	}
	return result.check(commandCount, historyCount)
}

func dispatchBulkUnsupported(err mongo.CommandError) bool {
	// MongoDB 7 can parse the experimental command before checking its
	// feature flag. Keep the same downgrade cases as the Hub bulk writer.
	return len(err.Labels) == 0 && (err.Code == 59 || err.Code == 115 ||
		err.Code == 40415 && strings.Contains(err.Message, "'bulkWrite.errorsOnly'"))
}

func (result dispatchBulkWriteResult) check(commandCount, historyCount int) error {
	total := 3*commandCount + historyCount
	if issue := result.WriteConcernError; issue != nil {
		return mongo.CommandError{Code: issue.Code, Message: issue.Message, Labels: append(result.Labels, issue.Labels...)}
	}
	if result.Cursor.ID == 0 && result.Errors == 1 && len(result.Cursor.Batch) == 1 {
		item := result.Cursor.Batch[0]
		serverErr := mongo.CommandError{Code: item.Code, Message: item.Message, Labels: append(result.Labels, item.Labels...)}
		if item.Index != nil && *item.Index >= 0 && *item.Index < total {
			index := *item.Index
			if index < commandCount && result.Inserted == index && mongo.IsDuplicateKeyError(serverErr) {
				return errors.Join(errWriteRace, serverErr)
			}
			if index >= commandCount && index < 2*commandCount {
				return fmt.Errorf("insert initial MongoDB runs: %w", serverErr)
			}
		}
		return serverErr
	}
	if result.Cursor.ID != 0 || result.Errors != 0 || len(result.Cursor.Batch) != 0 ||
		result.Inserted != total || len(result.Labels) != 0 {
		return mongo.CommandError{Message: "MongoDB did not apply every fixed dispatch bulk insert", Labels: result.Labels}
	}
	return nil
}
