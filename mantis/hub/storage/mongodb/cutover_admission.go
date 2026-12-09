// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"hash/crc32"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const (
	tenantWriteCollection = "tenant_write_lanes"
	tenantWriteLanes      = 9 // Lane 0 covers tenant-wide operations.
	tenantWriteOpen       = "writable"
	tenantWriteFrozen     = "frozen"
	tenantWriteSealed     = "sealed"
)

type mongoWriteLaneID struct {
	Tenant string `bson:"tenant"`
	Lane   int    `bson:"lane"`
}

type mongoWriteLane struct {
	ID            mongoWriteLaneID `bson:"_id"`
	Phase         string           `bson:"phase"`
	Epoch         int64            `bson:"epoch"`
	Operation     string           `bson:"operation"`
	LastCancelled string           `bson:"last_cancelled"`
	Revision      int64            `bson:"revision"`
}

func tenantWriteLane(scope projectID) mongoWriteLaneID {
	lane := 0
	if scope.Project != "" {
		lane = 1 + int(crc32.ChecksumIEEE([]byte(scope.Project))%(tenantWriteLanes-1))
	}
	return mongoWriteLaneID{Tenant: scope.Tenant, Lane: lane}
}

// quietHeartbeatLane avoids the project's mutation lane while remaining fenced by tenant freeze.
func quietHeartbeatLane(project projectID, task string) mongoWriteLaneID {
	lane := tenantWriteLane(project)
	const projectLanes = tenantWriteLanes - 1
	offset := 1 + int(crc32.ChecksumIEEE([]byte(task))%(projectLanes-1))
	lane.Lane = 1 + (lane.Lane-1+offset)%projectLanes
	return lane
}

func tenantWriteScope(tenant string) projectID { return projectID{Tenant: tenant} }

func (s *Store) initializeTenantWriteLanes(ctx context.Context, tenant string) error {
	return s.insertTenantWriteLanes(ctx, TenantWriteFreeze{Tenant: tenant, Phase: tenantWriteOpen, Epoch: 1})
}

func (s *Store) insertTenantWriteLanes(ctx context.Context, state TenantWriteFreeze) error {
	lanes := make([]mongoWriteLane, tenantWriteLanes)
	for i := range lanes {
		lanes[i] = mongoWriteLane{ID: mongoWriteLaneID{Tenant: state.Tenant, Lane: i}, Phase: state.Phase, Epoch: state.Epoch, Operation: state.Operation}
	}
	_, err := s.db.Collection(tenantWriteCollection).InsertMany(ctx, lanes)
	return err
}

func (row mongoWriteLane) valid(id mongoWriteLaneID) bool {
	return row.ID == id && identifier.MatchString(id.Tenant) && id.Lane >= 0 && id.Lane < tenantWriteLanes &&
		row.Epoch > 0 && row.Revision >= 0 && ((row.Phase == tenantWriteOpen && row.Operation == "" &&
		(row.LastCancelled == "" || identifier.MatchString(row.LastCancelled))) ||
		((row.Phase == tenantWriteFrozen || row.Phase == tenantWriteSealed) && identifier.MatchString(row.Operation) && row.LastCancelled == ""))
}

func (s *Store) admitTenantWrite(ctx context.Context, id mongoWriteLaneID) error {
	filter := bson.D{{Key: "_id", Value: id}, {Key: "phase", Value: tenantWriteOpen},
		{Key: "operation", Value: ""}, {Key: "epoch", Value: bson.D{{Key: "$gt", Value: 0}}},
		{Key: "revision", Value: bson.D{{Key: "$gte", Value: 0}, {Key: "$lt", Value: int64(math.MaxInt64)}}}}
	collection := s.db.Collection(tenantWriteCollection)
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "revision", Value: int64(1)}}}})
	if err != nil {
		return err
	}
	if result.MatchedCount == 1 {
		return nil
	}
	row, found, err := s.readTenantWriteLane(ctx, id)
	if err != nil {
		return err
	}
	if !found || (row.Phase != tenantWriteFrozen && row.Phase != tenantWriteSealed) {
		return errors.New("MongoDB tenant write admission is missing or inconsistent")
	}
	return fault("STORAGE_FROZEN", "This MongoDB tenant is frozen for storage cutover.")
}

func (s *Store) readTenantWriteLane(ctx context.Context, id mongoWriteLaneID) (mongoWriteLane, bool, error) {
	var row mongoWriteLane
	err := s.db.Collection(tenantWriteCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, false, nil
	}
	if err == nil && !row.valid(id) {
		return row, false, errors.New("MongoDB tenant write lane has invalid metadata")
	}
	return row, err == nil, err
}

// runTenantMutation takes the admission write in the same transaction as the
// domain changes. MongoDB retries the entire callback on a write conflict.
func runTenantMutation[T any](ctx context.Context, s *Store, scope projectID, requestID string, apply func(context.Context) (T, error)) (T, error) {
	return runTransaction(ctx, s.db.Client(), requestID, guardedTenantWrite(s, tenantWriteLane(scope), apply))
}

var errMutationReceiptUnconfirmed = errors.New("the original MongoDB mutation receipt could not be confirmed")

// runTenantMutationWithReceipt uses a fresh snapshot for uncertain keyed commits
// and replays blocked by the cutover fence.
// The recovery callback must only recheck authority and read committed evidence.
func runTenantMutationWithReceipt[T any](ctx context.Context, s *Store, scope projectID, requestID string,
	apply func(context.Context, bool) (T, error),
) (T, error) {
	out, err := runTenantMutation(ctx, s, scope, requestID, func(ctx context.Context) (T, error) {
		return apply(ctx, false)
	})
	return recoverTenantMutationReceipt(ctx, s, requestID, out, err, func(ctx context.Context) (T, error) {
		return apply(ctx, true)
	})
}

// runTenantMutationWithContendedReceipt checks the original receipt once if a
// transient conflict aborts the write attempt. A new request keeps the ordinary retry path.
// Recovery should report LEASE_LOST only when the original receipt or lease is definitively stale.
// Additional terminal faults must represent definitive results of the read-only check.
func runTenantMutationWithContendedReceipt[T any](ctx context.Context, s *Store, scope projectID, requestID string,
	apply func(context.Context, bool) (T, error), additionalTerminalFaults ...string,
) (T, error) {
	if requestID == "" {
		return runTenantMutation(ctx, s, scope, "", func(ctx context.Context) (T, error) {
			return apply(ctx, false)
		})
	}
	write := guardedTenantWrite(s, tenantWriteLane(scope), func(ctx context.Context) (T, error) {
		return apply(ctx, false)
	})
	readback := func(ctx context.Context) (T, error) { return apply(ctx, true) }
	out, err := executeTransaction(ctx, s.db.Client(), requestID, true, false, write, func(ctx context.Context) (T, bool, error) {
		return resolveContendedReceipt(ctx, s, readback, additionalTerminalFaults)
	})
	return recoverTenantMutationReceipt(ctx, s, requestID, out, err, readback)
}

func resolveContendedReceipt[T any](ctx context.Context, s *Store, readback func(context.Context) (T, error),
	additionalTerminalFaults []string,
) (T, bool, error) {
	prior, found, readErr := lookupTenantMutationReceipt(ctx, s, readback)
	var rejected *storage.TaskClaimError
	if errors.As(readErr, &rejected) {
		switch rejected.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT", "LEASE_LOST":
			return prior, false, rejected
		}
		if slices.Contains(additionalTerminalFaults, rejected.Code) {
			return prior, false, rejected
		}
	}
	return prior, found, nil
}

func lookupTenantMutationReceipt[T any](ctx context.Context, s *Store, readback func(context.Context) (T, error)) (T, bool, error) {
	type lookupResult struct {
		value T
		found bool
	}
	ctx = context.WithValue(ctx, mongoReceiptRecovery{}, true)
	prior, err := runReadSnapshot(ctx, s.db.Client(), func(ctx context.Context) (lookupResult, error) {
		value, err := readback(ctx)
		if errors.Is(err, errMutationReceiptUnconfirmed) {
			return lookupResult{}, nil
		}
		return lookupResult{value: value, found: true}, err
	})
	return prior.value, prior.found, err
}

// recoverTenantMutationReceipt confirms the original write without repeating it.
func recoverTenantMutationReceipt[T any](ctx context.Context, s *Store, requestID string, out T, err error,
	readback func(context.Context) (T, error),
) (T, error) {
	var rejectedWrite *storage.TaskClaimError
	if requestID == "" || ctx.Err() != nil || !errors.As(err, &rejectedWrite) {
		return out, err
	}
	if rejectedWrite.Code != "COMMIT_UNKNOWN" && rejectedWrite.Code != "STORAGE_FROZEN" {
		return out, err
	}
	recovered, readErr := runReceiptSnapshot(ctx, s.db.Client(), readback)
	if readErr == nil {
		return recovered, nil
	}
	var rejected *storage.TaskClaimError
	if errors.As(readErr, &rejected) {
		switch rejected.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return out, rejected
		case "LEASE_LOST", "NOT_FOUND":
			if rejectedWrite.Code == "COMMIT_UNKNOWN" {
				return out, rejected
			}
		}
	}
	return out, err
}

func runSingleTenantMutation[T any](ctx context.Context, s *Store, scope projectID, requestID string, apply func(context.Context) (T, error)) (T, error) {
	return runSingleTransaction(ctx, s.db.Client(), requestID, guardedTenantWrite(s, tenantWriteLane(scope), apply))
}

type mongoMutationEntered struct{}
type mongoReceiptRecovery struct{}

func readingMongoReceipt(ctx context.Context) bool {
	recovering, _ := ctx.Value(mongoReceiptRecovery{}).(bool)
	return recovering
}

func (s *Store) readOnlyTransaction(ctx context.Context) bool {
	admitted, _ := ctx.Value(mongoMutationEntered{}).(bool)
	snapshot, _ := ctx.Value(mongoSnapshotRead{}).(bool)
	return snapshot || readingMongoReceipt(ctx) || (s.writeAdmission && !admitted)
}

func guardedTenantWrite[T any](s *Store, lane mongoWriteLaneID, apply func(context.Context) (T, error)) func(context.Context) (T, error) {
	if !s.writeAdmission {
		return apply
	}
	return func(ctx context.Context) (T, error) {
		var empty T
		if err := s.admitTenantWrite(ctx, lane); err != nil {
			if storage.WriteConflictTiming(ctx) != nil && isMongoWriteConflict(err) {
				return empty, mongoAdmissionError{err}
			}
			return empty, err
		}
		return apply(context.WithValue(ctx, mongoMutationEntered{}, true))
	}
}
