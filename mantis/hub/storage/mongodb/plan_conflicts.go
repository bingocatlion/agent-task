// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	planConflictCollection = "plan_import_conflicts"
	planConflictContent    = "import-conflict-message/v1"
	maxPlanConflictRows    = 100
	maxPlanConflictMessage = 4096
)

type planConflictDocument struct {
	ID                planResourceID `bson:"_id"`
	Phase             string         `bson:"phase"`
	SourceID          string         `bson:"source_id"`
	Code              string         `bson:"code"`
	Content           []byte         `bson:"content"`
	LastSeen          time.Time      `bson:"last_seen"`
	LastSeenSubmillis int            `bson:"last_seen_submillis,omitempty"`
}

// RecordRuntimePlanConflict saves protected conflict details and reopens a reviewed item on a new observation.
func (s *Store) RecordRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token, change string, in storage.PlanImportConflict) error {
	if !validProjectKey(key) || !identifier.MatchString(change) || !identifier.MatchString(in.ID) ||
		!validConflictDetails(in.Phase, in.SourceID, in.Code) || !validConflictMessage(in.Message) {
		return fault("VALIDATION", "Supply a valid change and OpenSpec import conflict.")
	}
	var sealed []byte
	_, err := runPlanCommandWithRecovery(ctx, s, key, token, in.ID, func(ctx context.Context, _ storage.RuntimeActor, project projectState, replayOnly bool) (struct{}, error) {
		var result struct{}
		id := planResourceID{Plan: planID{Scope: project.ID, Change: change}, Reference: in.ID}
		collection := s.db.Collection(planConflictCollection)
		filter := bson.D{{Key: "_id", Value: id}}
		if replayOnly {
			if len(sealed) == 0 {
				return result, errMutationReceiptUnconfirmed
			}
			// An audit decision retains the envelope. A new observation replaces it.
			err := collection.FindOne(ctx, append(filter, bson.E{Key: "content", Value: sealed}),
				options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
			if errors.Is(err, mongo.ErrNoDocuments) {
				err = errMutationReceiptUnconfirmed
			}
			return result, err
		}
		binding := conflictContentBinding(in.Phase, in.SourceID, in.Code)
		var err error
		sealed, err = s.sealPlanBytes(id, planConflictContent, binding, []byte(in.Message))
		if err != nil {
			return result, err
		}
		update := bson.D{
			{Key: "$set", Value: bson.D{{Key: "content", Value: sealed}, {Key: "last_seen", Value: project.LeaseClock}}},
			{Key: "$unset", Value: bson.D{{Key: "reviewed_at", Value: ""}, {Key: "reviewed_by", Value: ""},
				{Key: planLastSeenSubmillisField, Value: ""}, {Key: planReviewedSubmillisField, Value: ""}}},
		}
		coordinates := append(filter, bson.E{Key: "phase", Value: in.Phase},
			bson.E{Key: "source_id", Value: in.SourceID}, bson.E{Key: "code", Value: in.Code})
		_, err = collection.UpdateOne(ctx, coordinates, update, options.UpdateOne().SetUpsert(true))
		if mongo.IsDuplicateKeyError(err) && !hasMongoLabel(err, transientTransaction) {
			return result, fault("CONFLICT", "The OpenSpec conflict ID already identifies a different observation.")
		}
		return result, err
	})
	return err
}

// ListRuntimePlanConflicts returns the newest pending conflicts in the requested change within the Owner transaction.
func (s *Store) ListRuntimePlanConflicts(ctx context.Context, key storage.ProjectKey, token, change string) ([]storage.PlanImportConflict, error) {
	if !validProjectKey(key) || !identifier.MatchString(change) {
		return nil, fault("VALIDATION", "A valid project and change are required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.PlanImportConflict, error) {
		_, project, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		filter := append(projectTaskFilter(project.ID), bson.E{Key: "_id.change", Value: change}, bson.E{Key: "reviewed_at", Value: nil})
		query := options.Find().SetLimit(maxPlanConflictRows).
			SetSort(bson.D{{Key: "last_seen", Value: -1}, {Key: planLastSeenSubmillisField, Value: -1}, {Key: "_id.reference", Value: -1}})
		rows, err := findRuntimeRows[planConflictDocument](ctx, s.db.Collection(planConflictCollection), filter, query)
		if err != nil {
			return nil, err
		}
		return s.openPlanConflicts(ctx, planID{Scope: project.ID, Change: change}, rows)
	})
}

// ReviewRuntimePlanConflict preserves the original reviewer and timestamp until a later observation reopens the conflict.
func (s *Store) ReviewRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token string, in storage.ReviewPlanImportConflictInput) error {
	if !validProjectKey(key) || (in.RequestID != "" && in.Project != key.Project) || !identifier.MatchString(in.Change) || !identifier.MatchString(in.ID) {
		return fault("VALIDATION", "Supply a valid project, change and conflict ID.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	_, err := runOwnerPlanCommandWithRecovery(ctx, s, key, token, in.RequestID, func(ctx context.Context, actor storage.RuntimeActor, project projectState, replayOnly bool) (bool, error) {
		err := in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, replayOnly, func() error {
			conflict := planResourceID{Plan: planID{Scope: project.ID, Change: in.Change}, Reference: in.ID}
			update := mongo.Pipeline{{{Key: "$set", Value: bson.D{
				{Key: "reviewed_at", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$reviewed_at", project.LeaseClock}}}},
				{Key: "reviewed_by", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$reviewed_by", bson.D{{Key: "$literal", Value: actor.ID}}}}}},
			}}}}
			collection := s.db.Collection(planConflictCollection)
			if in.RequestID == "" {
				res, err := collection.UpdateByID(ctx, conflict, update)
				if err == nil && res.MatchedCount == 0 {
					err = fault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
				}
				return err
			}
			var before archivedPlanConflict
			err := collection.FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: conflict}}, update).Decode(&before)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return fault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
			}
			if err == nil && before.ReviewedAt == nil {
				err = s.appendLeaseEvent(ctx, &project, "", actor.ID, storage.PlanConflictReviewEvent, "")
			}
			return err
		})
		return err == nil, err
	})
	return err
}

// openPlanConflicts validates row scope and the committed tag for each key used in this page.
func (s *Store) openPlanConflicts(ctx context.Context, plan planID, rows []planConflictDocument) ([]storage.PlanImportConflict, error) {
	out := make([]storage.PlanImportConflict, 0, len(rows))
	keys := make(map[string]bool)
	for _, row := range rows {
		if row.ID.Plan != plan || !identifier.MatchString(row.ID.Reference) || row.LastSeen.IsZero() ||
			!validConflictDetails(row.Phase, row.SourceID, row.Code) || len(row.Content) > maxPlanConflictMessage+128 {
			return nil, errors.New("MongoDB OpenSpec conflict has invalid coordinates")
		}
		if s.contentKeys == nil {
			return nil, fault("VALIDATION", "MongoDB plan storage requires an explicit shared content keyring.")
		}
		keyID, err := storage.ContentEnvelopeKeyID(row.Content)
		if err != nil {
			return nil, err
		}
		if !keys[keyID] {
			if err := s.verifyProjectContentKey(ctx, planContentKeyCollection, planContentNamespace(plan.Scope), plan.Scope, keyID, false); err != nil {
				return nil, err
			}
			keys[keyID] = true
		}
		binding := conflictContentBinding(row.Phase, row.SourceID, row.Code)
		raw, err := s.openPlanBytes(row.ID, planConflictContent, binding, row.Content)
		if err != nil {
			return nil, err
		}
		message := string(raw)
		clear(raw)
		if !validConflictMessage(message) {
			return nil, errors.New("MongoDB OpenSpec conflict message is invalid")
		}
		lastSeen, err := restoreTimelineTime(row.LastSeen, row.LastSeenSubmillis)
		if err != nil {
			return nil, err
		}
		out = append(out, storage.PlanImportConflict{ID: row.ID.Reference, Phase: row.Phase, SourceID: row.SourceID,
			Code: row.Code, Message: message, LastSeen: lastSeen})
	}
	return out, nil
}

// validConflictDetails accepts the known import phases and reviewable business conflicts.
func validConflictDetails(phase, source, code string) bool {
	return (phase == "preview" || phase == "apply") && (source == "" || identifier.MatchString(source)) &&
		(code == "CONFLICT" || code == "VERSION_CONFLICT" || code == "DEPENDENCY_CYCLE")
}

// validConflictMessage bounds the public diagnostic stored for review.
func validConflictMessage(message string) bool {
	return len(message) > 0 && len(message) <= maxPlanConflictMessage && storage.ValidTaskText(message)
}

// conflictContentBinding prevents changing the visible diagnostic metadata without invalidating the message.
func conflictContentBinding(phase, source, code string) string {
	return phase + "\x00" + source + "\x00" + code
}
