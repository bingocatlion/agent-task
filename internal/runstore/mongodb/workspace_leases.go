// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	workspaceCheckpoints      = "execution_workspace_checkpoints"
	workspaceUseTerm          = 15 * time.Minute
	workspaceHeartbeatTimeout = 45 * time.Second
	workspaceSaveTokenPrefix  = "save:"
	workspaceArchiveSizeLimit = 512 << 20
)

type workspaceCheckpointDoc struct {
	RunID           string        `bson:"_id"`
	Archive         *assetFileRef `bson:"archive,omitempty"`
	LastUsedAt      time.Time     `bson:"last_used_at"`
	SavedAt         *time.Time    `bson:"saved_at,omitempty"`
	FollowUp        bool          `bson:"follow_up"`
	Error           string        `bson:"error,omitempty"`
	SaveFailures    int           `bson:"save_failures,omitempty"`
	SaveRetryAt     *time.Time    `bson:"save_retry_at,omitempty"`
	LeaseToken      string        `bson:"lease_token,omitempty"`
	LeaseUntil      *time.Time    `bson:"lease_until,omitempty"`
	LeaseRenewedAt  *time.Time    `bson:"lease_renewed_at,omitempty"`
	LeaseGeneration int           `bson:"lease_generation"`
	RestoreStatus   string        `bson:"restore_status,omitempty"`
	RestoreStarted  *time.Time    `bson:"restore_started,omitempty"`
	RestoreError    string        `bson:"restore_error,omitempty"`
	ReleasedAt      *time.Time    `bson:"released_at,omitempty"`
	DeletionClaimed bool          `bson:"deletion_claimed,omitempty"`
}

func (item workspaceCheckpointDoc) checkpoint() runstore.WorkspaceCheckpoint {
	out := runstore.WorkspaceCheckpoint{
		RunID: item.RunID, LastUsedAt: item.LastUsedAt, SavedAt: item.SavedAt, FollowUp: item.FollowUp, Error: item.Error,
		SaveFailures: item.SaveFailures, SaveRetryAt: item.SaveRetryAt, LeaseToken: item.LeaseToken,
		LeaseUntil: item.LeaseUntil, LeaseRenewedAt: item.LeaseRenewedAt, RestoreStatus: item.RestoreStatus,
		RestoreStarted: item.RestoreStarted, RestoreError: item.RestoreError, ReleasedAt: item.ReleasedAt,
	}
	if item.Archive != nil {
		out.ArchiveID, out.ArchiveBytes, out.ArchiveChunks, out.SHA256 =
			item.Archive.ID.Hex(), item.Archive.Size, item.Archive.parts(), item.Archive.SHA256
	}
	return out
}

func (item workspaceCheckpointDoc) leased(now time.Time) bool {
	return item.LeaseToken != "" && item.LeaseUntil != nil && item.LeaseUntil.After(now)
}

func (item workspaceCheckpointDoc) leasedForRun(generation int, now time.Time) bool {
	return item.LeaseGeneration == generation && item.leased(now)
}

func (item workspaceCheckpointDoc) holds(token string, generation int, now time.Time) bool {
	return token != "" && item.LeaseToken == token && item.leasedForRun(generation, now)
}

func (item *workspaceCheckpointDoc) clearLease() {
	item.LeaseToken, item.LeaseUntil, item.LeaseRenewedAt, item.LeaseGeneration, item.DeletionClaimed = "", nil, nil, 0, false
}

func (r *RunsRepo) readWorkspaceCheckpoint(ctx context.Context, id string) (workspaceCheckpointDoc, error) {
	var item workspaceCheckpointDoc
	err := r.db.Collection(workspaceCheckpoints).FindOne(ctx, idFilter(id)).Decode(&item)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return workspaceCheckpointDoc{}, nil
	}
	return item, err
}

func (r *RunsRepo) storeWorkspaceCheckpoint(ctx context.Context, item workspaceCheckpointDoc) error {
	_, err := r.db.Collection(workspaceCheckpoints).ReplaceOne(ctx, idFilter(item.RunID), item, options.Replace().SetUpsert(true))
	if mongo.IsDuplicateKeyError(err) {
		return errWriteRace
	}
	return err
}

func (r *RunsRepo) WorkspaceCheckpoint(runID string) (runstore.WorkspaceCheckpoint, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	item, err := r.readWorkspaceCheckpoint(ctx, runID)
	if err == nil && item.LeaseToken != "" {
		generation, err := r.workspaceRunGeneration(ctx, runID)
		if err != nil {
			return runstore.WorkspaceCheckpoint{}, false
		}
		if generation != item.LeaseGeneration {
			item.clearLease()
		}
	}
	return item.checkpoint(), err == nil && item.RunID != ""
}

func (r *RunsRepo) workspaceRunGeneration(ctx context.Context, runID string) (int, error) {
	var run struct {
		Lease persistedLease `bson:"lease"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "lease.generation", Value: 1}})
	err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(runID), opts).Decode(&run)
	return run.Lease.Generation, err
}

func (r *RunsRepo) CheckpointWorkspaceRunIDs() []string {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	ids, _ := r.workspaceCheckpointIDs(ctx, bson.D{})
	return ids
}

func (r *RunsRepo) activeWorkspaceLeaseIDs(ctx context.Context) ([]string, error) {
	filter := bson.D{{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}}}
	return r.workspaceCheckpointIDs(ctx, filter)
}

func (r *RunsRepo) workspaceCheckpointIDs(ctx context.Context, filter bson.D) ([]string, error) {
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}})
	rows, err := r.db.Collection(workspaceCheckpoints).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var entries []struct {
		ID string `bson:"_id"`
	}
	if err := rows.All(ctx, &entries); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	return ids, nil
}

type workspaceLeaseMode int

const (
	workspaceForeground workspaceLeaseMode = iota
	workspaceSOPPreparation
	workspaceBackground
	workspaceRestore
)

type workspaceLeaseGrant struct {
	token, previous string
}

func (r *RunsRepo) BeginWorkspaceUsePreemptingSave(runID string, now time.Time) (string, string, error) {
	grant, err := r.beginWorkspaceLease(runID, now, workspaceForeground)
	return grant.token, grant.previous, err
}

func (r *RunsRepo) BeginSOPWorkspacePreparation(runID string, now time.Time) (string, string, error) {
	grant, err := r.beginWorkspaceLease(runID, now, workspaceSOPPreparation)
	return grant.token, grant.previous, err
}

func (r *RunsRepo) BeginWorkspaceCheckpointSave(runID string, now time.Time) (string, error) {
	grant, err := r.beginWorkspaceLease(runID, now, workspaceBackground)
	return grant.token, err
}

func (r *RunsRepo) BeginWorkspaceRestore(runID string, now time.Time) (string, error) {
	grant, err := r.beginWorkspaceLease(runID, now, workspaceRestore)
	return grant.token, err
}

func (r *RunsRepo) beginWorkspaceLease(runID string, usedAt time.Time, mode workspaceLeaseMode) (workspaceLeaseGrant, error) {
	token := rand.Text()
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (workspaceLeaseGrant, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if err != nil {
			return workspaceLeaseGrant{}, err
		}
		if snapshot.IssueDeletionID != "" {
			return workspaceLeaseGrant{}, runstore.ErrWorkspaceInUse
		}
		if run.IsWorkspace() && mode != workspaceSOPPreparation {
			busy, err := r.hasWorkspaceConsumers(ctx, runID, false, "running")
			if err != nil {
				return workspaceLeaseGrant{}, err
			}
			if busy {
				return workspaceLeaseGrant{}, runstore.ErrWorkspaceInUse
			}
		}
		item, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil {
			return workspaceLeaseGrant{}, err
		}
		unfinished := item.RestoreStatus == "failed" || item.RestoreStatus == "restoring"
		if mode == workspaceRestore && run.WorkspaceCleanedAt.IsZero() && !unfinished {
			return workspaceLeaseGrant{}, nil
		}
		now := snapshot.LeaseState.LeaseReadAt
		if mode == workspaceBackground && item.SaveRetryAt != nil && item.SaveRetryAt.After(now) {
			return workspaceLeaseGrant{}, runstore.ErrWorkspaceCheckpointBackoff
		}
		grant := workspaceLeaseGrant{token: token}
		if item.leasedForRun(run.Generation, now) {
			if (mode != workspaceForeground && mode != workspaceSOPPreparation) || !strings.HasPrefix(item.LeaseToken, workspaceSaveTokenPrefix) {
				return workspaceLeaseGrant{}, runstore.ErrWorkspaceInUse
			}
			grant.previous = item.LeaseToken
		} else if item.LeaseGeneration != run.Generation && strings.HasPrefix(item.LeaseToken, workspaceSaveTokenPrefix) {
			grant.previous = item.LeaseToken
		}
		if item.RunID == "" {
			item.RunID = runID
			item.LastUsedAt = run.UpdatedAt
		}
		if mode != workspaceBackground && usedAt.After(item.LastUsedAt) || item.LastUsedAt.IsZero() {
			item.LastUsedAt = usedAt.UTC()
		}
		if mode == workspaceRestore {
			item.RestoreStatus, item.RestoreStarted, item.RestoreError = "restoring", &now, ""
		} else if item.RestoreStatus == "restoring" {
			item.RestoreStatus, item.RestoreError = "failed", runstore.WorkspaceRestoreInterrupted
		}
		until := now.Add(workspaceUseTerm)
		item.LeaseToken, item.LeaseUntil, item.LeaseRenewedAt = token, &until, &now
		item.LeaseGeneration, item.DeletionClaimed = run.Generation, false
		return grant, r.storeWorkspaceCheckpoint(ctx, item)
	})
}

// changeWorkspace fences checkpoint updates and run placement with the same
// run-row lock used by graph writes, workspace cleanup, and run deletion.
func (r *RunsRepo) changeWorkspace(ctx context.Context, runID string, apply func(context.Context, domain.Run, *workspaceCheckpointDoc, time.Time) error) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if err != nil {
			return struct{}{}, err
		}
		item, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil {
			return struct{}{}, err
		}
		item.RunID = runID
		if err := apply(ctx, run, &item, snapshot.LeaseState.LeaseReadAt); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, r.storeWorkspaceCheckpoint(ctx, item)
	})
	return err
}

func (r *RunsRepo) HandoffWorkspaceUseToSave(runID, token string, usedAt time.Time) (string, error) {
	if token == "" || strings.HasPrefix(token, workspaceSaveTokenPrefix) {
		return "", runstore.ErrWorkspaceInUse
	}
	next := workspaceSaveTokenPrefix + token
	err := r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) || item.DeletionClaimed {
			return runstore.ErrWorkspaceInUse
		}
		item.LeaseToken, item.SaveRetryAt = next, &now
		if usedAt.After(item.LastUsedAt) {
			item.LastUsedAt = usedAt.UTC()
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return next, nil
}

func (r *RunsRepo) RenewWorkspaceUse(runID, token string, _ time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) {
			return runstore.ErrWorkspaceInUse
		}
		until := now.Add(workspaceUseTerm)
		item.LeaseUntil, item.LeaseRenewedAt = &until, &now
		return nil
	})
}

func (r *RunsRepo) FinishWorkspaceUse(runID, token string, usedAt time.Time, archive []byte, saveError string) error {
	if archive != nil {
		return r.saveWorkspaceCheckpoint(runID, token, usedAt, bytes.NewReader(archive), true)
	}
	return r.FinishWorkspaceCheckpointSave(runID, token, usedAt, time.Now().UTC(), saveError)
}

func (r *RunsRepo) FinishWorkspaceCheckpointSave(runID, token string, idleSince, attemptedAt time.Time, saveError string) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) {
			return runstore.ErrWorkspaceInUse
		}
		item.clearLease()
		if idleSince.After(item.LastUsedAt) {
			item.LastUsedAt = idleSince.UTC()
		}
		if saveError != "" {
			item.Error, item.SaveFailures = saveError, min(item.SaveFailures+1, 12)
			delay := min(5*time.Minute*time.Duration(1<<uint(item.SaveFailures-1)), 6*time.Hour)
			retry := attemptedAt.UTC().Add(delay)
			item.SaveRetryAt = &retry
		}
		return nil
	})
}

func (r *RunsRepo) ReleaseAbandonedWorkspaceUse(runID, token string, _ time.Time) (bool, error) {
	if strings.TrimSpace(runID) == "" || token == "" || strings.HasPrefix(token, workspaceSaveTokenPrefix) {
		return false, nil
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (bool, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		item, err := r.readWorkspaceCheckpoint(ctx, runID)
		now := snapshot.LeaseState.LeaseReadAt
		if err != nil || !item.holds(token, run.Generation, now) || item.DeletionClaimed {
			return false, err
		}
		renewed := item.LeaseUntil.Add(-workspaceUseTerm)
		if item.LeaseRenewedAt != nil {
			renewed = *item.LeaseRenewedAt
		}
		if renewed.After(now.Add(-workspaceHeartbeatTimeout)) {
			return false, nil
		}
		item.clearLease()
		err = r.storeWorkspaceCheckpoint(ctx, item)
		return err == nil, err
	})
}

func (r *RunsRepo) ReleaseWorkspace(runID string, usedAt time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, _ domain.Run, item *workspaceCheckpointDoc, _ time.Time) error {
		if item.LastUsedAt.IsZero() {
			item.LastUsedAt = usedAt.UTC()
		}
		at := usedAt.UTC()
		if item.ReleasedAt == nil || at.After(*item.ReleasedAt) {
			item.ReleasedAt = &at
		}
		return nil
	})
}

func (r *RunsRepo) TouchWorkspaceUse(runID string, usedAt time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, _ time.Time) error {
		if !run.WorkspaceCleanedAt.IsZero() {
			return runstore.ErrWorkspaceInUse
		}
		if usedAt.After(item.LastUsedAt) {
			item.LastUsedAt = usedAt.UTC()
		}
		item.FollowUp = true
		return nil
	})
}

func (r *RunsRepo) MarkWorkspaceFollowUp(runID, token string, usedAt time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) {
			return runstore.ErrWorkspaceInUse
		}
		if usedAt.After(item.LastUsedAt) {
			item.LastUsedAt = usedAt.UTC()
		}
		item.FollowUp = true
		return nil
	})
}
