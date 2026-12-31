// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	nodeEntry      = "node"
	eventEntry     = "event"
	artifactEntry  = "artifact"
	telemetryEntry = "telemetry"
	logEntry       = "log"
)

type runSnapshot struct {
	LeaseState      runLeaseState    `bson:",inline"`
	ID              string           `bson:"_id"`
	ProjectID       string           `bson:"project_id"`
	ParentRunID     string           `bson:"parent_run_id"`
	WorkspaceRunID  string           `bson:"workspace_run_id"`
	Access          *runAccessFields `bson:"access,omitempty"`
	AdmissionBucket string           `bson:"admission_bucket"`
	AdmissionState  string           `bson:"admission_state"`
	FixedFirstClaim bool             `bson:"fixed_first_claim,omitempty"`
	IssueDeletionID string           `bson:"issue_deletion_id,omitempty"`
	Payload         []byte           `bson:"payload"`
	HasNodeMap      bool             `bson:"has_node_map"`
	HasEventList    bool             `bson:"has_event_list"`
	NodeCount       int              `bson:"node_count"`
	EventCount      int              `bson:"event_count"`
	ArtifactCount   int              `bson:"artifact_count"`
	WriteRevision   int              `bson:"write_revision,omitempty"`
	Control         *runControl      `bson:"control,omitempty"`
	QueueEnteredAt  time.Time        `bson:"queue_entered_at,omitempty"`
	QueueKind       string           `bson:"queue_kind,omitempty"`
	Timeline        timelineCounters `bson:"timeline"`
}

type runControl struct {
	Cancel bool `bson:"cancel"`
	Pause  bool `bson:"pause"`
}

type runEntry struct {
	RunID      string         `bson:"run_id"`
	Kind       string         `bson:"kind"`
	Position   int64          `bson:"position"`
	Key        string         `bson:"key"`
	Payload    []byte         `bson:"payload"`
	Body       []byte         `bson:"body,omitempty"`
	BlobID     string         `bson:"blob_id,omitempty"`
	Timeline   *entryTimeline `bson:"timeline,omitempty"`
	StreamNode []byte         `bson:"stream_node,omitempty"`
}

func checkInitialRun(run domain.Run, dispatch runstore.Dispatch) error {
	if run.ExecutionContext.ProjectID != dispatch.ProjectID {
		return errors.New("run project does not match its MongoDB dispatch")
	}
	if run.Status != "running" || run.IsWorkspace() || run.WorkflowID == domain.FreeCollaborationWorkflowID ||
		run.ExecutionContext.ParentRunID != "" || run.UsesConversationWorkspace() ||
		run.ExecutionContext.ExecutionRunnerID == "" || run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto {
		return errors.New("MongoDB dispatch requires a new top-level fixed-target LOOP run")
	}
	if len(run.Artifacts) != 0 || len(run.Logs) != 0 || len(run.Telemetry) != 0 {
		return errors.New("new MongoDB dispatch cannot contain existing logs, telemetry or artifacts")
	}
	return nil
}

// dispatchAdmissionSnapshot summarizes the combined queue and held slots for
// one exact admission scope within the current transaction callback.
type dispatchAdmissionSnapshot struct {
	bucket       string
	limit        int
	autoProjects []string
	queued       bool
	held         int64
}

func (s dispatchAdmissionSnapshot) matches(bucket string, limit int, autoProjects []string) bool {
	return s.bucket != "" && s.bucket == bucket && s.limit == limit && slices.Equal(s.autoProjects, autoProjects)
}

func (s dispatchAdmissionSnapshot) canHold() bool {
	return !s.queued && (s.limit == 0 || s.held < int64(s.limit))
}

func (s *dispatchAdmissionSnapshot) recordInsert(state string) {
	if state == "queued" {
		s.queued = true
	} else if s.limit > 0 {
		s.held++
	}
}

func (r *RunsRepo) readDispatchAdmission(ctx context.Context, bucket string, limit int, autoProjects []string) (dispatchAdmissionSnapshot, error) {
	snapshot := dispatchAdmissionSnapshot{bucket: bucket, limit: limit, autoProjects: autoProjects}
	snapshots := r.db.Collection(runSnapshots)
	err := snapshots.FindOne(ctx, dispatchQueueFilter(bucket, autoProjects),
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return dispatchAdmissionSnapshot{}, err
	}
	snapshot.queued = err == nil
	if !snapshot.queued && limit > 0 {
		snapshot.held, err = snapshots.CountDocuments(ctx, admissionFilter(bucket, "held"), options.Count().SetLimit(int64(limit)))
		if err != nil {
			return dispatchAdmissionSnapshot{}, err
		}
	}
	return snapshot, nil
}

func dispatchQueueFilter(bucket string, autoProjects []string) bson.D {
	queue := admissionFilter(bucket, "queued")
	if len(autoProjects) == 0 {
		return queue
	}
	// Slot admission only needs to know whether either queue has work.
	// The scheduler still chooses the oldest compatible head.
	return bson.D{{Key: "$or", Value: bson.A{queue, autoQueueFilter(autoProjects)}}}
}

func dispatchAutoProjects(runner domain.Runner) []string {
	if runner.OwnerUserID > 0 && slices.ContainsFunc(runner.SharedProjectIDs, func(id string) bool { return id != "" }) {
		return runner.SharedProjectIDs
	}
	return nil
}

// The fixed bulk dispatcher already holds this gate in the same transaction.
// Each lookup keeps its original indexed filter and bound. A queued head
// short-circuits the held count before a later member can take a slot.
func (r *RunsRepo) readFixedBatchAdmission(ctx context.Context, bucket string, limit int, autoProjects []string) (dispatchAdmissionSnapshot, error) {
	queue := mongo.Pipeline{
		{{Key: "$match", Value: dispatchQueueFilter(bucket, autoProjects)}},
		{{Key: "$limit", Value: int64(1)}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	}
	heldFilter := append(admissionFilter(bucket, "held"), bson.E{Key: "$expr", Value: "$$queueEmpty"})
	held := mongo.Pipeline{
		{{Key: "$match", Value: heldFilter}},
		{{Key: "$limit", Value: int64(limit)}},
		{{Key: "$count", Value: "count"}},
	}
	queueEmpty := bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$size", Value: "$waiting"}}, 0}}}
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: idFilter(bucket)}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: runSnapshots}, {Key: "pipeline", Value: queue}, {Key: "as", Value: "waiting"},
		}}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: runSnapshots}, {Key: "let", Value: bson.D{{Key: "queueEmpty", Value: queueEmpty}}},
			{Key: "pipeline", Value: held}, {Key: "as", Value: "held"},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "waiting", Value: 1}, {Key: "held", Value: 1}}}},
	}
	rows, err := r.db.Collection(admissionGates).Aggregate(ctx, pipeline)
	if err != nil {
		return dispatchAdmissionSnapshot{}, err
	}
	var result []struct {
		Waiting []bson.Raw `bson:"waiting"`
		Held    []struct {
			Count int64 `bson:"count"`
		} `bson:"held"`
	}
	if err := rows.All(ctx, &result); err != nil {
		return dispatchAdmissionSnapshot{}, err
	}
	if len(result) != 1 {
		return dispatchAdmissionSnapshot{}, errors.New("MongoDB dispatch admission gate was not found after locking")
	}
	snapshot := dispatchAdmissionSnapshot{bucket: bucket, limit: limit, autoProjects: autoProjects, queued: len(result[0].Waiting) != 0}
	if len(result[0].Held) != 0 {
		snapshot.held = result[0].Held[0].Count
	}
	return snapshot, nil
}

// admitDispatch runs after the caller obtains the quota bucket lock.
func (r *RunsRepo) admitDispatch(ctx context.Context, run *domain.Run, policy dispatchAdmission, batch *dispatchAdmissionSnapshot) error {
	if err := checkAdmissionPolicy(*run, policy); err != nil {
		return err
	}
	autoProjects := dispatchAutoProjects(policy.Runner)
	var observed dispatchAdmissionSnapshot
	if batch != nil && batch.matches(policy.Bucket, policy.Limit, autoProjects) {
		observed = *batch
	} else {
		var err error
		observed, err = r.readDispatchAdmission(ctx, policy.Bucket, policy.Limit, autoProjects)
		if err != nil {
			return err
		}
		if batch != nil {
			*batch = observed
		}
	}
	run.ConcurrencyExempt = policy.ConcurrencyExempt
	run.AdmissionState = "held"
	if observed.canHold() {
		return nil
	}
	run.Status, run.AdmissionState = "queued", "queued"
	run.QueueEnteredAt = run.UpdatedAt
	run.OwnerInstanceID, run.LeaseUntil = "", time.Time{}
	run.CancelRequested, run.PauseRequested = false, false
	run.Events = slices.Clone(run.Events)
	for i := range run.Events {
		if run.Events[i].Type == "run.started" {
			run.Events[i].Type = "run.queued"
			run.Events[i].Message = "等待平台执行机器可用运行名额"
			if policy.Bucket != runstore.PlatformAdmissionBucketKey {
				run.Events[i].Message = "等待执行机器可用运行名额"
			}
		}
	}
	return nil
}

func admissionFilter(bucket, state string) bson.D {
	return bson.D{{Key: "admission_bucket", Value: bucket}, {Key: "admission_state", Value: state}}
}

func encodeRunHeader(run domain.Run) ([]byte, error) {
	run.Nodes, run.Events, run.Artifacts, run.Logs, run.Telemetry = nil, nil, nil, nil, nil
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
	run.WorkspaceHost, run.WorkspaceRoot, run.WorkspaceCleanedAt = "", "", time.Time{}
	return json.Marshal(run)
}

func encodeRunSnapshot(run domain.Run, bucket string) (runSnapshot, error) {
	payload, err := encodeRunHeader(run)
	if err != nil {
		return runSnapshot{}, fmt.Errorf("encode initial MongoDB run: %w", err)
	}
	queueKind := ""
	if run.Status == "queued" && validAutoQueueBucket(bucket) {
		queueKind = domain.ExecutionPoolProjectAuto
	}
	return runSnapshot{
		ID: run.ID, ProjectID: run.ExecutionContext.ProjectID, ParentRunID: run.ExecutionContext.ParentRunID,
		WorkspaceRunID:  run.ExecutionContext.WorkspaceRunID,
		AdmissionBucket: bucket, AdmissionState: run.AdmissionState,
		FixedFirstClaim: bucket != "" && run.OwnerInstanceID == "" && (run.Status == "running" || run.Status == "queued"),
		Access:          accessFieldsForRun(run.Kind, run.ExecutionContext.IssueID, run.ExecutionContext.ResponsibleUserID),
		LeaseState: runLeaseState{
			Status: run.Status, Lease: persistedLease{run.OwnerInstanceID, run.Generation, run.LeaseUntil},
			WorkspaceHost: run.WorkspaceHost, WorkspaceRoot: run.WorkspaceRoot, WorkspaceCleanedAt: run.WorkspaceCleanedAt,
		},
		Payload: payload, HasNodeMap: run.Nodes != nil, HasEventList: run.Events != nil,
		NodeCount: len(run.Nodes), EventCount: len(run.Events), WriteRevision: run.Revision,
		Control:        &runControl{Cancel: run.CancelRequested, Pause: run.PauseRequested},
		QueueEnteredAt: run.QueueEnteredAt, QueueKind: queueKind, Timeline: timelineCountersFor(run),
	}, nil
}

func encodeInitialRunEntries(run domain.Run) ([]runEntry, error) {
	// Keep the graph and timeline out of the run header so the snapshot does
	// not grow with the number of nodes or events.
	entries := make([]runEntry, 0, len(run.Nodes)+len(run.Events))
	for i, key := range slices.Sorted(maps.Keys(run.Nodes)) {
		entry, err := encodeNode(run.ID, key, int64(i), run.Nodes[key])
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	for i, event := range run.Events {
		entry, err := encodeEntry(run.ID, eventEntry, int64(i), event.ID, event)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (r *RunsRepo) insertRun(ctx context.Context, run domain.Run, bucket string) error {
	snapshot, err := encodeRunSnapshot(run, bucket)
	if err != nil {
		return err
	}
	if _, err := r.db.Collection(runSnapshots).InsertOne(ctx, snapshot); err != nil {
		return fmt.Errorf("insert initial MongoDB run: %w", err)
	}
	entries, err := encodeInitialRunEntries(run)
	if err != nil {
		return err
	}
	return insertEntries(ctx, r.db.Collection(runEntries), entries)
}

func (r *RunsRepo) readRun(ctx context.Context, id string, view runView) (domain.Run, error) {
	var snapshot runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id)).Decode(&snapshot); err != nil {
		return domain.Run{}, err
	}
	run, err := snapshot.decodeHeader()
	if err != nil {
		return domain.Run{}, err
	}
	if err := r.loadRunEntries(ctx, &run, snapshot, view); err != nil {
		return domain.Run{}, err
	}
	if view == runState {
		for i := range run.Artifacts {
			if err := r.hydrateArtifact(ctx, &run.Artifacts[i]); err != nil {
				return domain.Run{}, err
			}
		}
	}
	return run, nil
}

func (snapshot runSnapshot) decodeHeader() (domain.Run, error) {
	var run domain.Run
	if err := json.Unmarshal(snapshot.Payload, &run); err != nil {
		return domain.Run{}, fmt.Errorf("decode MongoDB run %q: %w", snapshot.ID, err)
	}
	if run.ID != snapshot.ID || run.ExecutionContext.ProjectID != snapshot.ProjectID ||
		run.AdmissionState != snapshot.AdmissionState || run.Status != snapshot.LeaseState.Status ||
		snapshot.Control != nil && (run.CancelRequested != snapshot.Control.Cancel || run.PauseRequested != snapshot.Control.Pause) {
		return domain.Run{}, fmt.Errorf("inconsistent MongoDB run projection for %q", snapshot.ID)
	}
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = snapshot.LeaseState.Lease.Owner, snapshot.LeaseState.Lease.Generation, snapshot.LeaseState.Lease.Until
	run.WorkspaceHost, run.WorkspaceRoot, run.WorkspaceCleanedAt = snapshot.LeaseState.WorkspaceHost, snapshot.LeaseState.WorkspaceRoot, snapshot.LeaseState.WorkspaceCleanedAt
	return run, nil
}

type runView int

const (
	nodesOnly runView = iota
	runProgress
	runState
	streamView
)

func (r *RunsRepo) loadRunEntries(ctx context.Context, run *domain.Run, snapshot runSnapshot, view runView) error {
	if snapshot.HasNodeMap {
		run.Nodes = make(map[string]*domain.NodeRun)
	}
	kinds := []string{nodeEntry}
	hasArtifacts := view != nodesOnly
	hasEvents := view == runProgress || view == runState
	if hasArtifacts {
		kinds = append(kinds, artifactEntry)
	}
	if hasEvents {
		kinds = append(kinds, eventEntry)
		if snapshot.HasEventList {
			run.Events = []domain.RunEvent{}
		}
	}
	filter := bson.D{{Key: "run_id", Value: run.ID}, {Key: "kind", Value: bson.D{{Key: "$in", Value: kinds}}}}
	order := bson.D{{Key: "kind", Value: 1}, {Key: "position", Value: 1}}
	opts := options.Find().SetSort(order)
	if view == streamView {
		node := bson.D{{Key: "$eq", Value: bson.A{"$kind", nodeEntry}}}
		payload := bson.D{{Key: "$cond", Value: bson.A{node, "$stream_node", "$payload"}}}
		opts.SetProjection(bson.D{
			{Key: "run_id", Value: 1}, {Key: "kind", Value: 1},
			{Key: "position", Value: 1}, {Key: "key", Value: 1}, {Key: "blob_id", Value: 1},
			{Key: "payload", Value: payload},
		})
	} else {
		projection := bson.D{{Key: "stream_node", Value: 0}, {Key: "timeline", Value: 0}}
		if view != runState {
			projection = append(projection, bson.E{Key: "body", Value: 0})
		}
		opts.SetProjection(projection)
	}
	entries, err := r.db.Collection(runEntries).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer entries.Close(ctx)
	for entries.Next(ctx) {
		var row runEntry
		if err := entries.Decode(&row); err != nil {
			return err
		}
		if err := decodeEntry(run, row); err != nil {
			return err
		}
	}
	if err := entries.Err(); err != nil {
		return err
	}
	if len(run.Nodes) != snapshot.NodeCount ||
		hasEvents && len(run.Events) != snapshot.EventCount ||
		hasArtifacts && len(run.Artifacts) != snapshot.ArtifactCount {
		return fmt.Errorf("incomplete MongoDB run projection for %q", run.ID)
	}
	run.ArtifactCount = snapshot.ArtifactCount
	return nil
}

func decodeEntry(run *domain.Run, row runEntry) error {
	switch row.Kind {
	case nodeEntry:
		if run.Nodes == nil || row.Position != int64(len(run.Nodes)) {
			return fmt.Errorf("inconsistent node projection for run %q", run.ID)
		}
		var node *domain.NodeRun
		if err := json.Unmarshal(row.Payload, &node); err != nil {
			return err
		}
		run.Nodes[row.Key] = node
	case eventEntry:
		if run.Events == nil || row.Position != int64(len(run.Events)) {
			return fmt.Errorf("inconsistent event projection for run %q", run.ID)
		}
		var event domain.RunEvent
		if err := json.Unmarshal(row.Payload, &event); err != nil {
			return err
		}
		run.Events = append(run.Events, event)
	case artifactEntry:
		if row.Position != int64(len(run.Artifacts)) {
			return fmt.Errorf("inconsistent artifact projection for run %q", run.ID)
		}
		artifact, err := decodeArtifact(row)
		if err != nil {
			return err
		}
		run.Artifacts = append(run.Artifacts, artifact)
	default:
		return fmt.Errorf("unknown projection kind %q for run %q", row.Kind, run.ID)
	}
	return nil
}
