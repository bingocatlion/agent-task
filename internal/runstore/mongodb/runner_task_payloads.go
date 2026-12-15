// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	runnerTaskPayloadManifests = "execution_runner_task_payload_manifests"
	runnerPayloadPartBytes     = 1 << 20
	runnerPayloadStageLifetime = 5 * time.Minute
	runnerPayloadStaging       = "staging"
	runnerPayloadPublished     = "published"
	runnerPayloadGarbage       = "garbage"
)

var (
	errStageRunnerPayload     = errors.New("runner task payload requires staging")
	errRunnerPayloadStageLost = errors.New("runner task payload staging expired")
)

// Each replacement publishes a new immutable payload reference in the task
// document. Readers use one snapshot to load the header and ordered chunks.
type runnerTaskPayloadRef struct {
	ID    bson.ObjectID `bson:"id"`
	Size  int64         `bson:"size"`
	Parts int64         `bson:"parts"`
}

type runnerTaskPayloadKey struct {
	PayloadID bson.ObjectID `bson:"payload_id"`
	Part      int64         `bson:"part"`
}

type runnerTaskPayloadPart struct {
	ID   runnerTaskPayloadKey `bson:"_id"`
	Data []byte               `bson:"data"`
}

type runnerTaskPayloadManifest struct {
	ID        bson.ObjectID `bson:"_id"`
	Size      int64         `bson:"size"`
	Parts     int64         `bson:"parts"`
	Written   int64         `bson:"written"`
	State     string        `bson:"state"`
	CleanupAt *time.Time    `bson:"cleanup_at,omitempty"`
}

func runnerPayloadFilter(id bson.ObjectID) bson.D {
	return bson.D{{Key: "_id.payload_id", Value: id}}
}

func runnerPayloadManifestFilter(id bson.ObjectID, state string) bson.D {
	return bson.D{{Key: "_id", Value: id}, {Key: "state", Value: state}}
}

type runnerTaskPayloadStage struct {
	source bson.ObjectID
	ref    runnerTaskPayloadRef
}

type runnerTaskPayloadWrite struct {
	repo     *RunnersRepo
	prepared runnerTaskPayloadStage
	needed   runnerTaskPayloadStage
	data     []byte
	retired  bson.ObjectID
}

// runnerTaskTransaction releases the task lock while a large payload is
// staged. It reruns the mutation to verify the task generation or lease
// again before the small publication transaction can succeed.
func runnerTaskTransaction[T any](ctx context.Context, r *RunnersRepo, apply func(context.Context, *runnerTaskPayloadWrite) (T, error)) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	write := runnerTaskPayloadWrite{repo: r}
	defer func() {
		r.discardStagedRunnerPayload(write.prepared.ref.ID)
		r.cleanRetiredRunnerPayload(write.retired)
	}()
	for {
		write.retired = bson.ObjectID{}
		result, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (T, error) { return apply(ctx, &write) })
		if !errors.Is(err, errStageRunnerPayload) {
			return result, err
		}
		r.discardStagedRunnerPayload(write.prepared.ref.ID)
		write.prepared = write.needed
		if err := r.stageRunnerPayload(ctx, write.prepared.ref, write.data); err != nil {
			return zero, err
		}
		write.data = nil
	}
}

func (write *runnerTaskPayloadWrite) replace(ctx context.Context, old runnerTaskDoc, task domain.RunnerTask) error {
	r := write.repo
	payload, err := write.payload(ctx, old.Payload.ID, task)
	if err != nil {
		return err
	}
	collection := r.db.Collection(runnerTasks)
	doc := runnerTaskDocument(task, old, payload)
	if old.ID == "" {
		_, err := collection.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			return errWriteRace
		}
		return err
	}
	result, err := collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return fmt.Errorf("runner task %q vanished during payload replacement", doc.ID)
	}
	manifest := runnerPayloadManifestFilter(old.Payload.ID, runnerPayloadPublished)
	result, err = r.db.Collection(runnerTaskPayloadManifests).UpdateOne(ctx, manifest, retireRunnerPayloadUpdate())
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("published runner task payload manifest is missing")
	}
	write.retired = old.Payload.ID
	return nil
}

func (write *runnerTaskPayloadWrite) payload(ctx context.Context, source bson.ObjectID, task domain.RunnerTask) (runnerTaskPayloadRef, error) {
	r := write.repo
	manifests := r.db.Collection(runnerTaskPayloadManifests)
	if staged := write.prepared; !staged.ref.ID.IsZero() && staged.source == source {
		filter := append(runnerPayloadManifestFilter(staged.ref.ID, runnerPayloadStaging),
			bson.E{Key: "written", Value: staged.ref.Parts},
			bson.E{Key: "cleanup_at", Value: bson.D{{Key: "$gt", Value: time.Now()}}},
		)
		update := bson.D{
			{Key: "$set", Value: bson.D{{Key: "state", Value: runnerPayloadPublished}}},
			{Key: "$unset", Value: bson.D{{Key: "cleanup_at", Value: ""}}},
		}
		result, err := manifests.UpdateOne(ctx, filter, update)
		if err == nil && result.MatchedCount != 1 {
			err = errRunnerPayloadStageLost
		}
		return staged.ref, err
	}
	data, err := json.Marshal(runnertaskstore.TaskForPersistence(task))
	if err != nil {
		return runnerTaskPayloadRef{}, errors.New("cannot encode runner task payload")
	}
	ref := runnerTaskPayloadRef{ID: bson.NewObjectID(), Size: int64(len(data))}
	ref.Parts = (ref.Size-1)/runnerPayloadPartBytes + 1
	if ref.Parts > 1 {
		write.needed, write.data = runnerTaskPayloadStage{source: source, ref: ref}, data
		return runnerTaskPayloadRef{}, errStageRunnerPayload
	}
	manifest := runnerTaskPayloadManifest{ID: ref.ID, Size: ref.Size, Parts: 1, Written: 1, State: runnerPayloadPublished}
	if _, err := manifests.InsertOne(ctx, manifest); err != nil {
		return runnerTaskPayloadRef{}, err
	}
	_, err = r.db.Collection(runnerTaskPayloads).InsertOne(ctx, payloadPart(ref, 0, data))
	return ref, err
}

func payloadPart(ref runnerTaskPayloadRef, part int64, data []byte) runnerTaskPayloadPart {
	offset := part * runnerPayloadPartBytes
	return runnerTaskPayloadPart{
		ID:   runnerTaskPayloadKey{PayloadID: ref.ID, Part: part},
		Data: data[offset:min(offset+runnerPayloadPartBytes, ref.Size)],
	}
}

func (r *RunnersRepo) stageRunnerPayload(ctx context.Context, ref runnerTaskPayloadRef, data []byte) error {
	manifests := r.db.Collection(runnerTaskPayloadManifests)
	parts := r.db.Collection(runnerTaskPayloads)
	expires := time.Now().Add(runnerPayloadStageLifetime)
	manifest := runnerTaskPayloadManifest{ID: ref.ID, Size: ref.Size, Parts: ref.Parts, State: runnerPayloadStaging, CleanupAt: &expires}
	if _, err := manifests.InsertOne(ctx, manifest); err != nil {
		return err
	}
	for i := int64(0); i < ref.Parts; i++ {
		_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
			filter := append(runnerPayloadManifestFilter(ref.ID, runnerPayloadStaging),
				bson.E{Key: "written", Value: i}, bson.E{Key: "cleanup_at", Value: bson.D{{Key: "$gt", Value: time.Now()}}},
			)
			result, err := manifests.UpdateOne(ctx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "written", Value: 1}}}})
			if err != nil {
				return struct{}{}, err
			}
			if result.MatchedCount != 1 {
				return struct{}{}, errRunnerPayloadStageLost
			}
			_, err = parts.InsertOne(ctx, payloadPart(ref, i, data))
			return struct{}{}, err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *RunnersRepo) readRunnerTask(ctx context.Context, doc runnerTaskDoc) (domain.RunnerTask, error) {
	ref := doc.Payload
	if ref.ID.IsZero() || ref.Size <= 0 || ref.Parts != (ref.Size-1)/runnerPayloadPartBytes+1 {
		return domain.RunnerTask{}, errors.New("invalid runner task payload reference")
	}
	order := options.Find().SetSort(bson.D{{Key: "_id.part", Value: 1}})
	rows, err := r.db.Collection(runnerTaskPayloads).Find(ctx, runnerPayloadFilter(ref.ID), order)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	defer rows.Close(ctx)
	buffer := bytes.NewBuffer(make([]byte, 0, min(ref.Size, 2*runnerPayloadPartBytes)))
	var position int64
	for rows.Next(ctx) {
		var row runnerTaskPayloadPart
		if err := rows.Decode(&row); err != nil {
			return domain.RunnerTask{}, err
		}
		expected := min(runnerPayloadPartBytes, ref.Size-position*runnerPayloadPartBytes)
		if row.ID.Part != position || position >= ref.Parts || int64(len(row.Data)) != expected {
			return domain.RunnerTask{}, errors.New("invalid runner task payload part")
		}
		_, _ = buffer.Write(row.Data)
		position++
	}
	if err := rows.Err(); err != nil {
		return domain.RunnerTask{}, err
	}
	if position != ref.Parts || int64(buffer.Len()) != ref.Size {
		return domain.RunnerTask{}, errors.New("incomplete runner task payload")
	}
	var task domain.RunnerTask
	if err := json.Unmarshal(buffer.Bytes(), &task); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			return domain.RunnerTask{}, fmt.Errorf("invalid runner task JSON at byte %d", syntax.Offset)
		}
		// JSON type errors can contain payload values. Never echo them.
		return domain.RunnerTask{}, errors.New("invalid runner task JSON")
	}
	if task.ID != doc.ID || task.RunID != doc.RunID || task.Provider != doc.Provider {
		return domain.RunnerTask{}, errors.New("inconsistent runner task payload identity")
	}
	// Claim, renewal and requeue only update indexed fields.
	header := doc.summary()
	task.Status, task.DesiredState, task.LeaseOwner, task.LeaseUntil = header.Status, header.DesiredState, header.LeaseOwner, header.LeaseUntil
	task.StartedAt, task.CompletedAt = header.StartedAt, header.CompletedAt
	task.CreatedAt, task.UpdatedAt = header.CreatedAt, header.UpdatedAt
	task.Attempt, task.MaxAttempts = header.Attempt, header.MaxAttempts
	return task, nil
}
