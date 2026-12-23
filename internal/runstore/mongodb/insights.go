// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	insightSources    = "execution_insight_sources"
	insightExecutions = "execution_insight_executions"
)

type InsightsRepo struct{ db *mongo.Database }

var _ insightstore.Store = (*InsightsRepo)(nil)

type insightSourceDoc struct {
	ID          string                        `bson:"_id"`
	ProjectID   string                        `bson:"project_id"`
	TokenHash   string                        `bson:"token_hash"`
	Payload     []byte                        `bson:"payload"`
	ExpiresAtNS int64                         `bson:"expires_at_ns"`
	RevokedAtNS *int64                        `bson:"revoked_at_ns,omitempty"`
	Provision   *mysqlMongoInsightSourceProof `bson:"handoff_provision,omitempty"`
}

func (d insightSourceDoc) source() (domain.InsightSource, error) {
	var s domain.InsightSource
	if json.Unmarshal(d.Payload, &s) != nil || s.ID != d.ID || s.ProjectID != d.ProjectID || s.ExpiresAt.UnixNano() != d.ExpiresAtNS || s.RevokedAt != nil {
		return domain.InsightSource{}, errors.New("invalid insight source projection")
	}
	s.RevokedAt = timeFromUnixNS(d.RevokedAtNS)
	return s, nil
}

func (r *InsightsRepo) CreateInsightSource(source domain.InsightSource, hash string) error {
	if _, err := hex.DecodeString(hash); err != nil || len(hash) != 64 || source.ID == "" || source.ProjectID == "" || source.RevokedAt != nil || len(source.TokenPrefix) > 12 {
		return errors.New("invalid insight source")
	}
	payload, err := json.Marshal(source)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, err = r.db.Collection(insightSources).InsertOne(ctx, insightSourceDoc{ID: source.ID, ProjectID: source.ProjectID, TokenHash: hash, Payload: payload, ExpiresAtNS: source.ExpiresAt.UnixNano()})
	return err
}

func readInsightSource(row *mongo.SingleResult) (domain.InsightSource, error) {
	var doc insightSourceDoc
	err := row.Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.InsightSource{}, insightstore.ErrNotFound
	}
	if err != nil {
		return domain.InsightSource{}, err
	}
	return doc.source()
}
func (r *InsightsRepo) InsightSource(id string) (domain.InsightSource, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return readInsightSource(r.db.Collection(insightSources).FindOne(ctx, idFilter(id)))
}
func (r *InsightsRepo) InsightSources(project string) ([]domain.InsightSource, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	cursor, err := r.db.Collection(insightSources).Find(ctx, bson.M{"project_id": project}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetHint("insight_source_project").SetProjection(bson.M{"token_hash": 0}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	out := []domain.InsightSource{}
	for cursor.Next(ctx) {
		var doc insightSourceDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		source, err := doc.source()
		if err != nil {
			return nil, err
		}
		out = append(out, source)
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
func activeInsightFilter(hash string, now time.Time) bson.M {
	return bson.M{"token_hash": hash, "revoked_at_ns": nil, "expires_at_ns": bson.M{"$gt": now.UnixNano()}}
}
func (r *InsightsRepo) ActiveInsightSource(hash string, now time.Time) (domain.InsightSource, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return readInsightSource(r.db.Collection(insightSources).FindOne(ctx, activeInsightFilter(hash, now)))
}
func (r *InsightsRepo) RevokeInsightSource(id string, now time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, err := r.db.Collection(insightSources).UpdateOne(ctx, bson.M{"_id": id, "revoked_at_ns": nil}, bson.M{"$set": bson.M{"revoked_at_ns": now.UnixNano()}})
	return err
}

type insightExecutionDoc struct {
	ID           string `bson:"_id"`
	ExecutionKey string `bson:"execution_key"`
	SourceID     string `bson:"source_id"`
	ProjectID    string `bson:"project_id"`
	UserID       int64  `bson:"user_id"`
	FinishedAtNS int64  `bson:"finished_at_ns"`
	ReceivedAtNS int64  `bson:"received_at_ns"`
	Payload      []byte `bson:"payload"`
	ContentHash  string `bson:"content_hash"`
}

func insightKey(source, id string) string { return digestBytes([]byte(source + "\x00" + id)) }

func (r *InsightsRepo) CommitInsightExecution(ctx context.Context, id, hash string, v domain.InsightExecution) (bool, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return false, err
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (bool, error) {
		// Revocation writes this same document. A conflicting transaction must
		// restart with a fresh clock, credential and mapping before recording a fact.
		filter := activeInsightFilter(hash, time.Now())
		filter["_id"] = id
		source, err := readInsightSource(r.db.Collection(insightSources).FindOneAndUpdate(ctx, filter, bson.M{"$inc": bson.M{"write_guard": 1}}))
		if err != nil {
			return false, err
		}
		uid := source.UserMappings[v.ExternalUserID]
		if v.ExternalUserID != "" && uid <= 0 {
			return false, insightstore.ErrNotFound
		}
		if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(source.ProjectID), options.FindOne().SetProjection(bson.M{"_id": 1})).Err(); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return false, insightstore.ErrNotFound
			}
			return false, err
		}
		doc := insightExecutionDoc{ID: insightKey(id, v.ID), ExecutionKey: insightKey(id, v.ExternalExecutionID), SourceID: id, ProjectID: source.ProjectID, UserID: uid, FinishedAtNS: v.FinishedAt.UnixNano(), ReceivedAtNS: time.Now().UnixNano(), Payload: payload, ContentHash: digestBytes(payload)}
		col := r.db.Collection(insightExecutions)
		var old insightExecutionDoc
		err = col.FindOne(ctx, bson.M{"$or": bson.A{idFilter(doc.ID), bson.M{"execution_key": doc.ExecutionKey}}}).Decode(&old)
		if !errors.Is(err, mongo.ErrNoDocuments) && err != nil {
			return false, err
		}
		if !time.Now().Before(source.ExpiresAt) {
			return false, insightstore.ErrNotFound
		}
		if err == nil {
			if old.ID != doc.ID || old.ExecutionKey != doc.ExecutionKey || old.SourceID != doc.SourceID || old.ProjectID != doc.ProjectID ||
				old.UserID != doc.UserID || old.FinishedAtNS != doc.FinishedAtNS || old.ReceivedAtNS <= 0 ||
				old.ContentHash != doc.ContentHash || digestBytes(old.Payload) != doc.ContentHash {
				return false, insightstore.ErrConflict
			}
			return true, nil
		}
		_, err = col.InsertOne(ctx, doc)
		if err != nil {
			return false, err
		}
		if !time.Now().Before(source.ExpiresAt) {
			return false, insightstore.ErrNotFound
		}
		return false, nil
	})
}

// InsightExecutions accepts only explicit project scope. A revoked source's
// historical observations remain visible to authorized analytics readers.
func (r *InsightsRepo) InsightExecutions(ctx context.Context, f domain.AnalyticsFilter) ([]insightstore.Execution, error) {
	if len(f.ProjectIDs) == 0 {
		return []insightstore.Execution{}, nil
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]insightstore.Execution, error) { return r.readInsightExecutions(ctx, f) })
}
func (r *InsightsRepo) readInsightExecutions(ctx context.Context, f domain.AnalyticsFilter) ([]insightstore.Execution, error) {
	var ids []string
	for _, id := range f.ProjectIDs {
		if strings.TrimSpace(id) != id || id == "" {
			return nil, errors.New("invalid insight project scope")
		}
		if f.ProjectID == "" || id == f.ProjectID {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return []insightstore.Execution{}, nil
	}
	filter := bson.M{"project_id": bson.M{"$in": ids}}
	hint := "insight_project_finished"
	if f.UserID != "" {
		user, err := strconv.ParseInt(f.UserID, 10, 64)
		if err != nil || user <= 0 || strconv.FormatInt(user, 10) != f.UserID {
			return nil, errors.New("invalid insight user scope")
		}
		filter["user_id"] = user
		hint = "insight_user_finished"
	}
	bounds := bson.M{}
	if !f.From.IsZero() {
		bounds["$gte"] = f.From.UnixNano()
	}
	if !f.To.IsZero() {
		bounds["$lte"] = f.To.UnixNano()
	}
	if len(bounds) > 0 {
		filter["finished_at_ns"] = bounds
	}
	cursor, err := r.db.Collection(insightExecutions).Find(ctx, filter, options.Find().SetHint(hint).SetSort(bson.D{{Key: "finished_at_ns", Value: 1}, {Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	sources := map[string]domain.InsightSource{}
	out := []insightstore.Execution{}
	for cursor.Next(ctx) {
		var doc insightExecutionDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, err
		}
		var v domain.InsightExecution
		if json.Unmarshal(doc.Payload, &v) != nil || digestBytes(doc.Payload) != doc.ContentHash || v.FinishedAt.UnixNano() != doc.FinishedAtNS || doc.ID != insightKey(doc.SourceID, v.ID) || doc.ExecutionKey != insightKey(doc.SourceID, v.ExternalExecutionID) {
			return nil, errors.New("inconsistent external execution evidence")
		}
		// The scope columns are indexes, not authority. Validate them against
		// the immutable source mapping, including after revocation.
		source, ok := sources[doc.SourceID]
		if !ok {
			source, err = readInsightSource(r.db.Collection(insightSources).FindOne(ctx, bson.M{"_id": doc.SourceID, "project_id": doc.ProjectID}, options.FindOne().SetProjection(bson.M{"token_hash": 0})))
			if err != nil {
				return nil, err
			}
			sources[doc.SourceID] = source
		}
		if source.ProjectID != doc.ProjectID || source.UserMappings[v.ExternalUserID] != doc.UserID || v.ExternalUserID != "" && doc.UserID <= 0 {
			return nil, errors.New("inconsistent external execution scope")
		}
		out = append(out, insightstore.Execution{ID: doc.ID, SourceID: doc.SourceID, ProjectID: doc.ProjectID, UserID: doc.UserID, Value: v})
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
