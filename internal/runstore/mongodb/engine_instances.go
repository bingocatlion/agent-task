// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const engineInstances = "execution_engine_instances"

var _ runstore.InstanceRegistry = (*EngineInstancesRepo)(nil)

type EngineInstancesRepo struct {
	db *mongo.Database
}

func OpenEngineInstancesRepo(ctx context.Context, db *mongo.Database) (*EngineInstancesRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &EngineInstancesRepo{db: db}, nil
}

func (r *EngineInstancesRepo) HeartbeatEngineInstance(instance runstore.Instance, ttl time.Duration) error {
	id := strings.TrimSpace(instance.InstanceID)
	if id == "" || ttl <= 0 {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	literal := func(value string) bson.D { return bson.D{{Key: "$literal", Value: value}} }
	deadline := bson.D{{Key: "$dateAdd", Value: bson.D{
		{Key: "startDate", Value: "$$NOW"}, {Key: "unit", Value: "millisecond"}, {Key: "amount", Value: max(int64(1), ttl.Milliseconds())},
	}}}
	fields := bson.D{
		{Key: "role", Value: literal(strings.TrimSpace(instance.Role))},
		{Key: "control_url", Value: literal(normalizeInstanceURL(instance.ControlURL))},
		{Key: "workspace_host", Value: literal(strings.TrimSpace(instance.WorkspaceHost))},
		{Key: "heartbeat_at", Value: "$$NOW"}, {Key: "lease_until", Value: deadline},
	}
	update := mongo.Pipeline{setFields(fields)}
	coll := r.db.Collection(engineInstances)
	opts := options.UpdateOne().SetUpsert(true)
	backoff := 2 * time.Millisecond
	for {
		_, err := coll.UpdateOne(ctx, idFilter(id), update, opts)
		if !mongo.IsDuplicateKeyError(err) {
			return err
		}
		if err := waitForRetry(ctx, &backoff); err != nil {
			return err
		}
	}
}

func (r *EngineInstancesRepo) DeleteEngineInstance(instanceID string) error {
	id := strings.TrimSpace(instanceID)
	if id == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, err := r.db.Collection(engineInstances).DeleteOne(ctx, idFilter(id))
	return err
}

func liveInstances(workersOnly, hasControlURL bool) bson.D {
	// The TTL index eventually removes expired records. Liveness uses the
	// server clock on every lookup and never waits for the TTL monitor.
	out := bson.D{{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}}}
	if workersOnly {
		out = append(out, bson.E{Key: "role", Value: bson.D{{Key: "$in", Value: bson.A{"worker", "all"}}}})
	}
	if hasControlURL {
		out = append(out, bson.E{Key: "control_url", Value: bson.D{{Key: "$gt", Value: ""}}})
	}
	return out
}

func normalizeInstanceURL(url string) string {
	return strings.TrimRight(strings.TrimSpace(url), "/")
}

func (r *EngineInstancesRepo) WorkspaceHostAlive(host string) bool {
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	filter := append(liveInstances(true, false), bson.E{Key: "workspace_host", Value: host})
	// A storage/read failure leaves liveness unknown. Keep the workspace bind
	// so another worker cannot discard the former owner's uncommitted work.
	return !errors.Is(r.findInstance(filter, nil, nil), mongo.ErrNoDocuments)
}

func (r *EngineInstancesRepo) HasLiveWorker() bool {
	return r.findInstance(liveInstances(true, false), nil, nil) == nil
}

func (r *EngineInstancesRepo) EngineInstanceControlURL(instanceID string) string {
	id := strings.TrimSpace(instanceID)
	if id == "" {
		return ""
	}
	return r.controlURL(append(idFilter(id), liveInstances(false, true)...), nil)
}

func (r *EngineInstancesRepo) WorkspaceHostControlURL(host string) string {
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	filter := append(liveInstances(true, true), bson.E{Key: "workspace_host", Value: host})
	order := bson.D{{Key: "heartbeat_at", Value: -1}, {Key: "_id", Value: -1}}
	return r.controlURL(filter, order)
}

type instanceURL struct {
	URL string `bson:"control_url"`
}

func (r *EngineInstancesRepo) findInstance(filter, order bson.D, projection *instanceURL) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.FindOne()
	if order != nil {
		opts.SetSort(order)
	}
	collection := r.db.Collection(engineInstances)
	if projection == nil {
		opts.SetProjection(bson.D{{Key: "_id", Value: 1}})
		return collection.FindOne(ctx, filter, opts).Err()
	}
	opts.SetProjection(bson.D{{Key: "control_url", Value: 1}})
	return collection.FindOne(ctx, filter, opts).Decode(projection)
}

func (r *EngineInstancesRepo) controlURL(filter, order bson.D) string {
	var instance instanceURL
	if err := r.findInstance(filter, order, &instance); err != nil {
		return ""
	}
	return normalizeInstanceURL(instance.URL)
}

func (r *EngineInstancesRepo) LiveWorkerControlURLs() []string {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.Find().SetProjection(bson.D{{Key: "control_url", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}})
	rows, err := r.db.Collection(engineInstances).Find(ctx, liveInstances(true, true), opts)
	if err != nil {
		return nil
	}
	var instances []instanceURL
	if err := rows.All(ctx, &instances); err != nil {
		return nil
	}
	seen := make(map[string]bool, len(instances))
	urls := make([]string, 0, len(instances))
	for _, instance := range instances {
		url := normalizeInstanceURL(instance.URL)
		if url != "" && !seen[url] {
			seen[url] = true
			urls = append(urls, url)
		}
	}
	return urls
}
