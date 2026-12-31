// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const runnerRegistryEntries = "execution_runners"

var _ runnerstore.Registry = (*RunnersRepo)(nil)

type runnerRegistryDoc struct {
	ID                     string                       `bson:"_id"`
	OwnerUserID            int64                        `bson:"owner_user_id"`
	Name                   string                       `bson:"name"`
	OS                     string                       `bson:"os"`
	Arch                   string                       `bson:"arch"`
	RunnerVersion          string                       `bson:"runner_version"`
	Labels                 []string                     `bson:"labels"`
	MaxConcurrency         int                          `bson:"max_concurrency"`
	NativeSandboxAvailable bool                         `bson:"native_sandbox_available"`
	RunLimit               int                          `bson:"run_limit"`
	Status                 string                       `bson:"status"`
	Runtimes               []domain.RunnerRuntime       `bson:"runtimes"`
	LastSeenAtNS           *int64                       `bson:"last_seen_at_ns,omitempty"`
	SharedProjectIDs       []string                     `bson:"shared_project_ids,omitempty"`
	LoginModels            map[string][]domain.CLIModel `bson:"login_models,omitempty"`
	AllowPrivilegedSandbox bool                         `bson:"allow_privileged_sandbox"`
	SessionTokenHash       string                       `bson:"session_token_hash,omitempty"`
	SessionExpiresAtNS     *int64                       `bson:"session_expires_at_ns,omitempty"`
	CreatedAtNS            int64                        `bson:"created_at_ns"`
	UpdatedAtNS            int64                        `bson:"updated_at_ns"`
}

func (doc runnerRegistryDoc) runner() domain.Runner {
	return domain.Runner{
		ID: doc.ID, OwnerUserID: doc.OwnerUserID, Name: doc.Name, OS: doc.OS, Arch: doc.Arch,
		RunnerVersion: doc.RunnerVersion, Labels: doc.Labels, MaxConcurrency: doc.MaxConcurrency,
		NativeSandboxAvailable: doc.NativeSandboxAvailable, AllowPrivilegedSandbox: doc.AllowPrivilegedSandbox,
		RunLimit: doc.RunLimit, Status: doc.Status, Runtimes: doc.Runtimes, LastSeenAt: timeFromUnixNS(doc.LastSeenAtNS),
		SharedProjectIDs: doc.SharedProjectIDs, LoginModels: doc.LoginModels,
		SessionTokenHash: doc.SessionTokenHash, SessionExpiresAt: timeFromUnixNS(doc.SessionExpiresAtNS),
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC(),
	}
}

func activeRunnerRegistryEntries() bson.E {
	return bson.E{Key: "revoked_at_ns", Value: bson.D{{Key: "$exists", Value: false}}}
}

func (r *RunnersRepo) Runner(id string) (domain.Runner, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	runner, err := r.findActiveRunner(ctx, id)
	return runner, err == nil
}

func (r *RunnersRepo) findActiveRunner(ctx context.Context, id string) (domain.Runner, error) {
	filter := append(idFilter(strings.TrimSpace(id)), activeRunnerRegistryEntries())
	var doc runnerRegistryDoc
	err := r.db.Collection(runnerRegistryEntries).FindOne(ctx, filter).Decode(&doc)
	if err != nil {
		return domain.Runner{}, err
	}
	return doc.runner(), nil
}

func validSHA256Digest(value string) (string, bool) {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != sha256.Size*2 {
		return "", false
	}
	var decoded [sha256.Size]byte
	_, err := hex.Decode(decoded[:], []byte(value))
	return value, err == nil
}

func (r *RunnersRepo) RunnerSessionByHash(hash string) (domain.Runner, bool) {
	hash, ok := validSHA256Digest(hash)
	if !ok {
		return domain.Runner{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "session_token_hash", Value: hash}, activeRunnerRegistryEntries()}
	var doc runnerRegistryDoc
	err := r.db.Collection(runnerRegistryEntries).FindOne(ctx, filter).Decode(&doc)
	if err != nil || doc.SessionExpiresAtNS != nil && *doc.SessionExpiresAtNS <= time.Now().UnixNano() {
		return domain.Runner{}, false
	}
	return doc.runner(), true
}

func (r *RunnersRepo) RegisterRunner(runner domain.Runner, renew bool) error {
	runner.ID = strings.TrimSpace(runner.ID)
	if runner.ID == "" || runner.OwnerUserID < 0 {
		return errors.New("runner ID and valid owner are required")
	}
	runner.SessionTokenHash = strings.TrimSpace(runner.SessionTokenHash)
	if runner.SessionTokenHash != "" {
		hash, ok := validSHA256Digest(runner.SessionTokenHash)
		if !ok {
			return errors.New("invalid runner session hash")
		}
		runner.SessionTokenHash = hash
	}
	now := time.Now()
	if runner.CreatedAt.IsZero() {
		runner.CreatedAt = now
	}
	runner.MaxConcurrency = max(1, runner.MaxConcurrency)
	if runner.Status == "" {
		runner.Status = domain.RunnerStatusOffline
	}
	collection := r.db.Collection(runnerRegistryEntries)
	if !renew {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		doc := runnerRegistryDoc{
			ID: runner.ID, OwnerUserID: runner.OwnerUserID, Name: runner.Name, OS: runner.OS, Arch: runner.Arch,
			RunnerVersion: runner.RunnerVersion, Labels: runner.Labels, MaxConcurrency: runner.MaxConcurrency,
			NativeSandboxAvailable: runner.NativeSandboxAvailable, Status: runner.Status, Runtimes: runner.Runtimes,
			LastSeenAtNS: timeToUnixNS(runner.LastSeenAt), SessionTokenHash: runner.SessionTokenHash,
			SessionExpiresAtNS: timeToUnixNS(runner.SessionExpiresAt), CreatedAtNS: runner.CreatedAt.UnixNano(), UpdatedAtNS: now.UnixNano(),
		}
		if runner.OwnerUserID > 0 {
			doc.RunLimit = domain.DefaultRunnerRunLimit
		}
		_, err := collection.InsertOne(ctx, doc)
		return runnerRegistryWriteError(err)
	}

	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		filter := append(idFilter(runner.ID), activeRunnerRegistryEntries(), bson.E{Key: "owner_user_id", Value: runner.OwnerUserID})
		var old runnerRegistryDoc
		if err := r.lockRunnerRegistry(ctx, filter, &old); err != nil {
			return struct{}{}, err
		}
		fields := bson.D{
			{Key: "name", Value: runner.Name}, {Key: "os", Value: runner.OS}, {Key: "arch", Value: runner.Arch},
			{Key: "labels", Value: runner.Labels}, {Key: "runner_version", Value: runner.RunnerVersion},
			{Key: "max_concurrency", Value: runner.MaxConcurrency}, {Key: "native_sandbox_available", Value: runner.NativeSandboxAvailable},
			{Key: "status", Value: runner.Status}, {Key: "runtimes", Value: runnerstore.NormalizeRuntimes(runner.Runtimes, old.Runtimes)},
			{Key: "last_seen_at_ns", Value: timeToUnixNS(runner.LastSeenAt)}, {Key: "updated_at_ns", Value: now.UnixNano()},
			{Key: "session_token_hash", Value: runner.SessionTokenHash}, {Key: "session_expires_at_ns", Value: timeToUnixNS(runner.SessionExpiresAt)},
		}
		_, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}})
		return struct{}{}, err
	})
	return runnerRegistryWriteError(err)
}

func runnerRegistryWriteError(err error) error {
	switch {
	case mongo.IsDuplicateKeyError(err):
		return runnerstore.ErrRegistrationConflict
	case errors.Is(err, mongo.ErrNoDocuments):
		return runnerstore.ErrNotFound
	default:
		return err
	}
}

func (r *RunnersRepo) lockRunnerRegistry(ctx context.Context, filter bson.D, doc any, fields ...string) error {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	opts := options.FindOneAndUpdate()
	if len(fields) != 0 {
		projection := make(bson.D, 0, len(fields))
		for _, field := range fields {
			projection = append(projection, bson.E{Key: field, Value: 1})
		}
		opts.SetProjection(projection)
	}
	return r.db.Collection(runnerRegistryEntries).FindOneAndUpdate(ctx, filter, update, opts).Decode(doc)
}

func (r *RunnersRepo) RunnerHeartbeat(id string, runtimes []domain.RunnerRuntime, version string, nativeSandboxAvailable bool, now, sessionExpiresAt time.Time) error {
	id, version = strings.TrimSpace(id), strings.TrimSpace(version)
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	collection := r.db.Collection(runnerRegistryEntries, options.Collection().
		SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority()))
	filter := append(idFilter(id), activeRunnerRegistryEntries())
	projection := options.FindOne().SetProjection(bson.D{{Key: "runtimes", Value: 1}})
	for {
		var current bson.Raw
		if err := collection.FindOne(ctx, filter, projection).Decode(&current); err != nil {
			return runnerRegistryWriteError(err)
		}
		var existing []domain.RunnerRuntime
		runtimeMatch := bson.D{{Key: "$exists", Value: false}}
		if raw, err := current.LookupErr("runtimes"); err == nil {
			if err := raw.Unmarshal(&existing); err != nil {
				return err
			}
			runtimeMatch = bson.D{{Key: "$eq", Value: raw}}
		}
		// The original runtime array contains the owner-managed choices.
		// Compare it as stored, including historical fields not modeled here.
		// The active predicate and comparison run in the same majority write.
		writeFilter := append(filter, bson.E{Key: "runtimes", Value: runtimeMatch})
		fields := bson.D{
			{Key: "runtimes", Value: runnerstore.NormalizeRuntimes(runtimes, existing)},
			{Key: "native_sandbox_available", Value: nativeSandboxAvailable}, {Key: "status", Value: domain.RunnerStatusOnline},
			{Key: "last_seen_at_ns", Value: now.UnixNano()}, {Key: "updated_at_ns", Value: now.UnixNano()},
			{Key: "session_expires_at_ns", Value: timeToUnixNS(&sessionExpiresAt)},
		}
		if version != "" {
			fields = append(fields, bson.E{Key: "runner_version", Value: version})
		}
		result, err := collection.UpdateOne(ctx, writeFilter, bson.D{{Key: "$set", Value: fields}})
		if err != nil {
			return runnerRegistryWriteError(err)
		}
		if result.MatchedCount == 1 {
			return nil
		}
		// A concurrent preference change invalidated the projection, or a
		// revocation removed the active row. Read the latest before retrying.
	}
}

func (r *RunnersRepo) MarkOfflineRunners(threshold time.Duration, now time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{
		{Key: "last_seen_at_ns", Value: bson.D{{Key: "$lt", Value: now.Add(-threshold).UnixNano()}}},
		{Key: "status", Value: bson.D{{Key: "$ne", Value: domain.RunnerStatusOffline}}}, activeRunnerRegistryEntries(),
	}
	_, _ = r.db.Collection(runnerRegistryEntries).UpdateMany(ctx, filter, runnerOfflineUpdate(now))
}

func runnerOfflineUpdate(now time.Time) bson.D {
	return bson.D{{Key: "$set", Value: bson.D{
		{Key: "status", Value: domain.RunnerStatusOffline}, {Key: "updated_at_ns", Value: now.UnixNano()},
	}}}
}

func (r *RunnersRepo) MarkRunnerOffline(id string, now time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(idFilter(strings.TrimSpace(id)), activeRunnerRegistryEntries())
	result, err := r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, filter, runnerOfflineUpdate(now))
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		return runnerstore.ErrNotFound
	}
	return nil
}

// lockRunnerForQueue serializes claims and pinned enqueue/expiry with a
// registry revocation. An ID never owned by the registry remains usable by
// embedders of the queue-only contract. A revoked ID stays fenced permanently.
func (r *RunnersRepo) lockRunnerForQueue(ctx context.Context, id string) (revoked bool, err error) {
	if id == "" {
		return false, nil
	}
	filter := append(idFilter(id), activeRunnerRegistryEntries())
	var current struct {
		ID string `bson:"_id"`
	}
	if err := r.lockRunnerRegistry(ctx, filter, &current, "_id"); !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	return r.runnerRevoked(ctx, id)
}

func (r *RunnersRepo) runnerRevoked(ctx context.Context, id string) (bool, error) {
	filter := append(idFilter(id), bson.E{Key: "revoked_at_ns", Value: bson.D{{Key: "$exists", Value: true}}})
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(runnerRegistryEntries).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}
