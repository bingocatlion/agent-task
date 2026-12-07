// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const (
	ruleSetCollection  = "rule_sets"
	ruleFileCollection = "rule_file_versions"
)

type ruleSetID struct {
	Tenant string `bson:"tenant"`
	Slug   string `bson:"slug"`
}

type ruleSetDocument struct {
	ID               ruleSetID `bson:"_id"`
	Name             string    `bson:"name"`
	Global           bool      `bson:"global"`
	Author           string    `bson:"author"`
	CreatedAt        time.Time `bson:"created_at"`
	CreatedSubmillis int       `bson:"created_submillis,omitempty"`
	DraftClock       time.Time `bson:"draft_clock,omitempty"`
	Defaults         string    `bson:"defaults"`
	LatestRelease    int       `bson:"latest_release"`
}

type ruleFileID struct {
	Set      ruleSetID `bson:",inline"`
	Path     string    `bson:"path"`
	Target   string    `bson:"target"`
	Selector string    `bson:"selector"`
}

type ruleFileVersionID struct {
	File    ruleFileID `bson:",inline"`
	Version int        `bson:"version"`
}

type ruleFileDocument struct {
	ID               ruleFileVersionID       `bson:"_id"`
	Value            storage.RuleFileVersion `bson:"value"`
	CreatedSubmillis int                     `bson:"created_submillis,omitempty"`
}

func (row ruleFileDocument) validPayload() bool {
	file, value := row.ID.File, row.Value
	return value.RuleSet == file.Set.Slug && value.LogicalPath == file.Path && value.Target == file.Target &&
		row.ID.Version == value.Version && value.Version > 0 && validRuleSubmillis(row.CreatedSubmillis) && file.valid(value.AppliesToLabels)
}

func (row ruleFileDocument) fileVersion() storage.RuleFileVersion {
	value := row.Value
	value.CreatedAt = ruleTime(value.CreatedAt, row.CreatedSubmillis)
	return value
}

// CreateRuntimeRuleSet reserves the catalog key without mutating an existing set.
func (s *Store) CreateRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetInput, defaults string) (storage.RuleSet, error) {
	var empty storage.RuleSet
	id := ruleSetID{Tenant: tenant, Slug: in.Slug}
	in.Name = strings.TrimSpace(in.Name)
	if !id.valid() || in.Name == "" || len(in.Name) > 256 || !utf8.ValidString(in.Name) {
		return empty, fault("VALIDATION", "Supply a tenant, rule set slug and display name.")
	}
	if _, err := decodeRuleSetDefaults(defaults); err != nil {
		return empty, fault("VALIDATION", "Supply a defaults JSON object up to 32 KiB.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context) (storage.RuleSet, error) {
		actor, err := s.fenceRuleOwner(ctx, tenant, token)
		if err != nil {
			return empty, err
		}
		receipts := ruleCatalogReceipts{credentialReceipts{store: s, tenant: tenant}}
		return in.RecordCreation(ctx, receipts, defaults, func(in storage.RuleSetInput) (storage.RuleSet, error) {
			filter := bson.D{{Key: "_id", Value: id}, {Key: "name", Value: bson.D{{Key: "$exists", Value: false}}}}
			update := bson.D{
				{Key: "$setOnInsert", Value: bson.D{{Key: "name", Value: in.Name}, {Key: "global", Value: in.Global},
					{Key: "author", Value: actor.ID}, {Key: "defaults", Value: defaults}, {Key: "latest_release", Value: 0}}},
				{Key: "$currentDate", Value: bson.D{{Key: "created_at", Value: true}}},
			}
			query := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
			var created ruleSetDocument
			err = s.db.Collection(ruleSetCollection).FindOneAndUpdate(ctx, filter, update, query).Decode(&created)
			if mongo.IsDuplicateKeyError(err) {
				return empty, fault("CONFLICT", "This rule set already exists.")
			}
			if err != nil {
				return empty, err
			}
			if !created.valid(id) || created.LatestRelease != 0 || created.Author != actor.ID {
				return empty, errors.New("MongoDB returned an invalid new rule set")
			}
			return storage.RuleSet{RuleSetInput: in, Author: actor.ID, CreatedAt: created.CreatedAt.UTC()}, nil
		})
	})
}

// WriteRuntimeRuleFile appends a revision to the exact normalized draft coordinate.
func (s *Store) WriteRuntimeRuleFile(ctx context.Context, tenant, token string, in storage.RuleFileInput, selector string, template bool) (storage.RuleFileVersion, error) {
	var empty storage.RuleFileVersion
	id := ruleFileID{Set: ruleSetID{Tenant: tenant, Slug: in.RuleSet},
		Path: in.LogicalPath, Target: in.Target, Selector: selector}
	if !id.Set.valid() || !id.valid(in.AppliesToLabels) || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 ||
		(in.MergeMode != "append" && in.MergeMode != "replace") ||
		strings.TrimSpace(in.Body) == "" || len(in.Body) > 64*1024 || !utf8.ValidString(in.Body) {
		return empty, fault("VALIDATION", "Supply a normalized rule file, expected version and a UTF-8 body up to 64 KiB.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context) (storage.RuleFileVersion, error) {
		actor, err := s.authorizeRuleDelegate(ctx, storage.ProjectKey{Tenant: tenant}, token, storage.RuleSetResource, id.Set.Slug, storage.EditRuleDraft)
		if err != nil {
			return empty, err
		}
		receipts := ruleCatalogReceipts{credentialReceipts{store: s, tenant: tenant}}
		return in.RecordDraft(ctx, receipts, actor, digestCredential(token), selector, template, func() (storage.RuleFileVersion, error) {
			set, err := s.fenceRuleSet(ctx, id.Set)
			if err != nil {
				return empty, err
			}
			current, err := s.readDraftRuleVersion(ctx, id)
			if err != nil {
				return empty, err
			}
			if current != *in.ExpectedVersion {
				return empty, fault("VERSION_CONFLICT", "The draft changed. Read its current version before editing it.")
			}
			if current == math.MaxInt {
				return empty, errors.New("MongoDB draft version is exhausted")
			}
			out := storage.RuleFileVersion{RuleSet: in.RuleSet, LogicalPath: in.LogicalPath, Target: in.Target,
				MergeMode: in.MergeMode, Body: in.Body, AppliesToLabels: in.AppliesToLabels,
				Template: template, RuleDelivery: in.RuleDelivery, Version: current + 1, Author: actor.ID, CreatedAt: set.DraftClock.UTC()}
			row := ruleFileDocument{ID: ruleFileVersionID{File: id, Version: out.Version}, Value: out}
			_, err = s.db.Collection(ruleFileCollection).InsertOne(ctx, row)
			if err != nil || actor.Owner {
				return out, err
			}
			key := storage.ProjectKey{Tenant: tenant, Project: actor.Project}
			p, err := s.fenceLeaseProject(ctx, key)
			if err != nil {
				return empty, err
			}
			if p.ID != keyForProject(key) {
				return empty, errors.New("MongoDB returned an invalid delegated draft project")
			}
			return out, s.appendLeaseEvent(ctx, &p, "", actor.ID, "rule.draft_changed", id.Set.Slug)
		})
	})
}

// ReadRuntimeRuleDraft returns the tenant's complete draft and canonical digest.
func (s *Store) ReadRuntimeRuleDraft(ctx context.Context, tenant, token, slug string) (storage.RuleSetDetails, error) {
	var empty storage.RuleSetDetails
	id := ruleSetID{Tenant: tenant, Slug: slug}
	if !id.valid() {
		return empty, fault("VALIDATION", "Supply a valid tenant and rule set.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleSetDetails, error) {
		if _, err := s.fenceRuleOwner(ctx, tenant, token); err != nil {
			return empty, err
		}
		set, err := s.readRuleSet(ctx, id)
		if err != nil {
			return empty, err
		}
		raw, err := s.inheritedRuleReleaseDefaults(ctx, set)
		if err != nil {
			return empty, err
		}
		defaults, err := decodeRuleSetDefaults(raw)
		if err != nil {
			return empty, err
		}
		files, err := s.readRuleDraftFiles(ctx, id)
		if err != nil {
			return empty, err
		}
		digest, err := storage.RuleDraftDigest(files)
		return storage.RuleSetDetails{RuleSetSelection: storage.RuleSetSelection{
			RuleSet: slug, Name: set.Name, Global: set.Global, Release: set.LatestRelease},
			Draft: true, DraftDigest: digest, Files: files, DefaultVars: defaults}, err
	})
}

func (s *Store) fenceRuleOwner(ctx context.Context, tenant, token string) (storage.RuntimeActor, error) {
	actor, err := s.fenceActor(ctx, tenant, "", token)
	if err == nil && !actor.Owner {
		err = fault("FORBIDDEN", "Owner access is required.")
	}
	return actor, err
}

func (id ruleSetID) valid() bool {
	return identifier.MatchString(id.Tenant) && identifier.MatchString(id.Slug)
}

func (set ruleSetDocument) valid(id ruleSetID) bool {
	return set.ID == id && set.Name != "" && set.Author != "" && !set.CreatedAt.IsZero() && validRuleSubmillis(set.CreatedSubmillis) && set.LatestRelease >= 0
}

func decodeRuleSetDefaults(raw string) (map[string]any, error) {
	var values map[string]any
	if len(raw) > 32*1024 || json.Unmarshal([]byte(raw), &values) != nil || values == nil {
		return nil, errors.New("MongoDB rule defaults are invalid")
	}
	return values, nil
}

func ruleSetFilter(id ruleSetID) bson.D {
	return bson.D{{Key: "_id.tenant", Value: id.Tenant}, {Key: "_id.slug", Value: id.Slug}}
}

func (s *Store) fenceRuleSet(ctx context.Context, id ruleSetID) (ruleSetDocument, error) {
	if s.readOnlyTransaction(ctx) {
		return s.readRuleSet(ctx, id)
	}
	var set ruleSetDocument
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_fence", Value: 1}}},
		{Key: "$currentDate", Value: bson.D{{Key: "draft_clock", Value: true}}}}
	err := s.db.Collection(ruleSetCollection).FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: id}}, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&set)
	return checkRuleSet(set, id, err, true)
}

func (s *Store) readRuleSet(ctx context.Context, id ruleSetID) (ruleSetDocument, error) {
	var set ruleSetDocument
	err := s.db.Collection(ruleSetCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&set)
	return checkRuleSet(set, id, err, false)
}

func checkRuleSet(set ruleSetDocument, id ruleSetID, err error, requireClock bool) (ruleSetDocument, error) {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return set, fault("NOT_FOUND", "Rule set not found.")
	}
	if err == nil && (!set.valid(id) || (requireClock && set.DraftClock.IsZero())) {
		err = errors.New("MongoDB rule set has invalid coordinates or clock")
	}
	return set, err
}

func (id ruleFileID) valid(labels []string) bool {
	if id.Path == "." || !repoidentity.OpenSpecRoot(id.Path) ||
		(id.Target != "all" && id.Target != "codex" && id.Target != "claude" && id.Target != "cursor") ||
		len(labels) > storage.MaxTaskLabels {
		return false
	}
	for i, label := range labels {
		if !identifier.MatchString(label) || (i > 0 && labels[i-1] >= label) {
			return false
		}
	}
	raw, err := json.Marshal(append([]string{}, labels...))
	return err == nil && string(raw) == id.Selector
}

func (s *Store) readDraftRuleVersion(ctx context.Context, id ruleFileID) (int, error) {
	filter := append(ruleSetFilter(id.Set), bson.E{Key: "_id.path", Value: id.Path},
		bson.E{Key: "_id.target", Value: id.Target}, bson.E{Key: "_id.selector", Value: id.Selector})
	query := options.FindOne().SetSort(bson.D{{Key: "_id.version", Value: -1}}).
		SetProjection(bson.D{{Key: "_id", Value: 1}})
	var row ruleFileDocument
	err := s.db.Collection(ruleFileCollection).FindOne(ctx, filter, query).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, nil
	}
	if err == nil && (row.ID.File != id || row.ID.Version < 1) {
		err = errors.New("MongoDB returned a mismatched draft revision")
	}
	return row.ID.Version, err
}

func (s *Store) readRuleDraftFiles(ctx context.Context, id ruleSetID) ([]storage.RuleFileVersion, error) {
	order := bson.D{{Key: "_id.path", Value: 1}, {Key: "_id.target", Value: 1}, {Key: "_id.selector", Value: 1}}
	revisionOrder := append(append(bson.D{}, order...), bson.E{Key: "_id.version", Value: -1})
	group := bson.D{{Key: "_id", Value: bson.D{{Key: "path", Value: "$_id.path"},
		{Key: "target", Value: "$_id.target"}, {Key: "selector", Value: "$_id.selector"}}},
		{Key: "file", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: ruleSetFilter(id)}},
		bson.D{{Key: "$sort", Value: revisionOrder}},
		bson.D{{Key: "$group", Value: group}},
		bson.D{{Key: "$replaceWith", Value: "$file"}},
		bson.D{{Key: "$sort", Value: order}},
	}
	cursor, err := s.db.Collection(ruleFileCollection).Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	files := []storage.RuleFileVersion{}
	var previous ruleFileID
	for cursor.Next(ctx) {
		var row ruleFileDocument
		if err := cursor.Decode(&row); err != nil {
			return nil, err
		}
		file := row.ID.File
		if file.Set != id || !row.validPayload() ||
			(len(files) != 0 && compareDraftRules(previous, file) >= 0) {
			return nil, errors.New("MongoDB draft contains an invalid or unordered revision")
		}
		files = append(files, row.fileVersion())
		previous = file
	}
	return files, cursor.Err()
}

func compareDraftRules(a, b ruleFileID) int {
	return cmp.Or(strings.Compare(a.Path, b.Path), strings.Compare(a.Target, b.Target), strings.Compare(a.Selector, b.Selector))
}
