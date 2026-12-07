// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	legacyRuleHeadCollection    = "legacy_rule_heads"
	legacyRuleVersionCollection = "legacy_rule_versions"
	legacyRuleBindingCollection = "legacy_rule_bindings"
	// maxLegacyRuleBody bounds the literal text of a single rule version.
	maxLegacyRuleBody = 64 * 1024
)

type legacyRuleID struct {
	Tenant string `bson:"tenant"`
	Slug   string `bson:"slug"`
}

type legacyRuleVersionID struct {
	Rule    legacyRuleID `bson:",inline"`
	Version int          `bson:"version"`
}

type legacyRuleBindingID struct {
	Scope projectID `bson:",inline"`
	Slug  string    `bson:"slug"`
}

type legacyRuleHead struct {
	ID      legacyRuleID `bson:"_id"`
	Version int          `bson:"version"`
	Created time.Time    `bson:"created_at"`
}

type legacyRuleDocument struct {
	ID      legacyRuleVersionID `bson:"_id"`
	Body    string              `bson:"body"`
	Author  string              `bson:"author"`
	Created time.Time           `bson:"created_at"`
}

type legacyRuleBinding struct {
	ID       legacyRuleBindingID `bson:"_id"`
	Version  *int                `bson:"version,omitempty"`
	Priority int                 `bson:"priority"`
}

// PublishRuntimeLegacyRule allocates and inserts an immutable Owner-authored revision.
func (s *Store) PublishRuntimeLegacyRule(ctx context.Context, tenant, token string, in storage.RuleInput) (storage.Rule, error) {
	if !identifier.MatchString(tenant) || !identifier.MatchString(in.Slug) ||
		strings.TrimSpace(in.Body) == "" || len(in.Body) > maxLegacyRuleBody {
		return storage.Rule{}, fault("VALIDATION", "Supply a tenant, rule slug and a body up to 64 KiB.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context) (storage.Rule, error) {
		actor, err := s.fenceActor(ctx, tenant, "", token)
		if err != nil {
			return storage.Rule{}, err
		}
		if !actor.Owner {
			return storage.Rule{}, fault("FORBIDDEN", "Owner access is required.")
		}
		return in.RecordPublication(ctx, ruleCatalogReceipts{credentialReceipts{store: s, tenant: tenant}}, func(in storage.RuleInput) (storage.Rule, error) {
			id := legacyRuleID{Tenant: tenant, Slug: in.Slug}
			head, err := s.advanceLegacyRule(ctx, id)
			if err != nil {
				return storage.Rule{}, err
			}
			row := legacyRuleDocument{ID: legacyRuleVersionID{Rule: id, Version: head.Version},
				Body: in.Body, Author: actor.ID, Created: head.Created}
			_, err = s.db.Collection(legacyRuleVersionCollection).InsertOne(ctx, row)
			return row.runtimeRule(), err
		})
	})
}

func (s *Store) advanceLegacyRule(ctx context.Context, id legacyRuleID) (legacyRuleHead, error) {
	var head legacyRuleHead
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{
		{Key: "version", Value: bson.D{{Key: "$add", Value: bson.A{
			bson.D{{Key: "$ifNull", Value: bson.A{"$version", int64(0)}}}, int64(1),
		}}}},
		{Key: "created_at", Value: "$$NOW"},
		{Key: knowledgeCreatedSubmillisField, Value: "$$REMOVE"},
	}}}}
	query := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	err := s.db.Collection(legacyRuleHeadCollection).FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: id}}, update, query).Decode(&head)
	if err == nil && (head.ID != id || head.Version < 1 || head.Created.IsZero()) {
		err = errors.New("MongoDB rule version allocator returned invalid coordinates")
	}
	return head, err
}

// BindRuntimeLegacyRule chooses an exact revision or follows the current revision.
func (s *Store) BindRuntimeLegacyRule(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleBinding) (storage.RuleBinding, error) {
	if !validProjectKey(key) || in.Project != key.Project || !identifier.MatchString(in.Slug) ||
		(in.Version != nil && *in.Version < 1) {
		return storage.RuleBinding{}, fault("VALIDATION", "Supply a project, rule slug and optional positive revision.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context) (storage.RuleBinding, error) {
		_, project, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return storage.RuleBinding{}, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, func(in storage.RuleBinding) (storage.RuleBinding, error) {
			id := legacyRuleID{Tenant: key.Tenant, Slug: in.Slug}
			_, err := s.readLegacyRuleVersion(ctx, id, in.Version, false)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return storage.RuleBinding{}, fault("NOT_FOUND", "Rule or pinned version not found.")
			}
			if err != nil {
				return storage.RuleBinding{}, err
			}
			row := legacyRuleBinding{ID: legacyRuleBindingID{Scope: project.ID, Slug: in.Slug}, Version: in.Version, Priority: in.Priority}
			_, err = s.db.Collection(legacyRuleBindingCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: row.ID}},
				row, options.Replace().SetUpsert(true))
			return in, err
		})
	})
}

// ReadRuntimeLegacyRules loads the effective flat rules in project binding order.
func (s *Store) ReadRuntimeLegacyRules(ctx context.Context, key storage.ProjectKey, token string) ([]storage.Rule, error) {
	return s.readLegacyRules(ctx, key, token, true)
}

// ReadRuntimeLegacyRuleReferences returns the same selection without loading bodies.
func (s *Store) ReadRuntimeLegacyRuleReferences(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuleVersionReference, error) {
	rules, err := s.readLegacyRules(ctx, key, token, false)
	if err != nil {
		return nil, err
	}
	result := make([]storage.RuleVersionReference, 0, len(rules))
	for _, rule := range rules {
		result = append(result, storage.RuleVersionReference{Slug: rule.Slug, Version: rule.Version})
	}
	return result, nil
}

func (s *Store) readLegacyRules(ctx context.Context, key storage.ProjectKey, token string, includeBody bool) ([]storage.Rule, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.Rule, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		return s.selectLegacyRules(ctx, project.ID, includeBody)
	})
}

func (s *Store) selectLegacyRules(ctx context.Context, p projectID, includeBody bool) ([]storage.Rule, error) {
	return s.selectLegacyRulesSnapshot(ctx, p, includeBody, false)
}

func (s *Store) selectLegacyRulesSnapshot(ctx context.Context, p projectID, includeBody, fenceFollowing bool) ([]storage.Rule, error) {
	order := options.Find().SetSort(bson.D{{Key: "priority", Value: 1}, {Key: "_id.slug", Value: 1}})
	bindings, err := findRuntimeRows[legacyRuleBinding](ctx, s.db.Collection(legacyRuleBindingCollection), projectTaskFilter(p), order)
	if err != nil {
		return nil, err
	}
	result := make([]storage.Rule, 0, len(bindings))
	for _, binding := range bindings {
		if binding.ID.Scope != p || !identifier.MatchString(binding.ID.Slug) || (binding.Version != nil && *binding.Version < 1) {
			return nil, errors.New("MongoDB rule binding has invalid coordinates")
		}
		id := legacyRuleID{Tenant: p.Tenant, Slug: binding.ID.Slug}
		version := binding.Version
		if fenceFollowing && version == nil {
			// Legacy publication advances this head independently of the project.
			var head legacyRuleHead
			err := s.fence(ctx, legacyRuleHeadCollection, bson.D{{Key: "_id", Value: id}}, &head)
			if err != nil {
				return nil, err
			}
			if head.ID != id || head.Version <= 0 {
				return nil, errors.New("MongoDB rule version head has invalid coordinates")
			}
			version = &head.Version
		}
		row, err := s.readLegacyRuleVersion(ctx, id, version, includeBody)
		if err != nil {
			return nil, err
		}
		result = append(result, row.runtimeRule())
	}
	return result, nil
}

func (s *Store) readLegacyRuleVersion(ctx context.Context, id legacyRuleID, version *int, includeBody bool) (legacyRuleDocument, error) {
	var row legacyRuleDocument
	filter := bson.D{{Key: "_id.tenant", Value: id.Tenant}, {Key: "_id.slug", Value: id.Slug}}
	query := options.FindOne()
	if version != nil {
		filter = append(filter, bson.E{Key: "_id.version", Value: *version})
	} else {
		query.SetSort(bson.D{{Key: "_id.version", Value: -1}})
	}
	if !includeBody {
		query.SetProjection(bson.D{{Key: "_id", Value: 1}})
	}
	err := s.db.Collection(legacyRuleVersionCollection).FindOne(ctx, filter, query).Decode(&row)
	if err == nil && (row.ID.Rule != id || row.ID.Version < 1 || (version != nil && row.ID.Version != *version)) {
		err = errors.New("MongoDB rule revision has invalid coordinates")
	}
	return row, err
}

func (row legacyRuleDocument) runtimeRule() storage.Rule {
	return storage.Rule{RuleInput: storage.RuleInput{Slug: row.ID.Rule.Slug, Body: row.Body},
		Version: row.ID.Version, Author: row.Author, Created: row.Created.UTC()}
}
