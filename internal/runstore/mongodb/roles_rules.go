// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	roleCatalogEntries = "execution_agents"
	ruleCatalogEntries = "execution_rules"
)

type roleCatalogDoc struct {
	ID         string `bson:"_id"`
	Name       string `bson:"name"`
	Generation int64  `bson:"generation"`
	Deleted    bool   `bson:"deleted"`
	Payload    []byte `bson:"payload,omitempty"`
}

type ruleCatalogDoc struct {
	ID       string `bson:"_id"`
	Priority int    `bson:"priority"`
	Payload  []byte `bson:"payload"`
}

func (doc roleCatalogDoc) definition() (domain.AgentDefinition, error) {
	var role domain.AgentDefinition
	if doc.Deleted {
		return role, mongo.ErrNoDocuments
	}
	if err := json.Unmarshal(doc.Payload, &role); err != nil || role.ID != doc.ID {
		return domain.AgentDefinition{}, errors.New("invalid MongoDB role definition")
	}
	return role, nil
}

func (doc ruleCatalogDoc) definition() (domain.RuleDefinition, error) {
	var rule domain.RuleDefinition
	if err := json.Unmarshal(doc.Payload, &rule); err != nil || rule.ID != doc.ID {
		return domain.RuleDefinition{}, errors.New("invalid MongoDB rule definition")
	}
	return rule, nil
}

func normalizeCatalogRefs(refs []string, prefix string) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		out = append(out, strings.TrimSuffix(strings.TrimPrefix(ref, prefix), ".md"))
	}
	return out
}

func (r *AssetsRepo) readRole(ctx context.Context, id string) (roleCatalogDoc, error) {
	var doc roleCatalogDoc
	err := r.db.Collection(roleCatalogEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	return doc, err
}

func lockCatalogDoc[T any](ctx context.Context, collection *mongo.Collection, id string) (T, error) {
	var doc T
	err := collection.FindOneAndUpdate(ctx, idFilter(id), bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}).Decode(&doc)
	return doc, err
}

func (r *AssetsRepo) Agent(id string) (domain.AgentDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := r.readRole(ctx, id)
	if err != nil {
		return domain.AgentDefinition{}, false
	}
	role, err := doc.definition()
	return role, err == nil
}

func (r *AssetsRepo) Agents() []domain.AgentDefinition {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(roleCatalogEntries).Find(ctx, bson.D{{Key: "deleted", Value: false}}, opts)
	if err != nil {
		return []domain.AgentDefinition{}
	}
	var docs []roleCatalogDoc
	if err := rows.All(ctx, &docs); err != nil {
		return []domain.AgentDefinition{}
	}
	out := make([]domain.AgentDefinition, 0, len(docs))
	for _, doc := range docs {
		if role, err := doc.definition(); err == nil {
			out = append(out, role)
		}
	}
	return out
}

func (r *AssetsRepo) Rule(id string) (domain.RuleDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc ruleCatalogDoc
	if err := r.db.Collection(ruleCatalogEntries).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
		return domain.RuleDefinition{}, false
	}
	rule, err := doc.definition()
	return rule, err == nil
}

func (r *AssetsRepo) Rules() []domain.RuleDefinition {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "priority", Value: -1}, {Key: "_id", Value: -1}})
	rows, err := r.db.Collection(ruleCatalogEntries).Find(ctx, bson.D{}, opts)
	if err != nil {
		return []domain.RuleDefinition{}
	}
	var docs []ruleCatalogDoc
	if err := rows.All(ctx, &docs); err != nil {
		return []domain.RuleDefinition{}
	}
	out := make([]domain.RuleDefinition, 0, len(docs))
	for _, doc := range docs {
		if rule, err := doc.definition(); err == nil {
			out = append(out, rule)
		}
	}
	return out
}

func (r *AssetsRepo) PutAgent(role domain.AgentDefinition) error {
	return r.saveAgent(role, nil)
}

func (r *AssetsRepo) SaveAgent(role, previous domain.AgentDefinition) error {
	return r.saveAgent(role, &previous)
}

func (r *AssetsRepo) saveAgent(role domain.AgentDefinition, previous *domain.AgentDefinition) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		collection := r.db.Collection(roleCatalogEntries)
		doc, err := lockCatalogDoc[roleCatalogDoc](ctx, collection, role.ID)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		var old domain.AgentDefinition
		if exists && !doc.Deleted {
			old, err = doc.definition()
			if err != nil {
				return struct{}{}, err
			}
		}
		if previous != nil && (old.ID != previous.ID || old.ProjectID != previous.ProjectID ||
			old.ProjectID != "" && role.ProjectID != "" && role.ProjectID != old.ProjectID) {
			return struct{}{}, assetstore.ErrChanged
		}
		if old.ID == "" {
			doc = roleCatalogDoc{ID: role.ID, Generation: doc.Generation + 1}
		}
		_, err = r.writeRole(ctx, doc, old, role, exists, previous != nil && role.Shared)
		return struct{}{}, err
	})
	return err
}

func (r *AssetsRepo) writeRole(ctx context.Context, doc roleCatalogDoc, previous, role domain.AgentDefinition, exists, share bool) (domain.AgentDefinition, error) {
	role, err := prepareRoleDefinition(role)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	role.UpdatedAt = time.Now().UTC()
	if previous.ID != "" {
		role.ProjectID = domain.KeepCatalogProjectID(role.ProjectID, previous.ProjectID)
		if err := r.snapshotAgentRevision(ctx, doc, previous, role.UpdatedAt); err != nil {
			return domain.AgentDefinition{}, err
		}
	}
	doc.Name = role.Name
	doc.Payload, err = json.Marshal(role)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	collection := r.db.Collection(roleCatalogEntries)
	if exists {
		_, err = collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
	} else {
		_, err = collection.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			err = errWriteRace
		}
	}
	if err == nil && share {
		err = r.shareStoredRoleAssets(ctx, role)
	}
	return role, err
}

func prepareRoleDefinition(role domain.AgentDefinition) (domain.AgentDefinition, error) {
	if strings.TrimSpace(role.ID) == "" || strings.TrimSpace(role.Name) == "" {
		return domain.AgentDefinition{}, errors.New("agent id and name are required")
	}
	if role.Loop.Enabled {
		if role.Loop.MaxIterations < 1 || role.Loop.MaxIterations > 12 {
			return domain.AgentDefinition{}, errors.New("agent loop maxIterations must be between 1 and 12")
		}
		if role.Loop.ExitCondition == "" {
			role.Loop.ExitCondition = "all_gates_pass"
		}
	}
	for _, output := range role.ArtifactOutputs {
		clean := filepath.Clean(strings.TrimSpace(output.Path))
		if output.Name == "" || clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return domain.AgentDefinition{}, fmt.Errorf("invalid agent artifact contract %q", output.Name)
		}
	}
	for _, point := range role.Interventions {
		if point.ID == "" || point.Name == "" || !slices.Contains([]string{"before_execution", "after_execution", "before_publish", "on_failure"}, point.Stage) {
			return domain.AgentDefinition{}, fmt.Errorf("invalid agent intervention point %q", point.ID)
		}
	}
	role.Hooks = slices.Clone(role.Hooks)
	seen := make(map[string]bool, len(role.Hooks))
	for i := range role.Hooks {
		hook := &role.Hooks[i]
		hook.ID, hook.Name = strings.TrimSpace(hook.ID), strings.TrimSpace(hook.Name)
		hook.Event, hook.Language, hook.Script = strings.TrimSpace(hook.Event), strings.ToLower(strings.TrimSpace(hook.Language)), strings.TrimSpace(hook.Script)
		if hook.ID == "" || hook.ID == "." || hook.ID == ".." || filepath.Base(hook.ID) != hook.ID || strings.ContainsAny(hook.ID, " \\/") {
			return domain.AgentDefinition{}, fmt.Errorf("invalid agent hook id %q", hook.ID)
		}
		if seen[hook.ID] {
			return domain.AgentDefinition{}, fmt.Errorf("duplicate agent hook %q", hook.ID)
		}
		seen[hook.ID] = true
		if hook.Name == "" || !slices.Contains([]string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}, hook.Event) {
			return domain.AgentDefinition{}, fmt.Errorf("invalid agent hook %q", hook.ID)
		}
		if hook.Language != "shell" && hook.Language != "python" {
			return domain.AgentDefinition{}, fmt.Errorf("agent hook %q has invalid language %q", hook.ID, hook.Language)
		}
		if hook.Script == "" {
			return domain.AgentDefinition{}, fmt.Errorf("agent hook %q script is required", hook.ID)
		}
		if hook.TimeoutSec == 0 {
			hook.TimeoutSec = 10
		}
		if hook.TimeoutSec < 1 || hook.TimeoutSec > 600 {
			return domain.AgentDefinition{}, fmt.Errorf("agent hook %q timeoutSec must be between 1 and 600", hook.ID)
		}
	}
	role.Rules, role.Skills = normalizeCatalogRefs(role.Rules, "rules/"), normalizeCatalogRefs(role.Skills, "skills/")
	return role, nil
}

func (r *AssetsRepo) DeleteAgent(id string) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		collection := r.db.Collection(roleCatalogEntries)
		doc, err := lockCatalogDoc[roleCatalogDoc](ctx, collection, id)
		if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted {
			return struct{}{}, apperr.New(apperr.NotFound, "agent not found")
		}
		if err != nil {
			return struct{}{}, err
		}
		doc.Deleted, doc.Payload = true, nil
		_, err = collection.ReplaceOne(ctx, idFilter(id), doc)
		return struct{}{}, err
	})
	return err
}

// ShareAgentAssets uses the persisted shared role and its current project,
// so an old or caller-supplied bundle cannot share unrelated definitions.
func (r *AssetsRepo) ShareAgentAssets(agent domain.AgentDefinition) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		doc, err := lockCatalogDoc[roleCatalogDoc](ctx, r.db.Collection(roleCatalogEntries), agent.ID)
		if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted {
			return struct{}{}, assetstore.ErrChanged
		}
		if err != nil {
			return struct{}{}, err
		}
		current, err := doc.definition()
		if err != nil {
			return struct{}{}, err
		}
		if current.ProjectID != agent.ProjectID || !current.Shared {
			return struct{}{}, assetstore.ErrChanged
		}
		return struct{}{}, r.shareStoredRoleAssets(ctx, current)
	})
	return err
}

func (r *AssetsRepo) shareStoredRoleAssets(ctx context.Context, role domain.AgentDefinition) error {
	rules, skills := slices.Clone(role.Rules), slices.Clone(role.Skills)
	slices.Sort(rules)
	slices.Sort(skills)
	collection := r.db.Collection(ruleCatalogEntries)
	for _, id := range slices.Compact(rules) {
		doc, err := lockCatalogDoc[ruleCatalogDoc](ctx, collection, id)
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return err
		}
		rule, err := doc.definition()
		if err != nil {
			return err
		}
		if !rule.Shared && (rule.ProjectID == "" || rule.ProjectID == role.ProjectID) {
			rule.Shared = true
			if err := r.writeRule(ctx, rule, true); err != nil {
				return err
			}
		}
	}
	for _, id := range slices.Compact(skills) {
		if err := r.shareSkillInTx(ctx, id, role.ProjectID); err != nil {
			return err
		}
	}
	return nil
}

func (r *AssetsRepo) SaveRule(rule, previous domain.RuleDefinition) error {
	return r.saveRule(rule, &previous)
}

func (r *AssetsRepo) PutRule(rule domain.RuleDefinition) error {
	return r.saveRule(rule, nil)
}

func (r *AssetsRepo) saveRule(rule domain.RuleDefinition, previous *domain.RuleDefinition) error {
	if strings.TrimSpace(rule.ID) == "" {
		return errors.New("rule id is required")
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		doc, err := lockCatalogDoc[ruleCatalogDoc](ctx, r.db.Collection(ruleCatalogEntries), rule.ID)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		var current domain.RuleDefinition
		if exists {
			current, err = doc.definition()
			if err != nil {
				return struct{}{}, err
			}
		}
		if previous != nil {
			if current.ID != previous.ID || current.ProjectID != previous.ProjectID ||
				current.ProjectID != "" && rule.ProjectID != "" && rule.ProjectID != current.ProjectID {
				return struct{}{}, assetstore.ErrChanged
			}
			rule.ProjectID = domain.KeepCatalogProjectID(rule.ProjectID, current.ProjectID)
		}
		return struct{}{}, r.writeRule(ctx, rule, exists)
	})
	return err
}

func (r *AssetsRepo) writeRule(ctx context.Context, rule domain.RuleDefinition, exists bool) error {
	rule.UpdatedAt = time.Now().UTC()
	payload, err := json.Marshal(rule)
	if err != nil {
		return err
	}
	doc := ruleCatalogDoc{ID: rule.ID, Priority: rule.Priority, Payload: payload}
	collection := r.db.Collection(ruleCatalogEntries)
	if exists {
		_, err = collection.ReplaceOne(ctx, idFilter(rule.ID), doc)
	} else {
		_, err = collection.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			return errWriteRace
		}
	}
	return err
}

func (r *AssetsRepo) DeleteRule(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	deleted, err := r.db.Collection(ruleCatalogEntries).DeleteOne(ctx, idFilter(id))
	if err == nil && deleted.DeletedCount == 0 {
		return apperr.New(apperr.NotFound, "rule not found")
	}
	return err
}

func (r *AssetsRepo) ValidateWorkflowAgentScopes(ctx context.Context, workflow domain.WorkflowDefinition) error {
	projectID := strings.TrimSpace(workflow.ProjectID)
	if projectID == "" {
		return nil
	}
	for _, node := range workflow.Nodes {
		id := strings.TrimSpace(node.AgentID)
		if node.Type != "agent" || id == "" || domain.IsPreviewBuildAgent(id) {
			continue
		}
		doc, err := r.readRole(ctx, id)
		if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted {
			return fmt.Errorf("角色 %q 不存在", id)
		}
		if err != nil {
			return err
		}
		role, err := doc.definition()
		if err != nil {
			return err
		}
		if strings.TrimSpace(role.ProjectID) == "" || !domain.CatalogVisible(role.ProjectID, role.Shared, projectID) {
			return fmt.Errorf("角色 %q 不属于当前项目且尚未共享", role.Name)
		}
	}
	return nil
}
