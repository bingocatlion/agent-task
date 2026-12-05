// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

type RuleSetInput struct {
	Slug        string         `json:"slug"`
	Name        string         `json:"name"`
	Global      bool           `json:"global,omitempty"`
	DefaultVars map[string]any `json:"default_vars,omitempty"`
	RequestID   string         `json:"request_id,omitempty"`
}

type RuleSet struct {
	RuleSetInput
	LatestRelease int       `json:"latest_release"`
	Author        string    `json:"author"`
	CreatedAt     time.Time `json:"created_at"`
}

type RuleFileInput struct {
	RuleDelivery
	RequestID       string   `json:"request_id,omitempty"`
	RuleSet         string   `json:"rule_set"`
	LogicalPath     string   `json:"logical_path"`
	Target          string   `json:"target,omitempty"`
	MergeMode       string   `json:"merge_mode,omitempty"`
	Body            string   `json:"body"`
	ExpectedVersion *int     `json:"expected_version"`
	AppliesToLabels []string `json:"applies_to_labels,omitempty"`
	Template        *bool    `json:"template,omitempty"`
}

type RuleFileVersion struct {
	RuleDelivery
	RuleSet         string    `json:"rule_set"`
	LogicalPath     string    `json:"logical_path"`
	Target          string    `json:"target"`
	MergeMode       string    `json:"merge_mode"`
	Body            string    `json:"body"`
	Version         int       `json:"version"`
	Author          string    `json:"author"`
	CreatedAt       time.Time `json:"created_at"`
	AppliesToLabels []string  `json:"applies_to_labels,omitempty"`
	Template        bool      `json:"template"`
}

type RuleSetReleaseInput struct {
	RuleSet         string         `json:"rule_set"`
	ExpectedRelease *int           `json:"expected_release"`
	ExpectedDraft   string         `json:"expected_draft_digest,omitempty"`
	RequestID       string         `json:"request_id"`
	Notes           string         `json:"notes,omitempty"`
	DefaultVars     map[string]any `json:"default_vars,omitempty"`
}

type RuleSetRelease struct {
	RuleSet   string    `json:"rule_set"`
	Release   int       `json:"release"`
	Notes     string    `json:"notes"`
	Author    string    `json:"author"`
	CreatedAt time.Time `json:"created_at"`
}

type RuleSetBinding struct {
	Project       string                     `json:"project"`
	RepositoryID  string                     `json:"repository_id,omitempty"`
	RuleSet       string                     `json:"rule_set"`
	PinnedRelease *int                       `json:"pinned_release,omitempty"`
	Priority      int                        `json:"priority,omitempty"`
	Expected      *RuleSetBindingExpectation `json:"expected_binding,omitempty"`
	RequestID     string                     `json:"request_id,omitempty"`
}

type RuleSetBindingExpectation struct {
	Exists        bool `json:"exists"`
	PinnedRelease *int `json:"pinned_release,omitempty"`
	Priority      int  `json:"priority,omitempty"`
}

type RuleSetScope struct {
	Project      string `json:"project,omitempty"`
	RepositoryID string `json:"repository_id,omitempty"`
}

type RuleSetSelection struct {
	RuleSet      string `json:"rule_set"`
	Name         string `json:"name"`
	RepositoryID string `json:"repository_id,omitempty"`
	Global       bool   `json:"global,omitempty"`
	Priority     int    `json:"priority"`
	Release      int    `json:"release"`
}

type RuleSetQuery struct {
	RuleSetScope
	RuleSet string `json:"rule_set"`
	Release int    `json:"release,omitempty"`
	Draft   bool   `json:"draft,omitempty"`
}

type RuleSetDetails struct {
	RuleSetSelection
	Draft       bool              `json:"draft"`
	DraftDigest string            `json:"draft_digest,omitempty"`
	Files       []RuleFileVersion `json:"files"`
	DefaultVars map[string]any    `json:"default_vars,omitempty"`
}

type RuleDelivery struct {
	ApplyMode   string   `json:"apply_mode,omitempty"`
	Globs       []string `json:"globs,omitempty"`
	Description string   `json:"description,omitempty"`
}

func RuleDraftDigest(files []RuleFileVersion) (string, error) {
	raw, err := json.Marshal(files)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type RuntimeRuleBlock struct {
	File      RuleFileVersion
	Selection RuleSetSelection
	Layer     int
	Defaults  string
}

type RuntimeRuleRendering struct {
	LegacyRules   []Rule
	Blocks        []RuntimeRuleBlock
	DefaultBranch string
	Variables     ProjectRuleVariables
}

type RuntimeRuleCatalog interface {
	RuntimeRulePublishing
	RuntimeRuleBindings
	RuntimeRulePolicy
	RuntimeRuleWorkspaces
	RuntimeRuleRenderer
	RuntimeLegacyRules
}

// RuntimeRuleRenderer resolves versioned inputs for the shared Hub renderer.
type RuntimeRuleRenderer interface {
	ReadRuntimeRuleRendering(context.Context, ProjectKey, string, string, string, string) (RuntimeRuleRendering, error)
}

// RuntimeRuleBindings manages the selection of published rules at project and repository scopes.
type RuntimeRuleBindings interface {
	SetRuntimeRuleBinding(context.Context, string, string, RuleSetBinding, bool) (RuleSetBinding, error)
	ReadRuntimeRuleManagement(context.Context, ProjectKey, string, string) (RuleManagement, error)
}

// RuntimeRulePublishing manages drafts, immutable releases and publication receipts.
type RuntimeRulePublishing interface {
	CreateRuntimeRuleSet(context.Context, string, string, RuleSetInput, string) (RuleSet, error)
	WriteRuntimeRuleFile(context.Context, string, string, RuleFileInput, string, bool) (RuleFileVersion, error)
	ReleaseRuntimeRuleSet(context.Context, string, string, RuleSetReleaseInput, string, string) (RuleSetRelease, error)
	ListRuntimeRuleSets(context.Context, string, string, RuleSetScope) ([]RuleSetSelection, error)
	ReadRuntimeRuleSet(context.Context, string, string, RuleSetQuery) (RuleSetDetails, error)
}

type RuleGrantActor struct {
	Project string `json:"project"`
	AgentID string `json:"agent_id"`
}

type RuleGrant struct {
	RuleGrantActor
	Resource   string `json:"resource"`
	ResourceID string `json:"resource_id"`
	Action     string `json:"action"`
	Channel    string `json:"channel"`
	Enabled    bool   `json:"enabled"`
	Version    int64  `json:"version"`
}

type RuleGrantInput struct {
	RuleGrantActor
	RequestID       string `json:"request_id,omitempty"`
	Resource        string `json:"resource"`
	ResourceID      string `json:"resource_id"`
	Action          string `json:"action"`
	Channel         string `json:"channel"`
	Enabled         *bool  `json:"enabled"`
	ExpectedVersion *int64 `json:"expected_version"`
}

type RuleOverrideInput struct {
	RuleDelivery
	RequestID       string `json:"request_id,omitempty"`
	Project         string `json:"project"`
	RepositoryID    string `json:"repository_id,omitempty"`
	LogicalPath     string `json:"logical_path"`
	Target          string `json:"target,omitempty"`
	MergeMode       string `json:"merge_mode,omitempty"`
	Body            string `json:"body,omitempty"`
	ExpectedVersion *int   `json:"expected_version"`
	Template        *bool  `json:"template,omitempty"`
}

type RuleOverride struct {
	RuleOverrideInput
	Version int `json:"version"`
}

type RuleOverrideQuery struct {
	Project      string `json:"project"`
	RepositoryID string `json:"repository_id,omitempty"`
	LogicalPath  string `json:"logical_path"`
	Target       string `json:"target,omitempty"`
}

type ProjectRuleVariablesInput struct {
	Project          string         `json:"project"`
	Name             string         `json:"name,omitempty"`
	Variables        map[string]any `json:"variables"`
	ExpectedRevision *int           `json:"expected_revision"`
	RequestID        string         `json:"request_id,omitempty"`
}

type ProjectRuleVariables struct {
	Project   string         `json:"project"`
	Name      string         `json:"name"`
	Variables map[string]any `json:"variables"`
	Revision  int            `json:"revision"`
}

const (
	RuleSetResource     = "rule_set"
	ProjectRuleResource = "project_rules"
	EditRuleDraft       = "edit_draft"
	EditRuleOverride    = "edit_override"
)

type RuntimeRulePolicy interface {
	RuntimeRuleGrants
	RuntimeProjectRuleEdits
}

// RuntimeRuleGrants manages credential-, channel- and object-scoped rule delegation.
type RuntimeRuleGrants interface {
	ReadRuntimeRuleGrantsForDiscovery(context.Context, string, string) (RuntimeActor, bool, bool, error)
	WriteRuntimeRuleGrant(context.Context, string, string, RuleGrantInput) (RuleGrant, error)
	ListRuntimeRuleGrants(context.Context, string, string, RuleGrantActor) ([]RuleGrant, error)
}

// RuntimeProjectRuleEdits manages versioned template variables and scoped overrides.
type RuntimeProjectRuleEdits interface {
	ReadRuntimeRuleVariables(context.Context, ProjectKey, string) (ProjectRuleVariables, error)
	WriteRuntimeRuleVariables(context.Context, ProjectKey, string, ProjectRuleVariablesInput, string) (ProjectRuleVariables, error)
	ReadRuntimeRuleOverride(context.Context, ProjectKey, string, RuleOverrideQuery) (RuleOverride, error)
	WriteRuntimeRuleOverride(context.Context, ProjectKey, string, RuleOverrideInput, bool) (RuleOverride, error)
}

type RuleSyncScope struct {
	Project      string `json:"project"`
	RepositoryID string `json:"repository_id,omitempty"`
	Machine      string `json:"machine"`
	WorkspaceID  string `json:"workspace_id"`
	Target       string `json:"target"`
	ClaudeMode   string `json:"claude_mode,omitempty"`
}

type RuleSyncReport struct {
	RuleSyncScope
	ExpectedRevision *int64 `json:"expected_revision"`
	RequestID        string `json:"request_id"`
	ManifestDigest   string `json:"manifest_digest"`
}

type RuleSyncReceipt struct {
	RuleSyncScope
	Principal      string    `json:"principal"`
	Revision       int64     `json:"revision"`
	RequestID      string    `json:"request_id"`
	ManifestDigest string    `json:"manifest_digest"`
	SyncedAt       time.Time `json:"synced_at"`
}

type RuleSyncStatus struct {
	RuleSyncScope
	CurrentDigest string           `json:"current_digest"`
	State         string           `json:"state"`
	CanReport     bool             `json:"can_report"`
	Receipt       *RuleSyncReceipt `json:"receipt,omitempty"`
}

type RuleSyncOverview struct {
	Receipt RuleSyncReceipt `json:"receipt"`
	State   string          `json:"state"`
}

type RuleOverrideKey struct {
	RepositoryID string `json:"repository_id,omitempty"`
	LogicalPath  string `json:"logical_path"`
	Target       string `json:"target"`
	Version      int    `json:"version"`
}

type RuleManagement struct {
	PublishedRuleSets []RuleSetSelection    `json:"published_rule_sets"`
	EditableRuleSets  []RuleSetSelection    `json:"editable_rule_sets"`
	Bindings          []RuleSetBinding      `json:"bindings"`
	Overrides         []RuleOverrideKey     `json:"overrides"`
	CanEditOverrides  bool                  `json:"can_edit_overrides"`
	Variables         *ProjectRuleVariables `json:"variables,omitempty"`
}

// RuntimeRuleManifest renders the same immutable file manifest as the normal rules endpoint.
type RuntimeRuleManifest func(context.Context, RuleSyncScope, RuntimeRuleRendering) (string, error)

type RuntimeRuleWorkspaces interface {
	ReadRuntimeRuleManagement(context.Context, ProjectKey, string, string) (RuleManagement, error)
	ReadRuntimeRuleSync(context.Context, ProjectKey, string, RuleSyncScope, RuntimeRuleManifest) (RuleSyncStatus, error)
	WriteRuntimeRuleSync(context.Context, ProjectKey, string, RuleSyncReport, RuntimeRuleManifest) (RuleSyncReceipt, error)
	ListRuntimeRuleSyncReceipts(context.Context, ProjectKey, string) ([]RuleSyncReceipt, error)
	ListRuntimeRuleSyncStatuses(context.Context, ProjectKey, string, RuntimeRuleManifest) ([]RuleSyncOverview, error)
}
