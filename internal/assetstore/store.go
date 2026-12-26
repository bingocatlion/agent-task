// SPDX-License-Identifier: GPL-3.0-only

// Package assetstore defines persistence for execution catalog assets.
package assetstore

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
)

type SandboxCatalog interface {
	Sandbox(id string) (domain.SandboxProfile, bool)
	Sandboxes() []domain.SandboxProfile
	LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error)
	IsReservedSandboxID(id string) (bool, error)
	PutSandbox(profile domain.SandboxProfile) error
	DeleteSandbox(id string) error
}

// SandboxDeleteSnapshot binds the sandbox inspected for permission and
// reference checks to a later delete of that same stored revision.
type SandboxDeleteSnapshot struct {
	Profile  domain.SandboxProfile
	Revision string
}

type SandboxDeleteSnapshots interface {
	SandboxForDelete(ctx context.Context, id string) (SandboxDeleteSnapshot, bool, error)
	DeleteSandboxForSnapshot(ctx context.Context, snapshot SandboxDeleteSnapshot) error
}

// SandboxSaveSnapshots compares the version used for ownership and sharing
// checks before changing a sandbox. An empty snapshot can create a profile.
type SandboxSaveSnapshots interface {
	SandboxForDelete(ctx context.Context, id string) (SandboxDeleteSnapshot, bool, error)
	SaveSandboxForSnapshot(ctx context.Context, profile domain.SandboxProfile, previous SandboxDeleteSnapshot) error
}

// ValidateWorkflowSandbox checks the scope of a fixed sandbox binding against
// the sandbox catalog that will resolve the workflow at runtime.
func ValidateWorkflowSandbox(ctx context.Context, workflow domain.WorkflowDefinition, catalog SandboxCatalog) error {
	if workflow.AutoSelectSandbox {
		return nil
	}
	if strings.TrimSpace(workflow.SandboxProfileID) == "" {
		return errors.New("workflow sandboxProfileId is required")
	}
	profile, found, err := catalog.LookupWorkflowSandbox(ctx, workflow.SandboxProfileID)
	if err != nil {
		return err
	}
	if !found {
		return errors.New("sandbox profile not found")
	}
	if workflow.ProjectID != "" && profile.ProjectID != "" && profile.ProjectID != workflow.ProjectID && !profile.Shared {
		return errors.New("沙箱不属于当前项目且尚未共享")
	}
	if workflow.Shared && !profile.Shared {
		return errors.New("共享 LOOP 只能使用已共享的沙箱")
	}
	return nil
}

type RuntimeReader interface {
	Agent(id string) (domain.AgentDefinition, bool)
	Rules() []domain.RuleDefinition
	Rule(id string) (domain.RuleDefinition, bool)
	Skill(id string) (domain.SkillDefinition, bool)
	MCPServer(id string) (domain.MCPServerDefinition, bool)
	MCPServers() []domain.MCPServerDefinition
	SkillFileContents(id string) map[string][]byte
	MCPFileContents(id string) map[string][]byte
	LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error)
}

// RuntimeSnapshotFiles checks the scope and manifest of an already authorized
// definition while loading its bytes. A changed definition fails closed.
type RuntimeSnapshotFiles interface {
	SkillFileContentsForSnapshot(skill domain.SkillDefinition) (map[string][]byte, error)
	MCPFileContentsForSnapshot(server domain.MCPServerDefinition) (map[string][]byte, error)
}

type WorkflowAgentScopes interface {
	ValidateWorkflowAgentScopes(ctx context.Context, workflow domain.WorkflowDefinition) error
}

// AgentRevisionSnapshots binds revision access to the exact role definition
// used by the caller's authorization check.
type AgentRevisionSnapshots interface {
	AgentRevisionsForSnapshot(agent domain.AgentDefinition) ([]domain.DefinitionRevision, error)
	AgentRevisionForSnapshot(agent domain.AgentDefinition, revisionID string) (domain.DefinitionRevision, bool, error)
	RestoreAgentRevisionForSnapshot(agent domain.AgentDefinition, revisionID string) (domain.AgentDefinition, error)
}

var (
	ErrChanged              = errors.New("资产已被创建或更改，请刷新后重试")
	ErrSkillExists          = errors.New("skill id already exists")
	ErrMCPServerChanged     = errors.New("MCP 已被创建或更改，请刷新后重试")
	ErrMCPImportDuplicateID = errors.New("导入批次中存在重复的 MCP id，请检查 id 大小写后重试")
)

type FileInput struct {
	Path    string
	Content []byte
	Mode    uint32
}

// MCPServerChange carries the scope and owner used to authorize a definition
// write. An empty Previous requires an unused ID.
type MCPServerChange struct {
	Definition domain.MCPServerDefinition
	Previous   domain.MCPServerDefinition
}

type MCP interface {
	MCPServers() []domain.MCPServerDefinition
	MCPServer(id string) (domain.MCPServerDefinition, bool)
	// SaveMCPServers validates all destinations and commits the batch together.
	SaveMCPServers(changes ...MCPServerChange) ([]domain.MCPServerDefinition, error)
	DeleteMCPServer(id string) error
	MCPFileContent(id, path string) ([]byte, bool)
	PutMCPFiles(id string, files []FileInput) error
	DeleteMCPFile(id, path string) error
}

// SkillFileSnapshots binds authorized definitions to a byte access, so a
// later project transfer cannot change the scope of that operation.
type SkillFileSnapshots interface {
	SkillFileContentForSnapshot(skill domain.SkillDefinition, path string) ([]byte, bool)
	PutSkillFilesForSnapshot(skill domain.SkillDefinition, files []FileInput) error
	DeleteSkillFileForSnapshot(skill domain.SkillDefinition, path string) error
}

// MCPFileSnapshots additionally carries the authorized owner and market scope.
type MCPFileSnapshots interface {
	MCPFileContentForSnapshot(server domain.MCPServerDefinition, path string) ([]byte, bool)
	PutMCPFilesForSnapshot(server domain.MCPServerDefinition, files []FileInput) error
	DeleteMCPFileForSnapshot(server domain.MCPServerDefinition, path string) error
}

// ScopedMCP also requires native adapters to fence definition deletion and
// attachment operations against the scope used for request authorization.
type ScopedMCP interface {
	MCP
	MCPFileSnapshots
	DeleteMCPServerForSnapshot(previous domain.MCPServerDefinition) error
}

type Store interface {
	MCP
	Agents() []domain.AgentDefinition
	Agent(id string) (domain.AgentDefinition, bool)
	// SaveAgent atomically writes role history, the role and its sharing changes.
	SaveAgent(agent, previous domain.AgentDefinition) error
	PutAgent(agent domain.AgentDefinition) error
	DeleteAgent(id string) error
	ShareAgentAssets(agent domain.AgentDefinition) error
	AgentRevisions(id string) []domain.DefinitionRevision
	AgentRevision(id, revisionID string) (domain.DefinitionRevision, bool)
	RestoreAgentRevision(revisionID string) (domain.AgentDefinition, error)

	Rules() []domain.RuleDefinition
	Rule(id string) (domain.RuleDefinition, bool)
	SaveRule(rule, previous domain.RuleDefinition) error
	PutRule(rule domain.RuleDefinition) error
	DeleteRule(id string) error

	Skills() []domain.SkillDefinition
	Skill(id string) (domain.SkillDefinition, bool)
	CreateSkill(skill domain.SkillDefinition) error
	PutSkill(skill domain.SkillDefinition) error
	PutSkillSnapshot(skill domain.SkillDefinition, files []FileInput, create bool) error
	// SaveSkillMetadata preserves the bytes, manifest and source of the current skill.
	SaveSkillMetadata(skill, previous domain.SkillDefinition) error
	// UpdateSkillSource replaces an installed package after verifying the previous source.
	UpdateSkillSource(previous domain.SkillDefinition, next domain.SkillSource, files []FileInput) error
	DeleteSkill(id string) error
	SkillFileContent(id, path string) ([]byte, bool)
	SkillFileContents(id string) map[string][]byte
	PutSkillFiles(id string, files []FileInput) error
	DeleteSkillFile(id, path string) error
}

// EvaluationAgents binds recommendation writes to the role version and
// scope read for evaluation. A zero previous value requires an unused ID.
type EvaluationAgents interface {
	ReadAgentForEvaluation(id string) (domain.AgentDefinition, bool, error)
	SaveAgentForEvaluation(agent, previous domain.AgentDefinition) error
}
