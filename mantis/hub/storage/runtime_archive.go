// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

// RuntimeArchive is a source-verified projection used to plan cross-engine recovery.
// Unmapped records still require an explicit mapping or a verified rebuild.
type RuntimeArchive struct {
	CatalogVersion      int
	ArchiveSHA256       string
	CommittedAt         time.Time
	Tenant              string
	Root                string
	Revision            int64
	StorageEpoch        int64
	Projects            []RuntimeArchiveProject
	Authority           RuntimeArchiveAuthority
	Registrations       RuntimeArchiveRegistrations `json:"-"`
	CredentialIssuances []RuntimeArchiveEncryptedReceipt
	CredentialLifecycle []RuntimeArchiveReceipt `json:",omitempty"`
	PresenceReceipts    []RuntimeArchiveReceipt `json:"-"`
	ChecklistReceipts   []RuntimeArchiveReceipt `json:"-"`
	ProvisionReceipts   []RuntimeArchiveReceipt `json:"-"`
	RuleEditReceipts    []RuntimeArchiveReceipt `json:"-"`
	RunnerReceipts      []RuntimeArchiveReceipt `json:"-"`
	PlanControlReceipts []RuntimeArchiveReceipt `json:"-"`
	RecoveryReceipts    []RuntimeArchiveReceipt `json:"-"`
	RepositoryReceipts  []RuntimeArchiveReceipt `json:",omitempty"`
	Execution           RuntimeArchiveExecution
	History             RuntimeArchiveHistory
	Runner              RuntimeArchiveRunner
	LegacyRules         []Rule                             `json:"-"`
	LegacyRuleReceipts  []RuntimeArchiveRuleCatalogReceipt `json:"-"`
	RuleSets            []RuntimeArchiveRuleSet            `json:"-"`
	RuleGrants          []RuntimeArchiveRuleGrant          `json:"-"`
	RuleSyncStates      []RuleSyncReceipt                  `json:"-"`
	RuleSyncReceipts    []RuntimeArchiveReceipt            `json:"-"`
	Presence            []RuntimeArchivePresence
	Preferences         []RuntimeArchivePreference
	Indexes             map[string]RuntimeArchiveIndexCounts
	Unmapped            map[string]int
	OpenGraphs          func(context.Context) (CutoverGraphs, error)    `json:"-"`
	GraphSnapshotCount  int                                             `json:"-"`
	GraphSourceKeyCount int                                             `json:"-"`
	OpenDocuments       func(context.Context) (CutoverDocuments, error) `json:"-"`
	MemoryTables        []CutoverTable                                  `json:"-"`
	PlanDrafts          RuntimeArchivePlanDrafts                        `json:"-"`
	PlanConflicts       RuntimeArchivePlanConflicts                     `json:"-"`
	KnowledgeReceipts   []RuntimeArchiveEncryptedReceipt                `json:"-"`
	Knowledge           RuntimeArchiveKnowledgeCounts
}

type RuntimeArchiveRegistrations struct {
	Invitations  []RuntimeArchiveEnrollment
	Applications []RuntimeArchiveRegistration
	Receipts     []RuntimeArchiveReceipt
}

type RuntimeArchiveEnrollment struct {
	Project, CodeDigest, Scope string
	Approval                   bool
	Expires                    time.Time
	Used                       *time.Time
}

type RuntimeArchiveRegistration struct {
	RuntimeRegistration
	ProofDigest string
}

type RuntimeArchivePlanConflicts struct {
	Table      CutoverTable
	Rows       int64
	SourceKeys int64
}

type RuntimeArchivePlanDrafts struct {
	Tables      []CutoverTable
	Counts      map[string]int64
	SourceParts int64
	SourceKeys  int64
}

type RuntimeArchiveKnowledgeCounts struct {
	DocumentSourceKeys int `json:"-"`
	MemorySourceKeys   int `json:"-"`
	MemoryHeads        int `json:"-"`
	Documents          int `json:"documents"`
	MemoryVersions     int `json:"memory_versions"`
	Tombstones         int `json:"tombstones"`
	FileConflicts      int `json:"file_conflicts"`
	FilePins           int `json:"file_pins"`
	Receipts           int `json:"receipts"`
}

type RuntimeArchiveProject struct {
	Project           RuntimeProject
	Cursor            int64
	LeaseClock        time.Time `json:"-"`
	DependencyVersion int64     `json:",omitempty"`
	Repositories      []RuntimeRepository
	RepositoryRefs    []RuntimeArchiveRepositoryRefs
	LegacyBindings    []RuleBinding                `json:"-"`
	RuleBindings      []RuleSetBinding             `json:"-"`
	RuleVariables     *RuntimeArchiveRuleVariables `json:"-"`
	RuleOverrides     []RuntimeArchiveRuleOverride `json:"-"`
	GraphBuilds       []RuntimeArchiveGraphBuild
	GraphTargets      []RuntimeArchiveGraphTarget
	Plans             []RuntimeArchivePlan
	Tasks             []RuntimeArchiveTask // Effective queue order. Each row retains its creation coordinates.
	Events            []RuntimeProjectEvent
}

type RuntimeArchiveRepositoryRefs struct {
	RepositoryID string
	Inventory    *RuntimeBranchInventory
	Policy       *RuntimeRefPolicy
}

type RuntimeArchiveGraphBuild struct {
	GraphBuild
	CreatedAt time.Time
}

type RuntimeArchiveGraphTarget struct {
	RepositoryID, Branch, DesiredBuildID, CurrentSnapshotID string
}

type RuntimeArchiveRuleGrant struct {
	RuleGrant
	TokenID string
}

type RuntimeArchiveRuleVariables struct {
	Name     string
	Raw      string
	Revision int
}

type RuntimeArchiveRuleOverride struct {
	Override   RuleOverride
	Author     string
	ModifiedAt time.Time
}

type RuntimeArchiveRuleSet struct {
	Set      RuleSet
	Defaults string
	Files    []RuntimeArchiveRuleFile
	Releases []RuntimeArchiveRuleRelease
	Receipts []RuntimeArchiveRuleCatalogReceipt `json:"-"`
}

type RuntimeArchiveRuleCatalogReceipt struct {
	RuleCatalogReceiptKey
	Receipt
}

type RuntimeArchiveRuleFile struct {
	File     RuleFileVersion
	Selector string
}

type RuntimeArchiveRuleRelease struct {
	Release                          RuleSetRelease
	RequestID, Fingerprint, Defaults string
	Files                            []RuntimeArchiveRuleFileRef
}

type RuntimeArchiveRuleFileRef struct {
	Path, Target, Selector string
	Version                int
}

type RuntimeArchivePlan struct {
	RuntimePlan
	ImportVersion int64 `json:",omitempty"`
	RepositoryID  string
	InputSHA256   string
	ChecklistKeys []string
}

type RuntimeArchiveTask struct {
	RuntimeTask
	CreatedCursor   int64
	Ordinal         int
	DependencyEdges []RuntimeDependencyEdge
}

// RuntimeDependencyEdge preserves checklist provenance and manual overrides.
type RuntimeDependencyEdge struct {
	PrerequisiteID, Source string
	Enabled                bool
}

type RuntimeArchiveAuthority struct {
	Agents      []RuntimeArchiveAgent
	Grants      []RuntimeArchiveGrant
	Credentials []RuntimeArchiveCredential
}

type RuntimeArchiveAgent struct {
	ID, Name, Home  string
	Owner, Disabled bool
	Generation      int64
}

type RuntimeArchiveGrant struct {
	AgentID string
	AgentProjectGrant
	CredentialEpoch int64
}

// RuntimeArchiveCredential carries a digest for storage import, never for reporting.
// Revoked is independent of expiry and must be preserved by a destination.
type RuntimeArchiveCredential struct {
	ID, AgentID, Project, Label, Channel string
	Digest                               string `json:"-"`
	Policy                               string `json:"-"`
	Generation                           int64
	GrantEpoch                           int64
	Expires                              time.Time
	Revoked                              bool
	RevokedAt                            *time.Time `json:",omitempty"`
	LastUsedAt                           *time.Time `json:",omitempty"`
	Primary                              bool       `json:",omitempty"`
}

type RuntimeArchiveExecution struct {
	Leases            []RuntimeArchiveLease
	ClaimReceipts     []RuntimeArchiveClaimReceipt
	RecoveryTickets   []RuntimeArchiveRecoveryTicket
	Writebacks        []RuntimeArchiveWriteback
	PendingWritebacks []RuntimeArchiveWritebackIntent
}

type RuntimeArchiveLease struct {
	Project, TaskID, Holder string
	Generation, Attempt     int64
	Expires                 time.Time
	Digest                  string `json:"-"`
}

// RuntimeArchiveReceipt preserves the stored response and its original command coordinates.
type RuntimeArchiveReceipt struct {
	CommandKey
	Receipt Receipt `json:"-"`
}

type RuntimeArchiveEncryptedReceipt = RuntimeArchiveReceipt

type RuntimeArchiveClaimReceipt = RuntimeArchiveEncryptedReceipt

type RuntimeArchiveRecoveryTicket struct {
	Project, TaskID, AgentID string
	Generation, GrantEpoch   int64
	Expires                  time.Time
	Digest                   string     `json:"-"`
	Result                   *TaskLease `json:"-"`
}

type RuntimeArchiveWriteback struct {
	Project, Change, ConfirmationID string
	Fingerprint                     string
	Record                          TaskWritebackRecord `json:"-"`
}

type RuntimeArchiveWritebackIntent struct {
	Project, Change, TaskID, SpecKey string
	Revision                         int64
	Fingerprint                      string
}

type RuntimeArchiveHistory struct {
	CommandReceipts []RuntimeArchiveCommandReceipt
	Checkpoints     []RuntimeArchiveCheckpoint
	Submissions     []RuntimeArchiveSubmission
	Checklist       []RuntimeArchiveChecklistEntry
}

type RuntimeArchiveRunner struct {
	Bindings          []DispatchBinding
	Policies          []RuntimeArchiveRunnerPolicy
	Dispatches        []RuntimeArchiveRunnerDispatch `json:"-"`
	RetryTasks        int                            `json:"-"`
	RetryClearedTasks int                            `json:"-"`
}

const RuntimeArchiveUnsettledRunner = "runner-unsettled"
const RuntimeArchiveUnverifiedRunnerRetry = "tasks.runner_retry_state"

type RuntimeArchiveRunnerPolicy struct {
	AutoDispatchPolicy
	Version int64
}

type RuntimeArchiveRunnerDispatch struct {
	RunnerDispatchRef
	Dispatch
	AgentID, Fingerprint           string
	CredentialDigest               string `json:"-"`
	LeaseGeneration, PolicyVersion int64
	ResultEvidenceSHA256           string `json:"-"`
	TerminalResponse               []byte `json:"-"`
}

// RuntimeArchiveCommandReceipt contains the original response for a native command.
// The response can contain project data and is omitted from inspection JSON.
type RuntimeArchiveCommandReceipt struct {
	CommandKey
	Fingerprint string
	InputDigest string
	Response    []byte `json:"-"`
}

type RuntimeArchiveCheckpoint struct {
	Project, TaskID string
	Checkpoint      TaskCheckpoint `json:"-"`
}

type RuntimeArchiveSubmission struct {
	Project, TaskID, Author string
	CredentialDigest        string `json:"-"`
	Revision                int64
}

type RuntimeArchiveChecklistEntry struct {
	Project, Change, SpecKey, TaskID, Fingerprint string
}

// RuntimeArchivePresence is the most recent activity observed for an Agent.
type RuntimeArchivePresence struct {
	AgentID string
	RuntimePresence
	SeenAt time.Time
}

// RuntimeArchivePreference preserves a rework assignment and its eligibility at the source snapshot.
type RuntimeArchivePreference struct {
	Project, TaskID, AgentID string
	CredentialDigest         string `json:"-"`
	Until                    time.Time
	EligibleAtSnapshot       bool
}

// RuntimeArchiveIndexCounts compares derived source records with the canonical records rebuilt from task state.
type RuntimeArchiveIndexCounts struct {
	Matching int `json:"matching"`
	Missing  int `json:"missing"`
	Stale    int `json:"stale"`
}
