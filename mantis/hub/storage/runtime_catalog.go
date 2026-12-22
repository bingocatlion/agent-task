// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"time"

	"mantis.local/mantis/openspecfile/codec"
)

type RuntimeActor struct {
	ID, Project, Name, Scope string
	Owner, Reviewer          bool
	CredentialPolicy         string `json:"-"`
}

type RuntimePresence struct{ Machine, Model string }

type RuntimeLeaseReference struct {
	TaskID          string
	Attempt         int
	LeaseGeneration int64
	LeaseUntil      time.Time
	ReviewFeedback  string
}

type RuntimeIdentityReport struct {
	Actor        RuntimeActor
	ActiveClaims []RuntimeLeaseReference
	RuleVersions []RuleVersionReference
}

type RuntimeProjectAgent struct {
	ID, Name, Scope string
	Reviewer        bool
	Machine, Model  string
	TaskID          string
	LastHeartbeat   *time.Time
	Expires         time.Time
	State           string
}

// RuntimeAgentPresence reads the visible identity and lease state for one project.
type RuntimeAgentPresence interface {
	ListRuntimeAgents(context.Context, ProjectKey, string) ([]RuntimeProjectAgent, error)
}

// RuntimeIndependentCredentials manages tokens separately from the primary credential chain.
type RuntimeIndependentCredentials interface {
	IssueRuntimeCredential(context.Context, RuntimeCredentialChange) (RuntimeIssuedCredential, error)
	ListRuntimeCredentials(context.Context, RuntimeCredentialChange, int64) ([]AgentCredentialRecord, error)
	RevokeRuntimeCredential(context.Context, RuntimeCredentialChange) error
}

// RuntimePrimaryCredentials maintains the primary credential chain for an Agent.
type RuntimePrimaryCredentials interface {
	RotateRuntimeAgent(context.Context, RuntimeCredentialChange) (RuntimeCredentialRotation, error)
	RenewRuntimeAgent(context.Context, RuntimeCredentialChange) (RuntimeCredentialMetadata, error)
}

// RuntimeProjectGrantManagement exposes versioned project authorization for Agent identities.
type RuntimeProjectGrantManagement interface {
	ListRuntimeProjectGrants(context.Context, RuntimeCredentialChange) ([]AgentProjectGrant, error)
	PutRuntimeProjectGrant(context.Context, RuntimeCredentialChange, AgentProjectGrant, int64) (AgentProjectGrant, error)
}

type RuntimeProjectDispatch struct {
	Dispatch
	RequestID string
	SpecKey   string
}

type RuntimeProject struct{ ID, UnblockOn string }

type RuntimeRepository struct{ ID, Project, Remote, OpenSpecRoot string }

type RuntimePlan struct {
	MVPStage     *MVPStage `json:"mvp_stage,omitempty"`
	Change, Goal string
	Updated      time.Time
	TaskCount    int
}

type RuntimePlanImport struct {
	MVPStage *MVPStage `json:"mvp_stage,omitempty"`
	ProjectKey
	Credential                         string `json:"-"`
	Change, Goal, RepositoryID, Digest string
	Entries                            []codec.Entry
	RequestID                          string `json:"-"`
}

type RuntimeAgentDraft struct {
	ProjectKey
	OwnerCredential string `json:"-"`
	Credential      string `json:"-"`
	ID, Name, Scope string
	Reviewer        bool
}

type RuntimeTaskBatch struct {
	TaskAccess
	RequestID, Change, InputSHA256 string
	Drafts                         []RuntimeTaskDraft
}

type RuntimeTaskDraft struct {
	Ref, Title, Description        string
	Priority                       int
	HumanOnly                      bool
	Labels, DependsOn, DependsRefs []string
}

type MVPStage struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type RuntimeTask struct {
	ReviewedDone                                                         bool      `json:"reviewed_done,omitempty"`
	MVPStage                                                             *MVPStage `json:"mvp_stage,omitempty"`
	ID, Project, Change, Key, Title, Status, Source, Description, Holder string
	SyncStatus                                                           string
	Priority                                                             int
	Attempt, Version, Generation, Revision                               int64
	HumanOnly                                                            bool
	LeaseUntil                                                           *time.Time
	Labels                                                               []string
	Notes                                                                []RuntimeNote
	Checkpoint                                                           *TaskCheckpoint
	Dependencies                                                         []RuntimeDependency
	ImportedResponse                                                     json.RawMessage `json:"-"`
	RunnerRequest                                                        string          `json:",omitempty"`
	RunnerRetry                                                          bool            `json:",omitempty"`
	Hierarchy                                                            *TaskHierarchy  `json:",omitempty"`
}

type RuntimeNote struct {
	ID                 int64
	Author, Kind, Body string
	Created            time.Time
}

type RuntimeDependency struct {
	ID, Change, Key, Title, Status string
	Satisfied                      bool
}

// RuntimeTaskDetailReader combines authorization and the committed task view.
type RuntimeTaskDetailReader interface {
	ReadRuntimeTaskDetail(context.Context, TaskAccess) (RuntimeTask, error)
}

type RuntimeProjectSnapshot struct {
	Tasks  []RuntimeTask
	Cursor int64
}

// ProjectEventPageSize bounds both polling and streaming reads.
const ProjectEventPageSize = 200

type RuntimeProjectEvent struct {
	Cursor                      int64
	TaskID, Actor, Kind, Status string
	At                          time.Time
}

type RuntimeProjectEventPage struct {
	Items []RuntimeProjectEvent
	Next  int64
}

// RuntimeProjectViews defines the read contract for the board and its event stream.
type RuntimeProjectViews interface {
	AuthenticateRuntime(context.Context, string, string) (RuntimeActor, error)
	CheckRuntimeProjectRead(ctx context.Context, key ProjectKey, credential string) error
	RuntimeProjects(context.Context, string, string) ([]RuntimeProject, error)
	ReadRuntimeTask(context.Context, TaskAccess) (RuntimeTask, error)
	ListRuntimeTasks(context.Context, ProjectKey, string, string) ([]RuntimeTask, error)
	SnapshotRuntimeProject(context.Context, ProjectKey, string) (RuntimeProjectSnapshot, error)
	ReadRuntimeProjectEvents(ctx context.Context, key ProjectKey, token string, after int64, checkCursor bool) (RuntimeProjectEventPage, error)
}

// RuntimeTaskCommands defines the versioned task writes shared by Hub adapters.
type RuntimeTaskCommands interface {
	CreateRuntimeTasks(context.Context, RuntimeTaskBatch) ([]RuntimeTask, error)
	UpdateRuntimeTask(context.Context, RuntimeTaskUpdate) (RuntimeTask, error)
	EditRuntimeTaskDependency(context.Context, RuntimeTaskDependencyEdit) (RuntimeTask, error)
	ReorderRuntimeTask(context.Context, RuntimeTaskReorder) (RuntimeTask, error)
	ReleaseRuntimeTask(context.Context, RuntimeTaskRelease) (RuntimeTask, error)
	AddRuntimeTaskNote(context.Context, RuntimeTaskNoteInput) (RuntimeTask, error)
	SaveRuntimeTaskCheckpoint(context.Context, RuntimeTaskCheckpoint) (RuntimeTask, error)
	HeartbeatRuntimeTask(context.Context, RuntimeTaskHeartbeat) (RuntimeTask, error)
}

// RuntimeCommandStore owns the core Hub mutations under the adapter's commit boundary.
type RuntimeCommandStore interface {
	RuntimeTaskCommands
	BootstrapRuntimeOwner(context.Context, string, string) error
	ReportRuntimeIdentity(context.Context, string, string, RuntimePresence) (RuntimeIdentityReport, error)
	CreateRuntimeProject(context.Context, ProjectKey, string, string) (RuntimeProject, error)
	CreateRuntimeProjectWithReceipt(context.Context, ProjectKey, string, ProjectCreationCommand) (RuntimeProject, error)
	CreateRuntimeAgent(context.Context, RuntimeAgentDraft) (RuntimeActor, time.Time, error)
	CreateRuntimeAgentWithReceipt(context.Context, RuntimeAgentCreation) (RuntimeIssuedCredential, error)
	RevokeRuntimeAgent(context.Context, string, string, string) error
	DeactivateRuntimeAgent(context.Context, RuntimeAgentDeactivation) error
	ImportRuntimePlan(context.Context, RuntimePlanImport) ([]RuntimeTask, error)
}

// RuntimeQueryStore reads authorized project, task, and plan state.
type RuntimeQueryStore interface {
	RuntimeProjectViews
	ReadRuntimeTaskResume(context.Context, TaskAccess) (RuntimeTask, bool, error)
	ReadRuntimeLatestCheckpoint(context.Context, TaskAccess) (TaskCheckpoint, error)
	ListRuntimeCheckpointHistory(context.Context, TaskAccess, int64, int) ([]TaskCheckpointSummary, error)
	ListRuntimePlans(context.Context, ProjectKey, string, string) ([]RuntimePlan, error)
}

// RuntimeRepositoryCatalog defines repository bindings, observations and ref authorization.
type RuntimeRepositoryCatalog interface {
	LinkRuntimeRepository(ctx context.Context, key ProjectKey, credential string, binding RuntimeRepository) (RuntimeRepository, error)
	ApplyRuntimeRepositoryLink(ctx context.Context, key ProjectKey, credential string, cmd RepositoryLinkCommand) (RuntimeRepository, error)
	ListRuntimeRepositories(ctx context.Context, key ProjectKey, credential, id string) ([]RuntimeRepository, error)
	ReadRuntimeBranchInventory(ctx context.Context, ref RuntimeRepositoryRef, credential string) (RuntimeBranchInventory, error)
	PublishRuntimeBranchObservation(ctx context.Context, ref RuntimeRepositoryRef, credential string, in BranchInventoryCommand) (RuntimeBranchInventory, error)
	ReadRuntimeRefPolicy(ctx context.Context, ref RuntimeRepositoryRef, credential string) (RuntimeRefPolicy, error)
	ApplyRuntimeRefPolicy(ctx context.Context, ref RuntimeRepositoryRef, credential string, command RefPolicyCommand) (RuntimeRefPolicy, error)
}

// RuntimeMemoryFiles defines versioned file backup and conflict review.
type RuntimeMemoryFiles interface {
	ReadRuntimeMemoryFileHead(context.Context, ProjectKey, string, MemoryFileRef) (MemoryFileHead, error)
	SyncRuntimeMemoryFile(context.Context, ProjectKey, string, RuntimeMemoryFileSync) (MemoryFileSyncResult, error)
	ListRuntimeMemoryFileConflicts(context.Context, ProjectKey, string, string, string) (RuntimeMemoryFileConflicts, error)
	ReadRuntimeMemoryFileConflict(context.Context, ProjectKey, string, string) (RuntimeMemoryFileConflict, error)
	ResolveRuntimeMemoryFileConflict(context.Context, ProjectKey, string, RuntimeMemoryFileResolution) (MemoryFileSyncResult, error)
}

// RuntimeMemoryFileReceipts exposes the original acknowledged sync or resolution metadata.
type RuntimeMemoryFileReceipts interface {
	ReadRuntimeMemoryFileReceipt(context.Context, ProjectKey, string, string, MemoryFileReceiptQuery) (MemoryFileReceipt, error)
}

// RuntimeMemoryFileRetention manages exact file-version pins and bounded pruning.
type RuntimeMemoryFileRetention interface {
	PinRuntimeMemoryFile(context.Context, ProjectKey, string, MemoryFileRef, bool) error
	PinRuntimeMemoryFileWithReceipt(context.Context, ProjectKey, string, MemoryFilePin) (MemoryFilePin, error)
	RetainRuntimeMemoryFiles(context.Context, ProjectKey, string, MemoryFileRetentionInput) (MemoryFileRetentionReport, error)
}

// RuntimeKnowledgeMaintenance coordinates workspace file retention and graph object cleanup.
type RuntimeKnowledgeMaintenance interface {
	RetainRuntimeKnowledge(context.Context, ProjectKey, string, RuntimeKnowledgeRetention) (RuntimeKnowledgeRetentionResult, error)
}

// RuntimePlanBundles stores staged OpenSpec files, publications and conflict reviews.
type RuntimePlanBundles interface {
	StartRuntimePlanStage(context.Context, ProjectKey, string, PlanStageInput) (PlanStage, error)
	PutRuntimePlanStageFile(ctx context.Context, key ProjectKey, credential string, ref PlanStageRef, path string, body []byte, proof PlanStageFileProof) error
	PreviewRuntimePlanStage(context.Context, ProjectKey, string, PlanStageRef, CompilePlanBundle) (PlanImportPreview, error)
	PreviewRuntimePlanBundle(context.Context, ProjectKey, string, PlanBundleInput, CompilePlanBundle) (PlanImportPreview, error)
	ApplyRuntimePlanBundle(context.Context, ProjectKey, string, ApplyPlanBundleInput, CompilePlanBundle) (RuntimePlanPublication, error)
	ListRuntimePlanImports(context.Context, ProjectKey, string, string) ([]PlanImportHistoryEntry, error)
	RecordRuntimePlanConflict(context.Context, ProjectKey, string, string, PlanImportConflict) error
	ListRuntimePlanConflicts(context.Context, ProjectKey, string, string) ([]PlanImportConflict, error)
	ReviewRuntimePlanConflict(context.Context, ProjectKey, string, ReviewPlanImportConflictInput) error
}

// RuntimeCatalog defines the records and authority checks shared by task transports.
type RuntimeCatalog interface {
	RuntimeCommandStore
	RuntimeQueryStore
	RuntimeRepositoryCatalog
	RuntimePrimaryCredentials
	RuntimeIndependentCredentials
	RuntimeProjectGrantManagement
	RuntimeAgentPresence
	ListRuntimeDispatches(ctx context.Context, key ProjectKey, credential string) ([]RuntimeProjectDispatch, error)
	RuntimePlanBundles
	RuntimeDocuments
	RuntimeMemories
	RuntimeMemoryCatalog
	RuntimeMemoryFiles
	RuntimeMemoryFileRetention
	RuntimeKnowledgeMaintenance
}
