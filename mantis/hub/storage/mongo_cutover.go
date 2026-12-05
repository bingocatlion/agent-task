// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// MongoCutoverTarget binds an authenticated frozen backup to one destination.
type MongoCutoverTarget struct {
	Tenant         string             `json:"tenant" bson:"tenant"`
	TargetID       string             `json:"target_id" bson:"target_id"`
	Operation      string             `json:"operation" bson:"operation"`
	ManifestSHA256 string             `json:"manifest_sha256" bson:"manifest_sha256"`
	Source         MongoCutoverSource `json:"source" bson:"source"`
}

func (target MongoCutoverTarget) Valid() bool {
	id, err := hex.DecodeString(target.Source.SourceID)
	return err == nil && len(id) == 16 && hex.EncodeToString(id) == target.Source.SourceID &&
		ValidRuntimeIdentifier(target.Tenant) && ValidRuntimeIdentifier(target.TargetID) && ValidRuntimeIdentifier(target.Operation) &&
		ValidSHA256(target.ManifestSHA256) && strings.ToLower(target.ManifestSHA256) == target.ManifestSHA256 &&
		ValidSHA256(target.Source.TenantSHA256) && strings.ToLower(target.Source.TenantSHA256) == target.Source.TenantSHA256 &&
		target.Source.CatalogVersion >= 28 && target.Source.Epoch > 1
}

// MongoCutoverSeal records the committed and irreversible source write fence.
type MongoCutoverSeal struct {
	MongoCutoverTarget `bson:",inline"`
	SealedEpoch        int64     `json:"sealed_epoch" bson:"sealed_epoch"`
	SealedAt           time.Time `json:"sealed_at" bson:"sealed_at"`
}

// MongoReturnSource describes one audited PostgreSQL snapshot for a MongoDB return.
type MongoReturnSource struct {
	Format         string           `json:"format"`
	SchemaVersion  int              `json:"schema_version"`
	PostgresReturn CutoverReturn    `json:"postgres_return"`
	MongoSeal      MongoCutoverSeal `json:"mongo_seal"`
	SourceSHA256   string           `json:"source_sha256"`
	Rows           map[string]int64 `json:"rows"`
	GraphObjects   int              `json:"graph_objects"`
}

const MongoReturnSourceFormat = "mantis-mongo-return-source/v1"

// MongoReturnReservation binds one MongoDB database to a verified frozen PostgreSQL source.
type MongoReturnReservation struct {
	Phase            string    `json:"phase" bson:"phase"`
	TargetID         string    `json:"target_id" bson:"target_id"`
	Tenant           string    `json:"tenant" bson:"tenant"`
	PostgresTargetID string    `json:"postgres_target_id" bson:"postgres_target_id"`
	ReturnID         string    `json:"return_id" bson:"return_id"`
	ReturnEpoch      int64     `json:"return_epoch" bson:"return_epoch"`
	SourceSHA256     string    `json:"source_sha256" bson:"source_sha256"`
	ReservedAt       time.Time `json:"reserved_at" bson:"reserved_at,omitempty"`
}

// MongoReturnReady binds verified staged data to the original MongoDB destination.
type MongoReturnReady struct {
	Format        string                 `json:"format"`
	Reservation   MongoReturnReservation `json:"reservation"`
	SchemaVersion int                    `json:"schema_version"`
	TargetSHA256  string                 `json:"target_sha256"`
	Rows          map[string]int64       `json:"rows"`
}

const MongoReturnReadyFormat = "mantis-mongo-return-ready/v1"

// MongoReturnWitness binds a sealed PostgreSQL epoch to both verified digests and the original MongoDB UUID.
func MongoReturnWitness(expected CutoverReturn, sourceDigest, targetID, targetDigest string) string {
	input := strings.Join([]string{"mantis/mongo-return-seal/v1", expected.Tenant, expected.TargetID, expected.CutoverID,
		strconv.FormatInt(expected.Epoch, 10), targetID, sourceDigest, targetDigest}, "\x00")
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])
}

// MongoReturnActivation records the durable transfer of write authority.
type MongoReturnActivation struct {
	Reservation MongoReturnReservation `json:"reservation" bson:"reservation"`
	Seal        ReturnSeal             `json:"seal" bson:"seal"`
	WriteEpoch  int64                  `json:"write_epoch" bson:"write_epoch"`
	ActivatedAt time.Time              `json:"activated_at" bson:"activated_at"`
}

// MongoReturnCore carries the project and task projection from the same snapshot as Source.
type MongoReturnCore struct {
	Source   MongoReturnSource
	Projects []MongoReturnProject `json:"-"`
	Reviews  MongoReturnReviews   `json:"-"`
	History  MongoReturnHistory   `json:"-"`
	Runner   RuntimeArchiveRunner `json:"-"`
	Deferred map[string]int64
}

// MongoReturnReviews contains the current review lineage and outstanding checklist writes.
type MongoReturnReviews struct {
	Submissions          []RuntimeArchiveSubmission
	Preferences          []RuntimeArchivePreference
	Writebacks           []RuntimeArchiveWritebackIntent
	StoredProvenanceRows int64
	RunnerRecovered      int64
}

// MongoReturnHistory carries the PostgreSQL timeline and immutable continuation checkpoints.
type MongoReturnHistory struct {
	Notes    []MongoReturnNote
	Versions []RuntimeArchiveCheckpoint
	Current  []RuntimeArchiveCheckpoint
}

// MongoReturnDocuments opens the protected document revisions against the verified source snapshot.
type MongoReturnDocuments struct {
	Source   MongoReturnSource
	Open     func(context.Context) (CutoverDocuments, error) `json:"-"`
	Receipts []RuntimeArchiveReceipt                         `json:"-"`
}

// MongoReturnMemory opens memory revisions against the verified PostgreSQL snapshot.
type MongoReturnMemory struct {
	Source     MongoReturnSource
	Open       func(context.Context) (MongoReturnMemoryStream, error) `json:"-"`
	Tombstones []MongoReturnMemoryTombstone                           `json:"-"`
	Receipts   []RuntimeArchiveReceipt                                `json:"-"`
}

type MongoReturnMemoryStream interface {
	Next() bool
	Memory() (MongoReturnMemoryRevision, error)
	Err() error
	Close() error
}

type MongoReturnMemoryRevision struct {
	MemoryRef
	Author  string
	Created time.Time
	Current bool
	Body    []byte `json:"-"`
}

type MongoReturnMemoryTombstone struct {
	MemoryDeletion
	DeletedBy string
}

// MongoReturnFiles opens file conflict candidates from the same frozen source as the pin and receipt metadata.
type MongoReturnFiles struct {
	Source   MongoReturnSource
	Open     func(context.Context) (MongoReturnFileStream, error) `json:"-"`
	Pins     []MongoReturnFilePin                                 `json:"-"`
	Receipts []RuntimeArchiveReceipt                              `json:"-"`
}

type MongoReturnFileStream interface {
	Next() bool
	Conflict() (MongoReturnFileConflict, error)
	Err() error
	Close() error
}

type MongoReturnFileConflict struct {
	MemoryFileRef
	ID, IncomingDigest, CreatedBy, Resolution, ResolvedBy string
	BaseVersion, BoundBaseVersion, ObservedVersion        int
	ResolvedVersion                                       int
	CreatedAt                                             time.Time
	ResolvedAt                                            *time.Time
	Incoming                                              []byte `json:"-"`
}

type MongoReturnFilePin struct {
	Project, Key, PinnedBy string
	Version                int
	PinnedAt               time.Time
}

// MongoReturnRefs carries repository observations and grants from the frozen PostgreSQL snapshot.
type MongoReturnRefs struct {
	Source       MongoReturnSource
	Repositories []MongoReturnRepositoryRef
	Receipts     []RuntimeArchiveReceipt `json:"-"`
}

type MongoReturnRepositoryRef struct {
	Project string
	RuntimeArchiveRepositoryRefs
}

// MongoReturnGraphs keeps metadata and a reopenable authenticated object stream in the frozen source snapshot.
type MongoReturnGraphs struct {
	Source   MongoReturnSource
	Builds   []RuntimeArchiveGraphBuild
	Targets  []MongoReturnGraphTarget
	Receipts []RuntimeArchiveReceipt                      `json:"-"`
	Open     func(context.Context) (CutoverGraphs, error) `json:"-"`
}

type MongoReturnGraphTarget struct {
	Project string
	RuntimeArchiveGraphTarget
}

// MongoReturnPlans streams protected data from the same verified PostgreSQL snapshot.
type MongoReturnPlans struct {
	Source    MongoReturnSource
	Previews  func(context.Context, func(MongoReturnPlanPreview) error) error  `json:"-"`
	Stages    func(context.Context, func(MongoReturnPlanStage) error) error    `json:"-"`
	Files     func(context.Context, func(MongoReturnPlanFile) error) error     `json:"-"`
	Conflicts func(context.Context, func(MongoReturnPlanConflict) error) error `json:"-"`
}

type MongoReturnPlanRef struct {
	Project, Change, ID string
}

type MongoReturnPlanPreview struct {
	MongoReturnPlanRef
	Expected, Published        int64
	Digest, Repository, Commit string
	Created                    time.Time
	Payload, View, Result      []byte
}

type MongoReturnPlanStage struct {
	MongoReturnPlanRef
	Expected int64
	Preview  string
	Manifest []byte
}

type MongoReturnPlanFile struct {
	MongoReturnPlanRef
	Path string
	Body []byte
}

type MongoReturnPlanConflict struct {
	MongoReturnPlanRef
	Phase, Source, Code string
	Message             []byte
	LastSeen            time.Time
	ReviewedAt          *time.Time
	ReviewedBy          *string
}

type MongoReturnLegacyRules struct {
	Source   MongoReturnSource
	Rules    []Rule                             `json:"-"`
	Bindings []RuleBinding                      `json:"-"`
	Receipts []RuntimeArchiveRuleCatalogReceipt `json:"-"`
}

// MongoReturnModernRules is the authenticated rule catalog and workspace history in the frozen snapshot.
type MongoReturnModernRules struct {
	Source       MongoReturnSource
	Sets         []RuntimeArchiveRuleSet
	Bindings     []RuleSetBinding
	Overrides    []RuntimeArchiveRuleOverride
	Grants       []MongoReturnRuleGrant `json:"-"`
	SyncStates   []RuleSyncReceipt
	SyncReceipts []RuntimeArchiveReceipt `json:"-"`
	SyncEvents   []MongoReturnRuleSyncEvent
}

type MongoReturnRegistrations struct {
	Source        MongoReturnSource
	Registrations RuntimeArchiveRegistrations `json:"-"`
}

// MongoReturnControlReceipts holds the original credential and checklist responses.
type MongoReturnControlReceipts struct {
	Source   MongoReturnSource
	Receipts []RuntimeArchiveReceipt `json:"-"`
}

// MongoReturnTaskReceipts holds task responses and original sealed lease outcomes.
type MongoReturnTaskReceipts struct {
	Source   MongoReturnSource
	Receipts []RuntimeArchiveReceipt `json:"-"`
}

// MongoReturnCatalog describes the frozen tenant, protected projects and shared search heads.
type MongoReturnCatalog struct {
	Source               MongoReturnSource
	AuthorizationVersion int64
	ContentProjects      []MongoReturnContentProject
	Search               []MongoReturnSearchHead `json:"-"`
}

type MongoReturnContentProject struct {
	Project        string
	SourceKeys     int64
	HasPlanContent bool
	HasGraph       bool
}

type MongoReturnSearchHead struct {
	MemoryRef
	BodySHA256        string `json:"-"`
	OutboxVersion     int
	ProjectionVersion int
}

type MongoReturnRuleGrant struct {
	RuntimeArchiveRuleGrant
	CredentialDigest string `json:"-"`
}

type MongoReturnRuleSyncEvent struct {
	Project string
	RuntimeProjectEvent
}

type MongoReturnNote struct {
	Project, TaskID string
	Note            RuntimeNote
}

// MongoReturnAuthority carries the original identity and credential records for a reserved target.
type MongoReturnAuthority struct {
	Source      MongoReturnSource
	Authority   RuntimeArchiveAuthority  `json:"-"`
	Presence    []RuntimeArchivePresence `json:"-"`
	OwnerGrants []AgentProjectGrant
	ProjectIDs  []string
	Deferred    map[string]int64
}

type MongoReturnProject struct {
	Project           RuntimeProject
	Cursor            int64
	DependencyVersion int64
	LeaseClock        time.Time
	RuleVariables     *RuntimeArchiveRuleVariables
	Repositories      []RuntimeRepository
	Plans             []RuntimeArchivePlan
	Tasks             []MongoReturnTask
	Events            []RuntimeProjectEvent
}

type MongoReturnTask struct {
	RuntimeTask
	Rank            int64
	Fingerprint     string `json:"-"`
	DependencyEdges []RuntimeDependencyEdge
}

// MongoReturnDataStage records the rows temporarily staged behind the target's write fence.
type MongoReturnDataStage struct {
	Reservation MongoReturnReservation `json:"reservation"`
	Copied      map[string]int64       `json:"copied"`
	Deferred    map[string]int64       `json:"deferred"`
}

func (seal MongoCutoverSeal) Valid() bool {
	return seal.MongoCutoverTarget.Valid() && seal.SealedEpoch > seal.Source.Epoch &&
		seal.SealedEpoch-1 == seal.Source.Epoch && !seal.SealedAt.IsZero()
}
