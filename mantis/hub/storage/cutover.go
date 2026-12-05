// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

// CutoverRows streams normalized records without exposing a database driver.
type CutoverRows interface {
	Next() bool
	Values() ([]any, error)
	Err() error
	Close() error
}

// CutoverTable is a built-in, ordered projection from one authority to another.
type CutoverTable struct {
	Name     string // Durable batch name in the staging report.
	Relation string // Destination relation.
	Columns  []string
	Open     func(context.Context) (CutoverRows, error)
}

// CutoverDocuments opens an authenticated stream of source revisions. Each
// plaintext revision belongs to the current row and must be sealed by the target.
type CutoverDocuments interface {
	Next() bool
	Document() (Document, error)
	Err() error
	Close() error
}

type CutoverGraph struct {
	RepositoryRef
	GraphSnapshot
	Body []byte
}

// CutoverGraphs yields one authenticated graph snapshot and its object at a time.
type CutoverGraphs interface {
	Next() bool
	Graph(context.Context) (CutoverGraph, error)
	Err() error
	Close() error
}

type CutoverImage struct {
	Tables        []CutoverTable
	Deferred      map[string]int64
	OpenDocuments func(context.Context) (CutoverDocuments, error)
	OpenGraphs    func(context.Context) (CutoverGraphs, error)
	GraphLinks    []CutoverTable
	PlanTables    []CutoverTable
	MemoryTables  []CutoverTable
}

type CutoverStage struct {
	MongoSource     *MongoCutoverSource  `json:"mongo_source,omitempty"`
	MongoSeal       *MongoCutoverSeal    `json:"mongo_seal,omitempty"`
	ScyllaSource    *ScyllaCutoverTarget `json:"scylla_source,omitempty"`
	ScyllaSeal      *ScyllaCutoverSeal   `json:"scylla_seal,omitempty"`
	SourceOperation string               `json:"source_operation,omitempty"`
	Phase           string               `json:"phase"`
	Tenant          string               `json:"tenant,omitempty"`
	TargetID        string               `json:"target_id,omitempty"`
	Source          *SnapshotCutover     `json:"source,omitempty"`
	SourceSHA256    string               `json:"source_sha256,omitempty"`
	Copied          map[string]int64     `json:"copied,omitempty"`
	Deferred        map[string]int64     `json:"deferred,omitempty"`
	Activation      *CutoverActivation   `json:"activation,omitempty"`
	PostgresReturn  *CutoverReturn       `json:"postgres_return,omitempty"`
	ReturnSeal      *ReturnSeal          `json:"return_seal,omitempty"`
}

// MongoCutoverSource identifies the original frozen MongoDB collection and BSON snapshot.
type MongoCutoverSource struct {
	SourceID       string `json:"source_id" bson:"source_id"`
	TenantSHA256   string `json:"tenant_sha256" bson:"tenant_sha256"`
	CatalogVersion int    `json:"catalog_version" bson:"catalog_version"`
	Epoch          int64  `json:"epoch" bson:"epoch"`
}

type CutoverStager interface {
	Migrate(context.Context) (MigrationStatus, error)
	StageCutover(context.Context, string, string, SnapshotCutover, CutoverImage) (CutoverStage, error)
}

// CutoverSeal identifies the only staged target the source may transfer to.
type CutoverSeal struct {
	Tenant       string    `json:"tenant"`
	TargetID     string    `json:"target_id"`
	SourceSHA256 string    `json:"source_sha256"`
	SealedAt     time.Time `json:"sealed_at"`
}

// CutoverActivation is the receipt committed with the target's first write authority.
type CutoverActivation struct {
	TargetID       string    `json:"target_id"`
	SourceSealedAt time.Time `json:"source_sealed_at"`
	ActivatedAt    time.Time `json:"activated_at"`
	Actor          string    `json:"actor"`
}

// CutoverReturn records the PostgreSQL authority and generation for a reverse handoff.
type CutoverReturn struct {
	TargetID  string    `json:"target_id"`
	Tenant    string    `json:"tenant"`
	CutoverID string    `json:"cutover_id"`
	Epoch     int64     `json:"epoch"`
	Phase     string    `json:"phase"`
	ChangedAt time.Time `json:"changed_at"`
	Actor     string    `json:"actor"`
}

// ReturnImage streams the business records representable in SQLite from one frozen PostgreSQL snapshot.
type ReturnImage struct {
	Source     CutoverReturn
	Tables     []CutoverTable
	Deferred   map[string]int64
	Authority  ReturnAuthority
	OpenGraphs func(context.Context) (CutoverGraphs, error)
	GraphLinks []CutoverTable
}

// ReturnAuthority is verified from the source snapshot and stored outside the public receipt.
type ReturnAuthority struct {
	OwnerProof      string
	KeyLedgerSHA256 string
	KeyLedgerRows   int64
}

// ReturnContent carries one authenticated plaintext value for immediate resealing.
type ReturnContent struct {
	Project string
	Binding []byte
	Body    []byte
}

// ReturnStage records the distinct SQLite destination and the exact projected source image.
type ReturnStage struct {
	Phase          string           `json:"phase"`
	TargetID       string           `json:"target_id"`
	SourceSHA256   string           `json:"source_sha256"`
	TargetSHA256   string           `json:"target_sha256,omitempty"`
	PostgresReturn CutoverReturn    `json:"postgres_return"`
	Copied         map[string]int64 `json:"copied"`
	Deferred       map[string]int64 `json:"deferred"`
	Reconciled     map[string]int64 `json:"reconciled,omitempty"`
}

// ReturnSeal records the only audited destination eligible to take write authority.
type ReturnSeal struct {
	TargetID      string    `json:"target_id" bson:"target_id"`
	SourceSHA256  string    `json:"source_sha256"`
	TargetSHA256  string    `json:"target_sha256"`
	WitnessSHA256 string    `json:"witness_sha256"`
	SealedAt      time.Time `json:"sealed_at" bson:"sealed_at"`
	SealedBy      string    `json:"sealed_by" bson:"sealed_by"`
}

func (s ReturnSeal) Matches(stage ReturnStage, witness string) bool {
	return s.TargetID == stage.TargetID && s.SourceSHA256 == stage.SourceSHA256 &&
		s.TargetSHA256 == stage.TargetSHA256 && s.WitnessSHA256 == witness && !s.SealedAt.IsZero() && s.SealedBy != ""
}

// ReturnActivation persists the transfer and the original Owner proof in SQLite.
type ReturnActivation struct {
	Stage       ReturnStage `json:"stage"`
	Seal        ReturnSeal  `json:"seal"`
	ActivatedAt time.Time   `json:"activated_at"`
}
