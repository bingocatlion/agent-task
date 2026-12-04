// SPDX-License-Identifier: GPL-3.0-only
package storage

import "context"

// MigrationRecord identifies the exact migration applied and its audit timestamp.
type MigrationRecord struct {
	Version    int    `json:"version"`
	Filename   string `json:"filename"`
	SHA256     string `json:"sha256"`
	Origin     string `json:"origin"`
	RecordedAt string `json:"recorded_at"`
	State      string `json:"state,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	BatchID    string `json:"batch_id,omitempty"`
}

// MigrationAttempt records ownership and outcome of an attempt to apply a version.
type MigrationAttempt struct {
	Version    int    `json:"version"`
	InstanceID string `json:"instance_id"`
	BatchID    string `json:"batch_id"`
	State      string `json:"state"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at,omitempty"`
	LeaseUntil string `json:"lease_until,omitempty"`
}

// MigrationStatus reports the current and target schema for a selected engine.
type MigrationStatus struct {
	Version       int                `json:"version"`
	TargetVersion int                `json:"target_version"`
	History       []MigrationRecord  `json:"history"`
	Pending       []MigrationRecord  `json:"pending,omitempty"`
	Attempts      []MigrationAttempt `json:"attempts,omitempty"`
	Recorded      []MigrationRecord  `json:"-"`
}

// SchemaOps owns backend-specific version inspection and application of migrations.
type SchemaOps interface {
	Audit(context.Context) (MigrationStatus, error)
	Migrate(context.Context) (MigrationStatus, error)
	Identity(context.Context) (Identity, error)
}
