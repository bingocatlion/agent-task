package storage

import (
	"context"
	"time"
)

// SnapshotFile describes one durable member of a backup bundle.
type SnapshotFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type SnapshotManifest struct {
	Format         string               `json:"format"`
	Engine         string               `json:"engine"`
	SchemaVersion  int                  `json:"schema_version"`
	CreatedAt      time.Time            `json:"created_at"`
	Files          []SnapshotFile       `json:"files"`
	ContentKeys    []SnapshotContentKey `json:"content_keys,omitempty"`
	Cutover        *SnapshotCutover     `json:"cutover,omitempty"`
	PostgresReturn *CutoverReturn       `json:"postgres_return,omitempty"`
	ReturnSeal     *ReturnSeal          `json:"return_seal,omitempty"`
}

// SnapshotCutover binds the manifest to the frozen source epoch within its database image.
type SnapshotCutover struct {
	Epoch     int64  `json:"epoch"`
	CutoverID string `json:"cutover_id"`
}

// SnapshotContentKey checks separately supplied recovery material without exporting keys.
type SnapshotContentKey struct {
	Tenant string `json:"tenant"`
	ID     string `json:"id"`
	Tag    string `json:"verification_tag"`
}

// SnapshotExporter exports authoritative data and its external objects.
type SnapshotExporter interface {
	Backup(context.Context, string) (SnapshotManifest, error)
}
