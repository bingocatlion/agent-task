// SPDX-License-Identifier: GPL-3.0-only
package storage

import "time"

// MinScyllaOwnerCredentialLength also covers an existing Owner after migration.
const MinScyllaOwnerCredentialLength = 16

// ScyllaCutoverTarget binds a durably staged destination to one ScyllaDB archive.
type ScyllaCutoverTarget struct {
	Tenant         string `json:"tenant"`
	TargetID       string `json:"target_id"`
	Root           string `json:"root"`
	ArchiveSHA256  string `json:"archive_sha256"`
	Revision       int64  `json:"revision"`
	StorageEpoch   int64  `json:"storage_epoch"`
	CatalogVersion int    `json:"catalog_version"`
}

// ScyllaCutoverSeal records exclusive transfer of write authority to the staged destination.
type ScyllaCutoverSeal struct {
	Target           ScyllaCutoverTarget `json:"target"`
	Operation        string              `json:"operation"`
	FreezeGeneration int64               `json:"freeze_generation"`
	SealGeneration   int64               `json:"seal_generation"`
	SealedAt         time.Time           `json:"sealed_at"`
}
