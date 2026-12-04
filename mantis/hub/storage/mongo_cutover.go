// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"encoding/hex"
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

func (seal MongoCutoverSeal) Valid() bool {
	return seal.MongoCutoverTarget.Valid() && seal.SealedEpoch > seal.Source.Epoch &&
		seal.SealedEpoch-1 == seal.Source.Epoch && !seal.SealedAt.IsZero()
}
