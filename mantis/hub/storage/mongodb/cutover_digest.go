// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// A tenant digest covers all managed rows, including rows not yet projected for
// cross-engine import. Writers and verifiers visit collections in name order
// and BSON documents in _id order. Each raw BSON document is length-prefixed.
type tenantCatalogDigest struct {
	hash.Hash
}

func newTenantCatalogDigest(tenant string) tenantCatalogDigest {
	digest := tenantCatalogDigest{Hash: sha256.New()}
	digest.Write([]byte("mantis/mongodb/tenant-catalog/v1\x00" + tenant + "\x00"))
	return digest
}

func (d tenantCatalogDigest) add(collection string, raw bson.Raw) {
	d.Write([]byte(collection + "\x00"))
	d.Write(raw)
}

func (d tenantCatalogDigest) finish(version int) string {
	var trailer [9]byte
	// The zero separator cannot be the start of a managed collection name.
	binary.BigEndian.PutUint64(trailer[1:], uint64(version))
	d.Write(trailer[:])
	return hex.EncodeToString(d.Sum(nil))
}
