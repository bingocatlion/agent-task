// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// ReturnOwnerProof binds the Owner verifier to this frozen PostgreSQL return epoch.
func ReturnOwnerProof(source CutoverReturn, credentialDigest string) string {
	binding := fmt.Sprintf("mantis-return-owner/v1\x00%s\x00%s\x00%s\x00%d\x00%s",
		source.Tenant, source.TargetID, source.CutoverID, source.Epoch, credentialDigest)
	digest := sha256.Sum256([]byte(binding))
	return hex.EncodeToString(digest[:])
}
