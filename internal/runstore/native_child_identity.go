// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"crypto/sha256"
	"fmt"
)

const (
	NativeRunnerChildRunPrefix  = "run-sop-"
	NativeRunnerChildMaxLineage = 6
)

// NativeRunnerChildRunID is the durable identity of a native SOP publication
// attempt across execution stores.
func NativeRunnerChildRunID(parent, node string, attempt int) string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%q/%q/%d", parent, node, attempt))
	return fmt.Sprintf("%s%x", NativeRunnerChildRunPrefix, digest[:20])
}
