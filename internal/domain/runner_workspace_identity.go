// SPDX-License-Identifier: GPL-3.0-only

package domain

import "crypto/sha256"

// RunnerWorkspaceIdentityMarker is stored in the run directory above its
// executable workspace and is protected by the native sandbox.
const RunnerWorkspaceIdentityMarker = ".mantis-workspace-identity"

func ValidRunnerWorkspaceIdentity(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	for _, c := range value {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
