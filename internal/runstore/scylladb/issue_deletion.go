// SPDX-License-Identifier: GPL-3.0-only

package scylladb

const (
	issueDeletionKind     = 8
	issueDeletionAuditing = "auditing"
	issueDeletionApplying = "applying"
	issueDeletionRetiring = "retiring"
	issueDeletionComplete = "deleted"
)

func validIssueDeletionState(state string) bool {
	switch state {
	case "", issueDeletionAuditing, issueDeletionApplying, issueDeletionRetiring, issueDeletionComplete:
		return true
	}
	return false
}
