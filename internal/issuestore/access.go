// SPDX-License-Identifier: GPL-3.0-only

// Package issuestore defines persistence contracts for execution requirements.
package issuestore

type ProjectReader interface {
	// Missing requirements are absent. These reads expose only project IDs.
	IssueProjectID(id string) (string, error)
	IssueProjectIDs(ids []string) (map[string]string, error)
}
