// SPDX-License-Identifier: GPL-3.0-only

package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
)

// RunnerRecoveryHead is evidence only. Neither a migration reader nor a
// workspace request may grant the right to publish a workspace.
type RunnerRecoveryHead struct {
	StageSHA256, HistorySHA256                    string
	ProjectID, RunID, RunnerID                    string
	ResponsibleUserID, RunnerOwnerID              int64
	NodeAttempt                                   int
	ArchiveID, SHA256                             string
	Size                                          int64
	CleanupTask, CleanupWitness, OriginalIdentity string
	CleanupGeneration                             int
}

func (h RunnerRecoveryHead) Valid() bool {
	id, err := hex.DecodeString(h.ArchiveID)
	return err == nil && len(id) == 16 && hex.EncodeToString(id) == h.ArchiveID && h.ArchiveID != strings.Repeat("0", 32) &&
		h.ProjectID != "" && h.RunID != "" && h.RunnerID != "" && h.ResponsibleUserID > 0 && h.RunnerOwnerID > 0 &&
		h.NodeAttempt > 0 && h.Size > 0 && h.CleanupGeneration > 0 && strings.HasPrefix(h.CleanupTask, "rt-scc-") &&
		ValidRunnerWorkspaceIdentity(strings.TrimPrefix(h.CleanupTask, "rt-scc-")) &&
		ValidRunnerWorkspaceIdentity(h.StageSHA256) && ValidRunnerWorkspaceIdentity(h.HistorySHA256) &&
		ValidRunnerWorkspaceIdentity(h.SHA256) && ValidRunnerWorkspaceIdentity(h.CleanupWitness) && ValidRunnerWorkspaceIdentity(h.OriginalIdentity)
}

// A grant is supplied locally by the recovery authority, never decoded
// from a control frame. Only its opaque scope is echoed on the wire.
type RunnerRecoveryGrant struct {
	Head                           RunnerRecoveryHead
	OperationSHA256, SessionSHA256 string
	UntilMS                        int64
}

func (g RunnerRecoveryGrant) Scope() string {
	data, _ := json.Marshal(g)
	digest := sha256.Sum256(append([]byte("mantis/runner-recovery/v1\x00"), data...))
	return hex.EncodeToString(digest[:])
}

type RunnerRecoveryReceipt struct {
	Scope             string `json:"scope"`
	WorkspaceIdentity string `json:"workspaceIdentity"`
}
