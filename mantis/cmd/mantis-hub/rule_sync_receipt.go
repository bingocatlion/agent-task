// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"mantis.local/mantis/hub"
)

func workspaceSyncStatus(ctx context.Context, c apiClient, root *os.Root, in hub.RuleQuery, machine, digest string) (hub.RuleSyncStatus, error) {
	var status hub.RuleSyncStatus
	machine = strings.TrimSpace(machine)
	if machine == "" {
		var err error
		machine, err = os.Hostname()
		if err != nil || machine == "" {
			return status, errors.New("supply -machine to identify this workspace")
		}
	}
	workspace, err := filepath.Abs(root.Name())
	if err != nil {
		return status, err
	}
	workspace, err = filepath.EvalSymlinks(workspace)
	if err != nil {
		return status, err
	}
	mode := in.ClaudeMode
	if in.Target == "claude" && mode == "" {
		mode = "inline"
	}
	scope := hub.RuleSyncScope{Project: in.Project, RepositoryID: in.RepositoryID, Target: in.Target, ClaudeMode: mode,
		Machine: strings.TrimSpace(machine), WorkspaceID: ruleChecksum(filepath.ToSlash(workspace))}
	if err := c.call(ctx, http.MethodPost, "/rules/workspaces/status", scope, &status); err != nil {
		return status, err
	}
	if status.RuleSyncScope != scope || status.CurrentDigest != digest {
		return status, errors.New("published rules or workspace scope changed during preview; retry the command")
	}
	return status, nil
}

func reportInstalledRules(ctx context.Context, c apiClient, status hub.RuleSyncStatus, digest string) (hub.RuleSyncReceipt, error) {
	revision := int64(0)
	if status.Receipt != nil {
		revision = status.Receipt.Revision
	}
	report := hub.RuleSyncReport{RuleSyncScope: status.RuleSyncScope, ManifestDigest: digest, ExpectedRevision: &revision}
	raw, err := json.Marshal(report)
	if err != nil {
		return hub.RuleSyncReceipt{}, err
	}
	report.RequestID = "rule-sync-" + ruleChecksum(string(raw))
	const endpoint = "/rules/workspaces/sync"
	var receipt hub.RuleSyncReceipt
	if err := c.call(ctx, http.MethodPost, endpoint, report, &receipt); err != nil {
		var rejected *hub.Fault
		if ctx.Err() != nil || (errors.As(err, &rejected) && rejected.Code != "COMMIT_UNKNOWN") {
			return hub.RuleSyncReceipt{}, err
		}
		if retryErr := c.call(ctx, http.MethodPost, endpoint, report, &receipt); retryErr != nil {
			return hub.RuleSyncReceipt{}, errors.Join(err, retryErr)
		}
	}
	if receipt.RuleSyncScope != report.RuleSyncScope || receipt.ManifestDigest != digest ||
		receipt.Revision != revision+1 || receipt.RequestID != report.RequestID {
		return hub.RuleSyncReceipt{}, errors.New("Hub returned an inconsistent workspace synchronization receipt")
	}
	return receipt, nil
}
