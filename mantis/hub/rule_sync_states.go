// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RuleSyncScope = storage.RuleSyncScope
type RuleSyncReport = storage.RuleSyncReport
type RuleSyncReceipt = storage.RuleSyncReceipt
type RuleSyncStatus = storage.RuleSyncStatus
type RuleSyncOverview = storage.RuleSyncOverview

func normalizeRuleSyncScope(actor Actor, in *RuleSyncScope) error {
	if err := projectAccess(actor, in.Project); err != nil {
		return err
	}
	in.Machine = strings.TrimSpace(in.Machine)
	if in.Machine == "" || len(in.Machine) > 128 || !utf8.ValidString(in.Machine) ||
		strings.ContainsFunc(in.Machine, unicode.IsControl) || !canonicalSnapshotDigest(in.WorkspaceID) ||
		(in.RepositoryID != "" && !validID(in.RepositoryID)) {
		return fault("VALIDATION", "Supply a machine name and a SHA-256 workspace identifier.")
	}
	if in.Target == "" {
		in.Target = "codex"
	}
	if in.Target == "claude" && in.ClaudeMode == "" {
		in.ClaudeMode = "inline"
	}
	if !validSessionRuleTarget(in.Target) || (in.Target == "claude" && in.ClaudeMode != "inline" && in.ClaudeMode != "import") ||
		(in.Target != "claude" && in.ClaudeMode != "") {
		return fault("VALIDATION", "Supply a supported client target and, for Claude, inline or import mode.")
	}
	return nil
}

func ruleSyncQuery(in RuleSyncScope) RuleQuery {
	return RuleQuery{Project: in.Project, RepositoryID: in.RepositoryID, Target: in.Target, ClaudeMode: in.ClaudeMode, Format: "files"}
}

func (s *Store) GetRuleSyncStatus(ctx context.Context, actor Actor, in RuleSyncScope) (RuleSyncStatus, error) {
	if err := normalizeRuleSyncScope(actor, &in); err != nil {
		return RuleSyncStatus{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RuleSyncStatus, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, in.Project); err != nil {
			return RuleSyncStatus{}, err
		}
		manifest, err := s.renderProjectRules(ctx, tx, actor, ruleSyncQuery(in), nil)
		if err != nil {
			return RuleSyncStatus{}, err
		}
		receipt, err := sqlite.FindRuleSyncReceipt(ctx, tx, actor.ID, in)
		status := RuleSyncStatus{RuleSyncScope: in, CurrentDigest: manifest.Digest, Receipt: receipt, State: "unreported",
			CanReport: writerTool.permits(actor)}
		if receipt != nil {
			status.State = "out_of_date"
			if receipt.ClaudeMode == in.ClaudeMode && receipt.ManifestDigest == manifest.Digest {
				status.State = "current"
			}
		}
		return status, err
	})
}

func (s *Store) ReportRuleSync(ctx context.Context, actor Actor, in RuleSyncReport) (RuleSyncReceipt, error) {
	if !writerTool.permits(actor) {
		return RuleSyncReceipt{}, fault("FORBIDDEN", "A project writing credential is required to record a rules sync.")
	}
	if err := normalizeRuleSyncScope(actor, &in.RuleSyncScope); err != nil {
		return RuleSyncReceipt{}, err
	}
	if !validID(in.RequestID) || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 || !canonicalSnapshotDigest(in.ManifestDigest) {
		return RuleSyncReceipt{}, fault("VALIDATION", "Supply a request ID, reported manifest digest and expected sync revision.")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return RuleSyncReceipt{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "report_rule_sync", RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (RuleSyncReceipt, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return RuleSyncReceipt{}, err
		}
		current, err := sqlite.FindRuleSyncReceipt(ctx, tx, actor.ID, in.RuleSyncScope)
		if err != nil {
			return RuleSyncReceipt{}, err
		}
		var revision int64
		if current != nil {
			revision = current.Revision
		}
		if revision != *in.ExpectedRevision {
			return RuleSyncReceipt{}, fault("VERSION_CONFLICT", "The workspace receipt changed. Refresh its status and retry.")
		}
		manifest, err := s.renderProjectRules(ctx, tx, actor, ruleSyncQuery(in.RuleSyncScope), nil)
		if err != nil {
			return RuleSyncReceipt{}, err
		}
		if manifest.Digest != in.ManifestDigest {
			return RuleSyncReceipt{}, fault("VERSION_CONFLICT", "Published rules changed before confirmation. Synchronize the current manifest.")
		}
		receipt := RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: actor.ID, RequestID: in.RequestID, Revision: revision + 1,
			ManifestDigest: in.ManifestDigest, SyncedAt: time.UnixMilli(now).UTC()}
		if err := sqlite.SaveRuleSyncReceipt(ctx, tx, receipt, now); err != nil {
			return RuleSyncReceipt{}, err
		}
		return receipt, event(ctx, tx, in.Project, "", actor.ID, "rule.synced", in.Target, now)
	})
}

func (s *Store) ListRuleSyncReceipts(ctx context.Context, actor Actor, in projectRef) ([]RuleSyncReceipt, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]RuleSyncReceipt, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, in.Project); err != nil {
			return nil, err
		}
		return sqlite.ListRuleSyncReceipts(ctx, tx, storage.RuntimeActor{ID: actor.ID, Owner: actor.Owner}, in.Project)
	})
}

func (s *Store) ListRuleSyncStatuses(ctx context.Context, actor Actor, project string) ([]RuleSyncOverview, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]RuleSyncOverview, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, project); err != nil {
			return nil, err
		}
		receipts, err := sqlite.ListRuleSyncReceipts(ctx, tx, storage.RuntimeActor{ID: actor.ID, Owner: actor.Owner}, project)
		if err != nil {
			return nil, err
		}
		out := make([]RuleSyncOverview, 0, len(receipts))
		actors := map[string]Actor{actor.ID: actor}
		type manifestKey struct {
			principal string
			query     RuleQuery
		}
		digests := map[manifestKey]string{}
		for _, receipt := range receipts {
			reporter, found := actors[receipt.Principal]
			if !found {
				reporter, err = s.readRuleSyncReporter(ctx, tx, receipt.Principal, project)
				if err != nil {
					return nil, err
				}
				actors[receipt.Principal] = reporter
			}
			key := manifestKey{receipt.Principal, ruleSyncQuery(receipt.RuleSyncScope)}
			digest, found := digests[key]
			if !found && reporter.ID != "" {
				digest, err = s.ruleSyncManifestDigest(ctx, tx, reporter, key.query)
				if err != nil {
					return nil, err
				}
				digests[key] = digest
			}
			state := "unavailable"
			if digest != "" {
				state = "out_of_date"
				if digest == receipt.ManifestDigest {
					state = "current"
				}
			}
			out = append(out, RuleSyncOverview{Receipt: receipt, State: state})
		}
		return out, nil
	})
}

// The Owner compares each receipt with the reporting Agent's current view,
// including its Git ref permissions. Agent readers only use their own actor.
func (s *Store) readRuleSyncReporter(ctx context.Context, tx *sql.Tx, id, project string) (Actor, error) {
	record, digest, err := sqlite.ReadRuleSyncReporter(ctx, tx, id, project, s.now().UnixMilli())
	if errors.Is(err, sql.ErrNoRows) {
		return Actor{}, nil
	}
	actor := runtimeActor(record, "")
	actor.credentialHash = digest
	return actor, err
}

func (s *Store) ruleSyncManifestDigest(ctx context.Context, tx *sql.Tx, actor Actor, query RuleQuery) (string, error) {
	manifest, err := s.renderProjectRules(ctx, tx, actor, query, nil)
	if err != nil {
		switch PublicFault(err).Code {
		case "RULE_TEMPLATE", "UNAUTHORIZED", "FORBIDDEN", "NOT_FOUND":
			return "", nil
		default:
			return "", err
		}
	}
	return manifest.Digest, nil
}
