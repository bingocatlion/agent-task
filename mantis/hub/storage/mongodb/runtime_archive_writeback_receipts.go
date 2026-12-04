// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

func (rows *mongoArchiveRows) projectWritebackReceipts(ctx context.Context) ([]storage.RuntimeArchiveWriteback, error) {
	keys := slices.SortedFunc(maps.Keys(rows.writebackReceipts), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveWriteback, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		prior := rows.writebackReceipts[key]
		change := strings.TrimPrefix(key.Kind, "writeback:")
		_, planKnown := rows.plans[planID{Scope: key.Scope, Change: change}]
		if !planKnown || key.Principal != "@project" || !identifier.MatchString(key.Request) ||
			prior.Count != 1 || prior.CredentialFingerprint != "" {
			return nil, errors.New("MongoDB archive writeback receipt has invalid coordinates or response count")
		}
		var record storage.TaskWritebackRecord
		if err := json.Unmarshal(prior.Body, &record); err != nil {
			return nil, errors.New("MongoDB archive writeback receipt has an invalid historical response")
		}
		report, result := record.Report, record.Receipt
		if record.SQLiteFingerprint || report.Tenant != key.Scope.Tenant || report.Project != key.Scope.Project ||
			report.Change != change || report.ConfirmationID != key.Request || storage.ValidateTaskWritebackReport(report) != nil ||
			result.Acknowledged != len(report.Tasks) || result.FileSHA256 != report.FileSHA256 || result.Outcome != report.Outcome || result.RecordedAt.IsZero() {
			return nil, errors.New("MongoDB archive writeback receipt does not match its original report")
		}
		raw, err := json.Marshal(report)
		if err != nil || digestCredential(string(raw)) != prior.Fingerprint {
			return nil, errors.New("MongoDB archive writeback receipt has an invalid report digest")
		}
		if !validHistoricalWritebackSource(report) {
			return nil, errors.New("MongoDB archive writeback receipt has inconsistent checklist source metadata")
		}
		for _, item := range report.Tasks {
			task, found := rows.tasks[taskID{Scope: key.Scope, Task: item.TaskID}]
			if !found || task.Value.Source != "openspec" || task.Value.Change != change || task.Value.Key != item.SpecKey || task.Value.Revision < item.Revision {
				return nil, errors.New("MongoDB archive writeback receipt references an invalid checklist revision")
			}
		}
		out = append(out, storage.RuntimeArchiveWriteback{Project: report.Project, Change: change, ConfirmationID: key.Request,
			Fingerprint: prior.Fingerprint, Record: record})
	}
	return out, nil
}

func validHistoricalWritebackSource(report storage.TaskWritebackReport) bool {
	// Later imports may change the plan digest. Validate the historical report
	// against its own authenticated repository and path instead of the current plan.
	source := report.Tasks[0].Source
	if checkWritebackSource(report, source) != nil {
		return false
	}
	if source == nil {
		return true
	}
	if !identifier.MatchString(source.RepositoryID) || !canonicalRemote(source.Remote) || !storage.ValidSHA256(source.SourceSHA256) {
		return false
	}
	relative := repoidentity.ChecklistPath(".", report.Change)
	root, ok := strings.CutSuffix(source.Path, "/"+relative)
	return source.Path == relative || (ok && repoidentity.OpenSpecRoot(root))
}
