// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func archiveExecutionFamily(family, coordinate string) bool {
	switch family {
	case "lease", "recovery", "writeback":
		return true
	case "receipt":
		kind, _, _ := strings.Cut(coordinate, "/")
		return kind == "claim-task" || kind == "claim-next" || kind == "handoff-next" || kind == "writeback"
	default:
		return false
	}
}

func projectArchiveExecution(ctx context.Context, archive storage.RuntimeArchive, records map[string][]byte,
	execution map[string][]byte, projects map[string]*archiveProject) (storage.RuntimeArchiveExecution, error) {
	var empty, out storage.RuntimeArchiveExecution
	agents := make(map[string]storage.RuntimeArchiveAgent)
	for _, agent := range archive.Authority.Agents {
		agents[agent.ID] = agent
	}
	credentials := make(map[string]storage.RuntimeArchiveCredential)
	for _, credential := range archive.Authority.Credentials {
		credentials[credential.Digest] = credential
	}
	grants := make(map[string]storage.RuntimeArchiveGrant)
	for _, grant := range archive.Authority.Grants {
		grants[grantKey(grant.Project, grant.AgentID)] = grant
	}
	for _, key := range slices.Sorted(maps.Keys(execution)) {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		projectID, taskID, _ := strings.Cut(coordinate, "/")
		body := execution[key]
		switch family {
		case "lease", "recovery":
			project := projects[projectID]
			if project == nil {
				return empty, ErrNodeIntegrity
			}
			task, found := project.tasks[taskID]
			holder, agentFound := agents[task.Holder]
			grant, granted := grants[grantKey(projectID, task.Holder)]
			if !found || !agentFound || !granted || holder.Owner || task.Status != "doing" ||
				task.Generation < 1 || task.Attempt < 1 || task.LeaseUntil == nil || task.LeaseUntil.IsZero() {
				return empty, ErrNodeIntegrity
			}
			if family == "lease" {
				digest, err := decodeArchiveValue[string](body)
				if err != nil || !validNodeRef(digest) {
					return empty, ErrNodeIntegrity
				}
				out.Leases = append(out.Leases, storage.RuntimeArchiveLease{Project: projectID, TaskID: task.ID, Holder: task.Holder,
					Generation: task.Generation, Attempt: task.Attempt, Expires: *task.LeaseUntil, Digest: digest})
				continue
			}
			ticket, err := decodeArchiveValue[runtimeRecovery](body)
			if err != nil || ticket.Agent != task.Holder || !validNodeRef(ticket.Digest) ||
				ticket.Generation < 1 || ticket.GrantEpoch < 1 || ticket.GrantEpoch > grant.CredentialEpoch ||
				ticket.ExpiresAt.IsZero() || ticket.ExpiresAt.After(*task.LeaseUntil) || !validArchivedRecoveryResult(ticket, task) {
				return empty, ErrNodeIntegrity
			}
			out.RecoveryTickets = append(out.RecoveryTickets, storage.RuntimeArchiveRecoveryTicket{
				Project: projectID, TaskID: task.ID, AgentID: ticket.Agent, Generation: ticket.Generation,
				GrantEpoch: ticket.GrantEpoch, Expires: ticket.ExpiresAt, Digest: ticket.Digest, Result: ticket.Result})
		case "writeback":
			intent, err := projectArchiveWritebackIntent(coordinate, body, records, projects)
			if err != nil {
				return empty, err
			}
			out.PendingWritebacks = append(out.PendingWritebacks, intent)
		case "receipt":
			kind, rest, _ := strings.Cut(coordinate, "/")
			if kind == "writeback" {
				record, err := projectArchiveWriteback(rest, body, archive.Tenant, projects)
				if err != nil {
					return empty, err
				}
				out.Writebacks = append(out.Writebacks, record)
				continue
			}
			claim, err := projectArchiveClaim(kind, rest, body, projects, credentials)
			if err != nil {
				return empty, err
			}
			out.ClaimReceipts = append(out.ClaimReceipts, claim)
		}
	}
	for projectID, project := range projects {
		for _, task := range project.tasks {
			if task.Status == "doing" {
				if execution[leaseKey(projectID, task.ID)] == nil {
					return empty, ErrNodeIntegrity
				}
			} else if task.Holder != "" || task.LeaseUntil != nil {
				return empty, ErrNodeIntegrity
			}
			if task.Source == "openspec" && task.Status == "done" && task.Revision > 0 && task.SyncStatus != "synced" &&
				execution[reviewWritebackKey(projectID, task.Change, task.ID)] == nil {
				return empty, ErrNodeIntegrity
			}
		}
	}
	return out, nil
}

func validArchivedRecoveryResult(ticket runtimeRecovery, task storage.RuntimeTask) bool {
	if ticket.Result == nil {
		return ticket.Generation == task.Generation
	}
	result := ticket.Result
	return ticket.Generation < math.MaxInt64 && result.LeaseGeneration == ticket.Generation+1 && result.LeaseGeneration == task.Generation &&
		result.TaskID == task.ID && result.AgentID == task.Holder && result.Token == "" &&
		result.Attempt == task.Attempt && result.Version > 0 && result.Version <= task.Version &&
		!result.LeaseUntil.IsZero() && !result.LeaseUntil.After(*task.LeaseUntil)
}

func projectArchiveClaim(kind, coordinate string, body []byte, projects map[string]*archiveProject,
	credentials map[string]storage.RuntimeArchiveCredential) (storage.RuntimeArchiveClaimReceipt, error) {
	var empty storage.RuntimeArchiveClaimReceipt
	fields := strings.Split(coordinate, "/")
	if len(fields) != 3 || projects[fields[0]] == nil || !storage.ValidRuntimeIdentifier(fields[1]) || !storage.ValidRuntimeIdentifier(fields[2]) {
		return empty, ErrNodeIntegrity
	}
	receipt, err := decodeArchiveValue[storage.Receipt](body)
	credential, found := credentials[receipt.CredentialFingerprint]
	// An encrypted "null" response is at least four bytes plus the GCM nonce and tag.
	if err != nil || !validNodeRef(receipt.Fingerprint) || len(receipt.Body) < 32 || !found ||
		credential.AgentID != fields[1] || credential.Project != fields[0] {
		return empty, ErrNodeIntegrity
	}
	key := storage.CommandKey{Project: fields[0], Principal: fields[1], RequestID: fields[2], Kind: kind}
	return storage.RuntimeArchiveClaimReceipt{CommandKey: key, Receipt: receipt}, nil
}

func projectArchiveWritebackIntent(coordinate string, body []byte, records map[string][]byte,
	projects map[string]*archiveProject) (storage.RuntimeArchiveWritebackIntent, error) {
	var empty storage.RuntimeArchiveWritebackIntent
	fields := strings.Split(coordinate, "/")
	if len(fields) != 3 || projects[fields[0]] == nil {
		return empty, ErrNodeIntegrity
	}
	project := projects[fields[0]]
	plan, hasPlan := project.plans[fields[1]]
	task, hasTask := project.tasks[fields[2]]
	intent, err := decodeArchiveValue[reviewWritebackIntent](body)
	if err != nil || !hasPlan || !hasTask || task.Change != fields[1] || intent.Change != task.Change ||
		intent.TaskID != task.ID || intent.SpecKey != task.Key || task.Source != "openspec" || task.Status != "done" ||
		(task.SyncStatus != "pending" && task.SyncStatus != "conflict") || intent.Revision != task.Revision || intent.Revision < 1 || !slices.Contains(plan.Keys, task.Key) {
		return empty, ErrNodeIntegrity
	}
	entry, err := decodeArchiveValue[checklistTask](records[checklistTaskKey(fields[0], intent.Change, intent.SpecKey)])
	if err != nil || entry.ID != task.ID || !validNodeRef(entry.Fingerprint) {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveWritebackIntent{Project: fields[0], Change: intent.Change, TaskID: task.ID, SpecKey: task.Key,
		Revision: intent.Revision, Fingerprint: entry.Fingerprint}, nil
}

func projectArchiveWriteback(coordinate string, body []byte, tenant string,
	projects map[string]*archiveProject) (storage.RuntimeArchiveWriteback, error) {
	var empty storage.RuntimeArchiveWriteback
	fields := strings.Split(coordinate, "/")
	if len(fields) != 3 || projects[fields[0]] == nil {
		return empty, ErrNodeIntegrity
	}
	project := projects[fields[0]]
	if _, found := project.plans[fields[1]]; !found {
		return empty, ErrNodeIntegrity
	}
	receipt, err := decodeArchiveValue[runtimeWritebackReceipt](body)
	if err != nil {
		return empty, err
	}
	report, result := receipt.Record.Report, receipt.Record.Receipt
	if receipt.Record.SQLiteFingerprint || report.ConfirmationID != fields[2] || report.Tenant != tenant || report.Project != fields[0] || report.Change != fields[1] ||
		storage.ValidateTaskWritebackReport(report) != nil || result.Acknowledged != len(report.Tasks) ||
		result.Outcome != report.Outcome || result.FileSHA256 != report.FileSHA256 || result.RecordedAt.IsZero() {
		return empty, ErrNodeIntegrity
	}
	raw, err := json.Marshal(report)
	if err != nil || contentRef(raw) != receipt.Fingerprint {
		return empty, ErrNodeIntegrity
	}
	for _, item := range report.Tasks {
		task, found := project.tasks[item.TaskID]
		if !found || task.Change != report.Change || task.Key != item.SpecKey || task.Revision < item.Revision {
			return empty, ErrNodeIntegrity
		}
	}
	return storage.RuntimeArchiveWriteback{Project: report.Project, Change: report.Change, ConfirmationID: report.ConfirmationID,
		Fingerprint: receipt.Fingerprint, Record: receipt.Record}, nil
}
