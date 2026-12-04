// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type archiveRuleSyncEvent struct {
	project, principal, target string
	at                         int64
}

func projectArchiveRuleSync(ctx context.Context, out *storage.RuntimeArchive, records map[string][]byte, projects map[string]*archiveProject) error {
	grants := make(map[string]bool, len(out.Authority.Grants))
	for _, grant := range out.Authority.Grants {
		grants[grantKey(grant.Project, grant.AgentID)] = true
	}
	events := make(map[archiveRuleSyncEvent]int)
	for _, project := range out.Projects {
		for _, event := range project.Events {
			if event.Kind == "rule.synced" {
				events[archiveRuleSyncEvent{project.Project.ID, event.Actor, event.Status, event.At.UnixMicro()}]++
			}
		}
	}
	states := make(map[string]storage.RuleSyncReceipt)
	history := make(map[string][]storage.RuleSyncReceipt)
	directories := make(map[string][]storage.RuleSyncReceipt)
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw := records[key]
		family, _, _ := strings.Cut(key, "/")
		switch family {
		case ruleSyncStateFamily:
			row, err := decodeArchiveValue[storage.RuleSyncReceipt](raw)
			if err != nil || !validRuleSyncReceipt(row.Project, row) || key != ruleSyncStateKey(row.Principal, row.RuleSyncScope) {
				return ErrNodeIntegrity
			}
			states[key] = row
			out.RuleSyncStates = append(out.RuleSyncStates, row)
		case ruleSyncIndexFamily:
			rows, err := decodeArchiveValue[[]storage.RuleSyncReceipt](raw)
			if err != nil || len(rows) == 0 {
				return ErrNodeIntegrity
			}
			directories[key] = rows
		case "receipt":
			prior, err := decodeArchiveValue[storage.Receipt](raw)
			if err != nil {
				return err
			}
			row, err := decodeRuleSyncReceipt(key, prior)
			if err != nil || !validArchivedRuleSyncCoordinate(out, projects, grants, row) {
				return ErrNodeIntegrity
			}
			event := archiveRuleSyncEvent{row.Project, row.Principal, row.Target, row.SyncedAt.UnixMicro()}
			if events[event] < 1 {
				return ErrNodeIntegrity
			}
			events[event]--
			state := ruleSyncStateKey(row.Principal, row.RuleSyncScope)
			history[state] = append(history[state], row)
			cmd := storage.CommandKey{Project: row.Project, Principal: row.Principal, Kind: ruleSyncCommand, RequestID: row.RequestID}
			out.RuleSyncReceipts = append(out.RuleSyncReceipts, storage.RuntimeArchiveReceipt{CommandKey: cmd, Receipt: prior})
		default:
			return ErrNodeIntegrity
		}
	}
	for _, remaining := range events {
		if remaining != 0 {
			return ErrNodeIntegrity
		}
	}
	return verifyArchiveRuleSyncStates(ctx, states, history, directories)
}

func validArchivedRuleSyncCoordinate(out *storage.RuntimeArchive, projects map[string]*archiveProject, grants map[string]bool, row storage.RuleSyncReceipt) bool {
	project := projects[row.Project]
	if project == nil || row.SyncedAt.After(out.CommittedAt) || (row.Principal != runtimeOwner && !grants[grantKey(row.Project, row.Principal)]) {
		return false
	}
	if row.RepositoryID == "" {
		return true
	}
	_, found := project.repositories[row.RepositoryID]
	return found
}

func verifyArchiveRuleSyncStates(ctx context.Context, states map[string]storage.RuleSyncReceipt,
	history, directories map[string][]storage.RuleSyncReceipt) error {
	if len(states) != len(history) {
		return ErrNodeIntegrity
	}
	expectedDirectories := make(map[string][]storage.RuleSyncReceipt)
	for key, row := range states {
		if err := ctx.Err(); err != nil {
			return err
		}
		series := history[key]
		if len(series) == 0 || int64(len(series)) != row.Revision {
			return ErrNodeIntegrity
		}
		slices.SortFunc(series, func(a, b storage.RuleSyncReceipt) int { return cmp.Compare(a.Revision, b.Revision) })
		for i, version := range series {
			if version.Revision != int64(i)+1 || (i > 0 && version.SyncedAt.Before(series[i-1].SyncedAt)) {
				return ErrNodeIntegrity
			}
		}
		if row != series[len(series)-1] {
			return ErrNodeIntegrity
		}
		projectIndex := ruleSyncDirectoryKey(row.Project, "")
		expectedDirectories[projectIndex] = append(expectedDirectories[projectIndex], row)
		if row.Principal != runtimeOwner {
			actorIndex := ruleSyncDirectoryKey(row.Project, row.Principal)
			expectedDirectories[actorIndex] = append(expectedDirectories[actorIndex], row)
		}
	}
	if len(expectedDirectories) != len(directories) {
		return ErrNodeIntegrity
	}
	for key, expected := range expectedDirectories {
		slices.SortFunc(expected, compareRuleSyncReceipts)
		if !slices.Equal(directories[key], expected[:min(len(expected), ruleSyncOverviewLimit)]) {
			return ErrNodeIntegrity
		}
	}
	return nil
}
