// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

var errCutoverFamilyReturnDependencies = errors.New("ScyllaDB cutover family return could not bind the exact project and account dependencies")

type cutoverFamilyDependencies struct {
	projects map[string]bool
	accounts map[int64]bool
}

func newCutoverFamilyDependencies() cutoverFamilyDependencies {
	return cutoverFamilyDependencies{projects: map[string]bool{}, accounts: map[int64]bool{}}
}

func (d cutoverFamilyDependencies) capture(row ScyllaMySQLReverseNativeRow) error {
	if row.number("kind") != runFamilyGraphKind {
		return nil
	}
	var run domain.Run
	if decodeRunGraph(row.cell("payload"), &run) != nil || run.ID != row.text("entry_id") {
		return errCutoverFamilyReturnDependencies
	}
	return d.captureRun(run)
}

func (d cutoverFamilyDependencies) captureRun(run domain.Run) error {
	if !validProjectID(run.ExecutionContext.ProjectID) || !familyDependencyAccountID(run.ExecutionContext.ResponsibleUserID) {
		return errCutoverFamilyReturnDependencies
	}
	d.projects[run.ExecutionContext.ProjectID] = true
	d.accounts[run.ExecutionContext.ResponsibleUserID] = true
	for _, node := range run.Nodes {
		if node != nil && node.Approval != nil {
			if !familyDependencyAccountID(node.Approval.UserID) {
				return errCutoverFamilyReturnDependencies
			}
			d.accounts[node.Approval.UserID] = true
		}
	}
	return nil
}

// captureOrdinary collects only accounts proved by a native ordinary command.
// Imported aliases and family heads are already covered by their own audit.
func (d cutoverFamilyDependencies) captureOrdinary(row ScyllaMySQLReverseNativeRow, includeDeleted bool) error {
	active := row.text("command_state") == commandActive && len(row.cell("mysql_dispatch_origin")) == 0
	deleted := includeDeleted && isCutoverNativeDeleted(row)
	if !active && !deleted {
		return nil
	}
	project := row.text("project_id")
	id, err := runIDForCommand(project, row.text("dispatch_key"))
	var run domain.Run
	if err != nil || id != runIDPrefix+row.text("command_id") ||
		decodeRunGraph(row.cell("run_payload"), &run) != nil || run.ID != id ||
		run.ExecutionContext.RunID != id || run.ExecutionContext.ProjectID != project ||
		run.ExecutionContext.ParentRunID != "" {
		return errCutoverFamilyReturnDependencies
	}
	if err := d.captureRun(run); err != nil {
		return err
	}
	var approval *fixedNativeApprovalEvidence
	if raw := row.cell("native_approval"); len(raw) != 0 && (json.Unmarshal(raw, &approval) != nil || approval == nil) {
		return errCutoverFamilyReturnDependencies
	}
	var script fixedNativeScriptEvidence
	if raw := row.cell("native_script"); len(raw) != 0 {
		script, err = readFixedNativeScriptEvidence(raw)
		if err != nil {
			return err
		}
	}
	// A pending current gate has no actor yet. Previously passed chain
	// gates and the current decision must each name their original actor.
	if approval != nil && approval.Decision == nil {
		approval = nil
	}
	for _, gate := range reverseChainApprovals(script, approval) {
		if gate.Decision == nil || !familyDependencyAccountID(gate.Decision.Approver.UserID) {
			return errCutoverFamilyReturnDependencies
		}
		d.accounts[gate.Decision.Approver.UserID] = true
	}
	for _, rework := range script.Reworks {
		if !familyDependencyAccountID(rework.Decision.UserID) {
			return errCutoverFamilyReturnDependencies
		}
		d.accounts[rework.Decision.UserID] = true
	}
	return nil
}

func familyDependencyAccountID(id int64) bool { return id > 0 && id <= maxAccountID }

func (d cutoverFamilyDependencies) accountIDs(projects []executionstorage.ScyllaMySQLFamilyProject) ([]int64, error) {
	if len(projects) != len(d.projects) {
		return nil, errCutoverFamilyReturnDependencies
	}
	accounts := maps.Clone(d.accounts)
	for i, project := range projects {
		if !d.projects[project.ID] || i > 0 && projects[i-1].ID >= project.ID ||
			!familyDependencyAccountID(project.OwnerID) || project.Members == nil ||
			(project.ArchivedAt == nil) != (project.ArchivedBy == 0) {
			return nil, errCutoverFamilyReturnDependencies
		}
		accounts[project.OwnerID] = true
		if project.ArchivedAt != nil {
			if project.ArchivedAt.IsZero() || !familyDependencyAccountID(project.ArchivedBy) {
				return nil, errCutoverFamilyReturnDependencies
			}
			accounts[project.ArchivedBy] = true
		}
		for j, member := range project.Members {
			role, valid := domain.NormalizeProjectMemberRole(member.Role)
			if !valid || role != member.Role || !familyDependencyAccountID(member.UserID) || j > 0 && project.Members[j-1].UserID >= member.UserID {
				return nil, errCutoverFamilyReturnDependencies
			}
			accounts[member.UserID] = true
		}
		if len(accounts) > reverseSourceMaxRows {
			return nil, errCutoverFamilyReturnDependencies
		}
	}
	return slices.Sorted(maps.Keys(accounts)), nil
}

func (d cutoverFamilyDependencies) verify(snapshot executionstorage.ScyllaMySQLFamilyDependencies) (string, error) {
	ids, err := d.accountIDs(snapshot.Projects)
	if err != nil || snapshot.Projects == nil || snapshot.Accounts == nil || len(ids) != len(snapshot.Accounts) {
		return "", errCutoverFamilyReturnDependencies
	}
	names := make(map[string]bool, len(ids))
	for i, account := range snapshot.Accounts {
		canonical, valid := accountLogin(account.CanonicalName)
		if !valid || canonical != account.CanonicalName || names[canonical] || account.ID != ids[i] ||
			(account.State != accountActive && (account.State != accountRetired || account.PlatformRole != "")) {
			return "", errCutoverFamilyReturnDependencies
		}
		names[canonical] = true
	}
	return snapshot.Digest()
}

// Collect only the project roster and canonical account identity under the
// already audited offline catalog. This intentionally does not read a
// project's settings, account password, or current authentication token.
func (target *mySQLScyllaTarget) readFamilyReturnDependencies(ctx context.Context, keys cutoverFamilyDependencies) (executionstorage.ScyllaMySQLFamilyDependencies, string, error) {
	keyspace := target.candidate.Administrator.Keyspace
	projects := ProjectsRepo{session: target.admin, projects: qualifiedTable(keyspace, projectTable)}
	accounts := AccountsRepo{session: target.admin, table: qualifiedTable(keyspace, accountsTable)}
	var zero executionstorage.ScyllaMySQLFamilyDependencies
	result := executionstorage.ScyllaMySQLFamilyDependencies{
		Projects: make([]executionstorage.ScyllaMySQLFamilyProject, 0, len(keys.projects)),
		Accounts: make([]executionstorage.ScyllaMySQLFamilyAccount, 0, len(keys.accounts)),
	}
	for _, id := range slices.Sorted(maps.Keys(keys.projects)) {
		row, found, err := projects.readRecord(ctx, id, false)
		if err != nil || !found {
			return zero, "", errCutoverFamilyReturnDependencies
		}
		project := row.membership()
		result.Projects = append(result.Projects, executionstorage.ScyllaMySQLFamilyProject{
			ID: project.ID, OwnerID: project.OwnerID, Members: project.Members,
			ArchivedAt: project.ArchivedAt, ArchivedBy: project.ArchivedBy,
		})
	}
	accountIDs, err := keys.accountIDs(result.Projects)
	if err != nil {
		return zero, "", err
	}
	for _, id := range accountIDs {
		row, err := accounts.readAccount(ctx, id, false)
		if err != nil || (row.state != accountActive && row.state != accountRetired) {
			return zero, "", errCutoverFamilyReturnDependencies
		}
		result.Accounts = append(result.Accounts, executionstorage.ScyllaMySQLFamilyAccount{
			ID: row.id, CanonicalName: row.canonical, PlatformRole: row.profile.PlatformRole, State: row.state,
		})
	}
	digest, err := keys.verify(result)
	if err != nil {
		return zero, "", err
	}
	return result, digest, nil
}
