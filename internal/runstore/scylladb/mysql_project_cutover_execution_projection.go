// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/workflowstore"
)

type MySQLScyllaCutoverExecutionProjectionReceipt struct {
	Kind                   string                                      `json:"kind"`
	PlanSHA256             string                                      `json:"planSha256"`
	ArchiveSHA256          string                                      `json:"archiveSha256"`
	NativeSnapshotSHA256   string                                      `json:"nativeSnapshotSha256"`
	FamilyProjectionSHA256 string                                      `json:"familyProjectionSha256"`
	Ordinary               MySQLScyllaCutoverOrdinaryProjectionReceipt `json:"ordinary"`
	DependencySHA256       string                                      `json:"dependencySha256"`
	WorkflowsSHA256        string                                      `json:"workflowsSha256"`
	RowsSHA256             string                                      `json:"rowsSha256"`
	Relations              map[string]int                              `json:"relations"`
}

type MySQLScyllaCutoverExecutionProjection struct {
	Receipt       MySQLScyllaCutoverExecutionProjectionReceipt
	Dependencies  executionstorage.ScyllaMySQLFamilyDependencies `json:"-"`
	Workflows     []domain.WorkflowDefinition                    `json:"-"`
	Rows          []executionstorage.MySQLReverseStageRow        `json:"-"`
	DeletedRunIDs []string                                       `json:"-"`
}

const cutoverExecutionMySQLProjectionKind = "scylladb-mysql-cutover-execution-projection-v1"

// ProjectMySQLExecutionRows prepares the ordinary and family rows together
// for physical MySQL readback. The ordinary receipt still accounts for work
// requiring additional source evidence. This evidence grants no write authority.
func (archive MySQLScyllaCutoverFamilyArchive) ProjectMySQLExecutionRows(planSHA256, archiveSHA256 string) (MySQLScyllaCutoverExecutionProjection, error) {
	var result MySQLScyllaCutoverExecutionProjection
	if archive.Dependencies == nil || archive.OrdinaryDependencies == nil {
		return result, errors.New("ScyllaDB execution projection requires the approved family and ordinary project rosters")
	}
	family, err := archive.ProjectMySQLFamilyRows(planSHA256, archiveSHA256)
	if err != nil {
		return result, err
	}
	return archive.projectMySQLExecutionRows(planSHA256, archiveSHA256, family)
}

func (archive MySQLScyllaCutoverFamilyArchive) projectMySQLExecutionRows(planSHA256, archiveSHA256 string,
	family MySQLScyllaCutoverFamilyProjection,
) (MySQLScyllaCutoverExecutionProjection, error) {
	var result MySQLScyllaCutoverExecutionProjection
	ordinary, err := archive.ProjectMySQLOrdinaryRows(planSHA256, archiveSHA256)
	if err != nil {
		return result, err
	}
	familyWorkflows, err := archive.MySQLFamilyWorkflowRevisions(planSHA256)
	if err != nil {
		return result, err
	}
	deps, workflows, err := mergeCutoverExecutionAuthority(*archive.Dependencies, *archive.OrdinaryDependencies, familyWorkflows, ordinary.Workflows)
	if err != nil {
		return result, err
	}
	receipt := MySQLScyllaCutoverExecutionProjectionReceipt{Kind: cutoverExecutionMySQLProjectionKind,
		PlanSHA256: planSHA256, ArchiveSHA256: archiveSHA256, NativeSnapshotSHA256: archive.Plan.NativeSnapshotSHA256, Ordinary: ordinary.Receipt}
	receipt.FamilyProjectionSHA256, err = hashMySQLScyllaReport(family.Receipt)
	if err != nil {
		return result, err
	}
	receipt.DependencySHA256, err = deps.Digest()
	if err != nil {
		return result, err
	}
	receipt.WorkflowsSHA256, err = hashMySQLScyllaReport(workflows)
	if err != nil {
		return result, err
	}
	familyRows, err := cutoverMySQLFamilyRows(family)
	if err != nil {
		return result, err
	}
	binding := []string{receipt.Kind, planSHA256, archiveSHA256, receipt.NativeSnapshotSHA256, receipt.FamilyProjectionSHA256,
		ordinary.Receipt.RowsSHA256, receipt.DependencySHA256, receipt.WorkflowsSHA256}
	digest, relations, rows, err := executionstorage.BindScyllaMySQLCutoverRunRows(binding, slices.Concat(familyRows, ordinary.Rows, ordinary.RunnerRows))
	if err != nil {
		return result, fmt.Errorf("ScyllaDB execution projection has conflicting rows across the two Run scopes: %w", err)
	}
	receipt.RowsSHA256, receipt.Relations = digest, relations
	return MySQLScyllaCutoverExecutionProjection{Receipt: receipt, Dependencies: deps, Workflows: workflows, Rows: rows,
		DeletedRunIDs: ordinary.DeletedRunIDs}, nil
}

func checkCutoverExecutionReturnReady(ordinary MySQLScyllaCutoverOrdinaryProjectionReceipt) error {
	if ordinary.UnsettledCommands != 0 || ordinary.RunnerDeferredRuns != 0 {
		return fmt.Errorf("ScyllaDB execution return has %d unsettled commands and %d runs requiring additional Runner evidence",
			ordinary.UnsettledCommands, ordinary.RunnerDeferredRuns)
	}
	if ordinary.SealedCommands != ordinary.ProjectedSeals || ordinary.DeletedCommands != ordinary.ProjectedDeletions || ordinary.AbandonedCommands != 0 {
		return fmt.Errorf("ScyllaDB execution return requires MySQL dispatch history for %d sealed, %d deleted and %d abandoned commands",
			ordinary.SealedCommands-ordinary.ProjectedSeals, ordinary.DeletedCommands-ordinary.ProjectedDeletions, ordinary.AbandonedCommands)
	}
	return nil
}

func mergeCutoverExecutionAuthority(family, ordinary executionstorage.ScyllaMySQLFamilyDependencies,
	familyWorkflows, ordinaryWorkflows []domain.WorkflowDefinition,
) (executionstorage.ScyllaMySQLFamilyDependencies, []domain.WorkflowDefinition, error) {
	var result executionstorage.ScyllaMySQLFamilyDependencies
	projects := make(map[string]executionstorage.ScyllaMySQLFamilyProject)
	for _, project := range slices.Concat(family.Projects, ordinary.Projects) {
		if prior, exists := projects[project.ID]; exists && !reflect.DeepEqual(prior, project) {
			return result, nil, errors.New("ScyllaDB execution projection has conflicting project membership")
		}
		projects[project.ID] = project
	}
	accounts := make(map[int64]executionstorage.ScyllaMySQLFamilyAccount)
	logins := make(map[string]int64)
	for _, account := range slices.Concat(family.Accounts, ordinary.Accounts) {
		if prior, exists := accounts[account.ID]; exists && prior != account ||
			logins[account.CanonicalName] != 0 && logins[account.CanonicalName] != account.ID {
			return result, nil, errors.New("ScyllaDB execution projection has conflicting historical accounts")
		}
		accounts[account.ID], logins[account.CanonicalName] = account, account.ID
	}
	workflows := make(map[cutoverFamilyWorkflowKey]domain.WorkflowDefinition)
	for _, workflow := range slices.Concat(familyWorkflows, ordinaryWorkflows) {
		key := familyWorkflowKey(workflow)
		if prior, exists := workflows[key]; exists && !workflowstore.SameRevision(prior, workflow) {
			return result, nil, errors.New("ScyllaDB execution projection has conflicting frozen workflow revisions")
		}
		workflows[key] = workflow
	}
	result.Projects = make([]executionstorage.ScyllaMySQLFamilyProject, 0, len(projects))
	for _, id := range slices.Sorted(maps.Keys(projects)) {
		result.Projects = append(result.Projects, projects[id])
	}
	result.Accounts = make([]executionstorage.ScyllaMySQLFamilyAccount, 0, len(accounts))
	for _, id := range slices.Sorted(maps.Keys(accounts)) {
		result.Accounts = append(result.Accounts, accounts[id])
	}
	return result, sortedCutoverWorkflowDefinitions(workflows), nil
}
