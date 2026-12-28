// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const cutoverFamilyReturnSnapshotFormat = "scylladb-mysql-cutover-family-native-cells-v1"

var errCutoverFamilyReturnLineage = errors.New("ScyllaDB cutover family return found incomplete or unsettled Run lineage")

// MySQLScyllaCutoverFamilyReturnPlan describes a read-only native snapshot.
// It grants no permission to stage SQL rows or to resume either runtime.
type MySQLScyllaCutoverFamilyReturnPlan struct {
	Kind                      string `json:"kind"`
	Format                    string `json:"format"`
	CatalogVersion            int    `json:"catalogVersion"`
	VerifiedCutoverSHA256     string `json:"verifiedCutoverSha256"`
	VerifiedFamilySHA256      string `json:"verifiedFamilySha256"`
	NativeSnapshotSHA256      string `json:"nativeSnapshotSha256"`
	NativeRows                int    `json:"nativeRows"`
	RootRuns                  int    `json:"rootRuns"`
	ChildRuns                 int    `json:"childRuns"`
	SealedUnpublishedAttempts int    `json:"sealedUnpublishedAttempts"`
	DependencySHA256          string `json:"dependencySha256,omitempty"`
	OrdinaryDependencySHA256  string `json:"ordinaryDependencySha256,omitempty"`
	OrdinarySealClocksSHA256  string `json:"ordinarySealClocksSha256,omitempty"`
	OrdinaryDeletedDispatches int    `json:"ordinaryDeletedDispatches,omitempty"`
}

// PlanMySQLScyllaCutoverFamilyReturn uses the two frozen MySQL stores and the
// exact independently read v46 receipt to authenticate a new snapshot domain.
// The prior v26 return fence remains part of the original authority checks.
func PlanMySQLScyllaCutoverFamilyReturn(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, original, returned *sql.DB, includeOrdinary bool,
) (MySQLScyllaCutoverFamilyReturnPlan, error) {
	return readMySQLScyllaCutoverFamilyReturn(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		nativeReportSHA256, familySHA256, original, returned, includeOrdinary, nil)
}

func readMySQLScyllaCutoverFamilyReturn(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256 string, original, returned *sql.DB, includeOrdinary bool, archive *MySQLScyllaCutoverFamilyArchive,
) (MySQLScyllaCutoverFamilyReturnPlan, error) {
	var result MySQLScyllaCutoverFamilyReturnPlan
	if candidate.Administrator.Password != "" || !validMySQLHistorySHA256(nativeReportSHA256) || !validMySQLHistorySHA256(familySHA256) {
		return result, errors.New("ScyllaDB family return requires the offline auditor and the verified v42 and v46 receipts")
	}
	_, err := maintainMySQLScyllaCutoverBusinessReport(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		nativeReportSHA256, scyllaCutoverRunFamilyVersion, original, returned,
		func(ctx context.Context, target *mySQLScyllaTarget, state scyllaCutoverCatalogExtension, _ cutoverFrozenSQLSources, _ func(context.Context, scyllaCutoverCatalogExtension) error) error {
			observed, err := hashMySQLScyllaReport(state.runFamilyReceipt(cutoverSHA256, nativeReportSHA256))
			if err != nil || observed != familySHA256 {
				return errors.New("ScyllaDB family return differs from the independently verified v46 receipt")
			}
			result, err = target.planCutoverFamilyReturn(ctx, cutoverSHA256, familySHA256, includeOrdinary, includeOrdinary, includeOrdinary, archive)
			return err
		})
	if err != nil {
		return MySQLScyllaCutoverFamilyReturnPlan{}, err
	}
	return result, nil
}

func cutoverFamilyReturnTables() ([]catalogTable, error) {
	plan, err := readCutoverRunFamilyPlan()
	if err != nil || len(plan) != scyllaCutoverRunFamilyVersion {
		return nil, errors.New("ScyllaDB family return requires the exact v46 catalog")
	}
	wanted := []string{runCommandTable, runFamilyTable, runFamilyChildrenTable, workflowTable, workflowReferenceFenceTable,
		fixedAdmissionQueueTable, taskAuthorityTable, taskQueueTable, taskByRunTable, taskCatalogTable, taskActiveTable, artifactBlobTable, artifactChunkTable}
	var tables []catalogTable
	for _, step := range plan {
		for _, table := range step.tables {
			if slices.Contains(wanted, table.name) {
				shape := catalogTableShapes(table, plan, len(plan), false)[0]
				if shape.ttl != 0 {
					return nil, errors.New("ScyllaDB family return table has a default TTL")
				}
				tables = append(tables, shape)
			}
		}
	}
	if len(tables) != len(wanted) {
		return nil, errors.New("ScyllaDB family return native table inventory differs from v46")
	}
	slices.SortFunc(tables, func(a, b catalogTable) int { return strings.Compare(a.name, b.name) })
	return tables, nil
}

func (target *mySQLScyllaTarget) planCutoverFamilyReturn(ctx context.Context, cutoverSHA256, familySHA256 string,
	includeOrdinary, includeSealClocks, includeDeleted bool, archive *MySQLScyllaCutoverFamilyArchive,
) (MySQLScyllaCutoverFamilyReturnPlan, error) {
	var zero MySQLScyllaCutoverFamilyReturnPlan
	tables, err := cutoverFamilyReturnTables()
	if err != nil {
		return zero, err
	}
	keyspace := target.candidate.Administrator.Keyspace
	names := make([]string, 0, len(tables)+2)
	for _, table := range tables {
		names = append(names, table.name)
	}
	names = append(names, projectTable, accountsTable)
	const scope = "cutover Run family return"
	if err := target.checkHandoffWriteDrain(ctx, scope, names); err != nil {
		return zero, err
	}
	version := scyllaCutoverRunFamilyVersion
	dependencyKeys := newCutoverFamilyDependencies()
	header := cutoverFamilySnapshotHeader(keyspace, cutoverSHA256, familySHA256)
	inventory := cutoverFamilyReturnInventory{commands: map[string]bool{}, heads: map[string]bool{}, partitions: map[string]bool{},
		graphs: map[string]string{}, receipts: map[string]string{}, locators: map[string]familyChildLocator{}, dependencies: &dependencyKeys}
	ordinaryKeys := newCutoverFamilyDependencies()
	if includeOrdinary {
		inventory.ordinaryDependencies = &ordinaryKeys
	}
	if includeSealClocks {
		inventory.ordinarySeals = make(map[string]gocql.UUID)
	}
	if includeDeleted {
		inventory.ordinaryDeleted = make(map[string]bool)
	}
	capture := inventory.capture
	var observe func(catalogTable, gocql.UUID)
	if archive != nil {
		observe = archive.observeTable
		capture = func(table string, columns []string, cells []reverseSourceCell) error {
			if err := inventory.capture(table, columns, cells); err != nil {
				return err
			}
			return archive.capture(cells)
		}
	}
	first, err := target.digestReverseSnapshotTables(ctx, version, header, tables, capture, observe)
	if err != nil {
		return zero, err
	}
	if err := target.checkHandoffWriteDrain(ctx, scope, names); err != nil {
		return zero, err
	}
	children, sealed, err := inventory.verify(ctx, target.admin, keyspace)
	if err != nil {
		return zero, err
	}
	dependencies, dependencySHA, err := target.readFamilyReturnDependencies(ctx, dependencyKeys)
	if err != nil {
		return zero, err
	}
	var ordinaryDependencies executionstorage.ScyllaMySQLFamilyDependencies
	var ordinarySHA string
	if includeOrdinary {
		ordinaryDependencies, ordinarySHA, err = target.readFamilyReturnDependencies(ctx, ordinaryKeys)
		if err != nil {
			return zero, err
		}
	}
	clocks, clockSHA, err := target.readCutoverOrdinarySealClocks(ctx, inventory.ordinarySeals)
	if err != nil {
		return zero, err
	}
	second, err := target.digestReverseSnapshotTables(ctx, version, header, tables, nil, nil)
	if err != nil || second != first {
		return zero, errors.New("ScyllaDB family return changed between independent native snapshot scans")
	}
	_, secondDependencySHA, err := target.readFamilyReturnDependencies(ctx, dependencyKeys)
	if err != nil || secondDependencySHA != dependencySHA {
		return zero, errCutoverFamilyReturnDependencies
	}
	if includeOrdinary {
		_, secondOrdinarySHA, err := target.readFamilyReturnDependencies(ctx, ordinaryKeys)
		if err != nil || secondOrdinarySHA != ordinarySHA {
			return zero, errCutoverFamilyReturnDependencies
		}
	}
	if _, again, err := target.readCutoverOrdinarySealClocks(ctx, inventory.ordinarySeals); err != nil || again != clockSHA {
		return zero, errCutoverOrdinarySealClock
	}
	if err := target.checkHandoffWriteDrain(ctx, scope, names); err != nil {
		return zero, err
	}
	if archive != nil {
		archive.Dependencies = &dependencies
		if includeOrdinary {
			archive.OrdinaryDependencies = &ordinaryDependencies
		}
		archive.OrdinarySealClocks = clocks
	}
	return MySQLScyllaCutoverFamilyReturnPlan{Kind: "scylladb-mysql-cutover-family-return-plan", Format: cutoverFamilyReturnSnapshotFormat,
		CatalogVersion: version, VerifiedCutoverSHA256: cutoverSHA256, VerifiedFamilySHA256: familySHA256, NativeSnapshotSHA256: first.digest,
		NativeRows: first.rows, RootRuns: len(inventory.commands), ChildRuns: children, SealedUnpublishedAttempts: sealed,
		DependencySHA256: dependencySHA, OrdinaryDependencySHA256: ordinarySHA, OrdinarySealClocksSHA256: clockSHA,
		OrdinaryDeletedDispatches: len(inventory.ordinaryDeleted)}, nil
}

type cutoverFamilyReturnInventory struct {
	commands, heads, partitions map[string]bool
	graphs, receipts            map[string]string // entry ID → owning root
	locators                    map[string]familyChildLocator
	dependencies                *cutoverFamilyDependencies
	ordinaryDependencies        *cutoverFamilyDependencies
	ordinarySeals               map[string]gocql.UUID
	ordinaryDeleted             map[string]bool
}

func (i cutoverFamilyReturnInventory) capture(table string, columns []string, cells []reverseSourceCell) error {
	if table != runCommandTable && table != runFamilyTable && table != runFamilyChildrenTable {
		return nil
	}
	values := make([][]byte, 0, len(cells))
	for _, cell := range cells {
		values = append(values, cell.data)
	}
	row := ScyllaMySQLReverseNativeRow{Columns: columns, Cells: values}
	switch table {
	case runCommandTable:
		if i.ordinarySeals != nil {
			if err := captureCutoverOrdinarySeal(row, i.ordinarySeals, i.ordinaryDependencies); err != nil {
				return err
			}
		}
		family := row.text("command_state") == commandFamily
		if family != (row.cell("family_handoff") != nil) {
			return errCutoverFamilyReturnLineage
		}
		if family {
			root := runIDPrefix + row.text("command_id")
			if _, err := commandAddress(root); err != nil {
				return errCutoverFamilyReturnLineage
			}
			i.commands[root] = true
		}
		if i.ordinaryDependencies != nil {
			if i.ordinaryDeleted != nil && isCutoverNativeDeleted(row) {
				i.ordinaryDeleted[row.text("command_id")] = true
			}
			return i.ordinaryDependencies.captureOrdinary(row, i.ordinaryDeleted != nil)
		}
	case runFamilyChildrenTable:
		child := row.text("child_id")
		locator := familyChildLocator{Root: row.text("root_id"), Project: row.text("project_id"), Attempt: runFamilyAttempt{
			Parent: row.text("parent_id"), Node: row.text("node_id"), Number: int(row.number("attempt"))}}
		if !locator.valid(child) {
			return errCutoverFamilyReturnLineage
		}
		i.locators[child] = locator
	case runFamilyTable:
		root, entry := row.text("root_id"), row.text("entry_id")
		if _, err := commandAddress(root); err != nil || entry == "" {
			return errCutoverFamilyReturnLineage
		}
		i.partitions[root] = true
		switch row.number("kind") {
		case runFamilyHeadKind:
			if entry != runFamilyHeadKey {
				return errCutoverFamilyReturnLineage
			}
			i.heads[root] = true
		case runFamilyGraphKind:
			if i.graphs[entry] != "" {
				return errCutoverFamilyReturnLineage
			}
			i.graphs[entry] = root
			if i.dependencies != nil {
				return i.dependencies.capture(row)
			}
		case runFamilyReceiptKind:
			if i.receipts[entry] != "" {
				return errCutoverFamilyReturnLineage
			}
			i.receipts[entry] = root
		case runFamilyCleanupKind: // Native cleanup and Runner events share kind 7.
			if entry != runFamilyCleanupKey && cutoverFamilyRunnerEventTaskID(entry) == "" {
				return errCutoverFamilyRunner
			}
		case runFamilyHandoffKind, runFamilyTaskKind, runFamilyWorkspaceKind, runFamilyReadyTaskKind:
			// The exact serialized evidence is included in the native row digest.
		default:
			return errCutoverFamilyReturnLineage
		}
	}
	return nil
}

func (i cutoverFamilyReturnInventory) verifyCoordinates() error {
	if !maps.Equal(i.commands, i.heads) || !maps.Equal(i.partitions, i.heads) || len(i.receipts) != len(i.locators) {
		return errCutoverFamilyReturnLineage
	}
	for root := range i.heads {
		if i.graphs[root] != root {
			return errCutoverFamilyReturnLineage
		}
	}
	for child, locator := range i.locators {
		if !i.heads[locator.Root] || i.receipts[child] != locator.Root || i.graphs[locator.Attempt.Parent] != locator.Root {
			return errCutoverFamilyReturnLineage
		}
		parent := locator.Attempt.Parent
		for depth := 1; parent != locator.Root; depth++ {
			ancestor, ok := i.locators[parent]
			if !ok || depth >= runstore.NativeRunnerChildMaxLineage || ancestor.Root != locator.Root {
				return errCutoverFamilyReturnLineage
			}
			parent = ancestor.Attempt.Parent
		}
	}
	for id, root := range i.graphs {
		if !i.heads[root] || id != root && i.receipts[id] != root {
			return errCutoverFamilyReturnLineage
		}
	}
	return nil
}

func (i cutoverFamilyReturnInventory) verify(ctx context.Context, session *gocql.Session, keyspace string) (int, int, error) {
	if err := i.verifyCoordinates(); err != nil {
		return 0, 0, err
	}
	runs := versionedRunsRepo(session, keyspace, scyllaCutoverRunFamilyVersion)
	runs.familyHandoff = true
	runs.families = runFamilyAuthority{session: session, table: qualifiedTable(keyspace, runFamilyTable), requireSource: true}
	queue := &FixedAdmissionQueue{session: session, table: qualifiedTable(keyspace, fixedAdmissionQueueTable), heldIndex: true}
	heads := make(map[string]runFamilyHead, len(i.heads))
	for root := range i.heads {
		_, handoff, err := runs.readRunFamilyHandoff(ctx, root)
		if err != nil {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		bound, err := runs.families.readHandoffRoot(ctx, handoff)
		if err != nil {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		head, run, cleanup, err := runs.readFamilyCleanup(ctx, root)
		if err != nil || cleanup == nil || cleanup.Released == nil || run.Revision != bound.Revision {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		identity, err := runs.families.familyCleanupWorkspace(ctx, head)
		if err != nil || identity != cleanup.Identity {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		ticket, found, err := queue.ReadTicket(ctx, head.runner, root)
		if err != nil || !found || ticket != *cleanup.Released {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		release, found, err := queue.readOperation(ctx, head.runner, ticket.OperationID)
		if err != nil || !found || release.Ticket != ticket || release.PreviousOperationID != cleanup.Held.OperationID {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		heads[root] = head
	}
	children := 0
	for id, root := range i.graphs {
		head := heads[root]
		run, err := runs.families.readGraph(ctx, head, id)
		if err != nil || !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		if id != root {
			locator := i.locators[id]
			parent, err := runs.families.readGraph(ctx, head, locator.Attempt.Parent)
			if err != nil || !childFamilyScopeMatches(head, parent, run) || run.ExecutionContext.ParentNodeID != locator.Attempt.Node ||
				locator.Project != head.project || run.ConcurrencyExempt != parent.ConcurrencyExempt ||
				!slices.Equal(run.RepositoryContexts(), parent.RepositoryContexts()) {
				return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
			}
			children++
		}
		for nodeID, node := range run.Nodes {
			if node == nil || node.NodeID != nodeID {
				return 0, 0, errCutoverFamilyReturnLineage
			}
			if node.ChildRunID == "" {
				continue
			}
			locator := i.locators[node.ChildRunID]
			if locator.Attempt != (runFamilyAttempt{Parent: id, Node: nodeID, Number: node.Attempt}) || i.graphs[node.ChildRunID] != root {
				return 0, 0, errCutoverFamilyReturnLineage
			}
		}
	}
	sealed := 0
	for child, locator := range i.locators {
		record, err := runs.families.readReceipt(ctx, locator.Root, child)
		head := heads[locator.Root]
		if err != nil || record.Attempt != locator.Attempt || locator.Project != head.project || record.Sealed != (i.graphs[child] == "") {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		parent, err := runs.families.readGraph(ctx, head, locator.Attempt.Parent)
		if err != nil {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
		node := parent.Nodes[locator.Attempt.Node]
		if node == nil || node.Attempt < locator.Attempt.Number || !slices.ContainsFunc(parent.WorkflowSnapshot.Nodes, func(def domain.WorkflowNode) bool {
			return def.ID == locator.Attempt.Node && def.Type == "sop" && strings.TrimSpace(def.SOPWorkflowID) == record.Workflow
		}) {
			return 0, 0, errCutoverFamilyReturnLineage
		}
		if record.Sealed {
			sealed++
			continue
		}
		graph, err := runs.families.readGraph(ctx, head, child)
		if err != nil || graph.WorkflowID != record.Workflow || (record.Reference == nil) != graph.WorkflowSnapshot.Generic {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
	}
	for root, first := range heads {
		last, err := runs.families.readHead(ctx, root)
		if err != nil || last.version != first.version || last.operation != first.operation {
			return 0, 0, errors.Join(errCutoverFamilyReturnLineage, err)
		}
	}
	return children, sealed, nil
}
