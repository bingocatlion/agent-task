// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/domain"
)

// MySQLMongoFamilyMember is the authenticated source identity for an imported
// family member. The physical nullable parent is retained even when ordinary
// MongoDB reads use the parent recovered from the legacy MySQL JSON.
type MySQLMongoFamilyMember struct {
	RunID, RootID, ParentRunID, ParentNodeID, WorkspaceRunID string
	RunnerID, WorkspaceLayout, IssueID                       string
	QuotaParentRunID                                         sql.NullString
	CurrentChildren                                          map[string]string
}

func (b *mysqlMongoProjectExportBuilder) collectSettledFamilies(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	s := b.snapshot
	s.Project = project.project
	s.Plan.Version, s.Plan.Scope = MySQLMongoSettledFamilyExportVersion, mySQLMongoSettledFamilyScope
	counts := &s.Plan.Counts
	counts.ProjectMembers = len(project.project.Members)
	for _, receipt := range project.dispatches {
		entry := receipt.entry
		switch entry.Disposition {
		case "present":
			root, err := project.readRoot(ctx, receipt)
			if err != nil {
				return err
			}
			s.Roots = append(s.Roots, MySQLMongoProjectRoot{Root: root})
			counts.PresentDispatches++
			if s.Plan.OriginalRunID == "" {
				s.Plan.OriginalRunID = entry.RunID
			}
		case "sealed":
			counts.SealedDispatches++
		case "deleted":
			counts.DeletedDispatches++
		}
		dispatch := MySQLMongoDispatch{Key: entry.Key, RunID: entry.RunID, Fingerprint: entry.Fingerprint,
			Disposition: entry.Disposition, CreatedAt: receipt.createdAt.UTC()}
		if err := b.row("dispatch", entry.Key, dispatch); err != nil {
			return err
		}
		s.Dispatches = append(s.Dispatches, dispatch)
	}
	for _, original := range project.unkeyed {
		root, err := project.readUnkeyedRoot(ctx, original)
		if err != nil {
			return err
		}
		s.Roots = append(s.Roots, MySQLMongoProjectRoot{Root: root})
	}
	slices.SortFunc(s.Roots, func(a, b MySQLMongoProjectRoot) int { return cmp.Compare(a.Root.Run.ID, b.Root.Run.ID) })
	if err := b.collectAnchors(ctx, project); err != nil {
		return err
	}
	issues := make(map[string]bool)
	for i := range s.Roots {
		record := &s.Roots[i]
		run := record.Root.Run
		member := project.family.members[run.ID]
		var scope domain.TelemetryContext
		if err := json.Unmarshal(run.ExecutionContext, &scope); err != nil || member == nil ||
			(scope.ProjectID != s.Plan.ProjectID && (scope.ProjectID != "" || scope.IssueID == "")) {
			return errors.New("MongoDB settled family export requires verified original project or Issue scope for each Run")
		}
		if scope.IssueID != "" {
			issues[scope.IssueID] = true
		}
		rootID := project.family.roots[run.ID]
		if member.parent == "" {
			counts.RootRuns++
		} else {
			counts.ChildRuns++
		}
		b.rootID = run.ID
		if err := b.collectRun(ctx, record); err != nil {
			return err
		}
		lineage := MySQLMongoFamilyMember{RunID: run.ID, RootID: rootID, ParentRunID: member.parent, ParentNodeID: member.parentNode,
			WorkspaceRunID: member.workspace, RunnerID: member.runner, WorkspaceLayout: member.layout, IssueID: scope.IssueID,
			QuotaParentRunID: run.QuotaParentRunID, CurrentChildren: member.currentChildren}
		if err := b.row("family_member", run.ID, lineage); err != nil {
			return err
		}
	}
	b.rootID = ""
	if counts.PresentDispatches == 0 || counts.ChildRuns == 0 {
		return errors.New("MongoDB settled family export requires an original keyed Run and a settled child family")
	}
	s.FamilyIssues = slices.Sorted(maps.Keys(issues))
	for _, id := range s.FamilyIssues {
		if err := b.collectLinkedIssue(ctx, project, id); err != nil {
			return err
		}
	}
	return nil
}
