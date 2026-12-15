// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	"agentflow/internal/domain"
)

func (b *mysqlMongoProjectExportBuilder) collectWithIssueDispatch(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	s := b.snapshot
	s.Project = project.project
	counts := &s.Plan.Counts
	counts.ProjectMembers = len(project.project.Members)
	for _, original := range project.dispatches {
		entry := original.entry
		switch entry.Disposition {
		case "present":
			root, err := project.readRoot(ctx, original)
			if err != nil {
				return err
			}
			s.Roots = append(s.Roots, MySQLMongoProjectRoot{Root: root})
			counts.PresentDispatches++
		case "sealed":
			counts.SealedDispatches++
		case "deleted":
			counts.DeletedDispatches++
		}
		dispatch := MySQLMongoDispatch{Key: entry.Key, RunID: entry.RunID, Fingerprint: entry.Fingerprint,
			Disposition: entry.Disposition, CreatedAt: original.createdAt.UTC()}
		if err := b.row("dispatch", entry.Key, dispatch); err != nil {
			return err
		}
		s.Dispatches = append(s.Dispatches, dispatch)
	}
	for _, original := range project.unkeyed {
		if project.family.member(original.id) != nil {
			return errors.New("MongoDB Issue dispatch migration requires independent settled source roots")
		}
		root, err := project.readUnkeyedRoot(ctx, original)
		if err != nil {
			return err
		}
		s.Roots = append(s.Roots, MySQLMongoProjectRoot{Root: root})
	}
	slices.SortFunc(s.Roots, func(a, b MySQLMongoProjectRoot) int { return cmp.Compare(a.Root.Run.ID, b.Root.Run.ID) })
	if err := b.collectIssueDispatchAnchors(ctx, project); err != nil {
		return err
	}
	if err := b.collectAnchors(ctx, project); err != nil {
		return err
	}
	for i := range s.Roots {
		b.rootID = s.Roots[i].Root.Run.ID
		if err := b.collectRun(ctx, &s.Roots[i]); err != nil {
			return err
		}
	}
	b.rootID = ""
	if len(s.Roots) > 0 {
		first := s.Roots[0]
		s.Root, s.Logs, s.Artifacts = first.Root, first.Logs, first.Artifacts
	}
	counts.RootRuns = len(s.Roots)
	counts.IssueDispatchAttempts = len(s.IssueDispatch.Attempts)
	counts.IssueDispatchTasks = len(s.IssueDispatch.Tasks)
	return nil
}

func (b *mysqlMongoProjectExportBuilder) collectIssueDispatchAnchors(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	s := b.snapshot
	issueSequences := make(map[string]int64)
	for _, attempt := range s.IssueDispatch.Attempts {
		issueSequences[attempt.IssueID] = max(issueSequences[attempt.IssueID], attempt.IssueSequence)
		id := strconv.Itoa(len(attempt.TaskID)) + ":" + attempt.TaskID + ":" + strconv.FormatInt(attempt.Generation, 10)
		if err := b.row("issue_dispatch_attempt", id, attempt, []byte(attempt.Reservation)); err != nil {
			return err
		}
	}
	for _, task := range s.IssueDispatch.Tasks {
		if err := b.row("issue_dispatch_task", task.ID, task, []byte(task.Payload)); err != nil {
			return err
		}
	}
	linked := make(map[string]bool)
	for _, root := range s.Roots {
		var scope domain.TelemetryContext
		if err := json.Unmarshal(root.Root.Run.ExecutionContext, &scope); err != nil || scope.ProjectID != s.Project.ID ||
			scope.ParentRunID != "" || root.Root.family != nil {
			return errors.New("MongoDB Issue dispatch migration requires an explicit project and independent source Runs")
		}
		if scope.IssueID != "" {
			linked[scope.IssueID] = true
			issueSequences[scope.IssueID] = max(issueSequences[scope.IssueID], 0)
		}
	}
	ids := make([]string, 0, len(issueSequences))
	for id := range issueSequences {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		anchor, err := readMySQLMongoIssueDispatchAnchor(ctx, project.tx, s.Project.ID, id)
		if err != nil {
			return err
		}
		if linked[id] && !anchor.Exists {
			return errors.New("MongoDB Issue dispatch migration Run lacks its original live Issue")
		}
		anchor.IssueSequence = issueSequences[id]
		if err := b.row("issue_dispatch_anchor", id, anchor, []byte(anchor.Payload)); err != nil {
			return err
		}
		s.IssueDispatchAnchors = append(s.IssueDispatchAnchors, anchor)
	}
	return nil
}

func readMySQLMongoIssueDispatchAnchor(ctx context.Context, tx *sql.Tx, projectID, issueID string) (MySQLIssueDispatchAnchor, error) {
	anchor := MySQLIssueDispatchAnchor{ID: issueID}
	var stored domain.Issue
	var externalID string
	err := tx.QueryRowContext(ctx, `SELECT id,COALESCE(project_id,''),COALESCE(number,0),COALESCE(title,''),
		COALESCE(status,''),COALESCE(kind,''),COALESCE(source,''),COALESCE(workflow_id,''),
		COALESCE(assignee_user_id,0),COALESCE(external_id,''),payload FROM issues WHERE CAST(id AS BINARY) = CAST(? AS BINARY)`, issueID).
		Scan(&stored.ID, &stored.ProjectID, &stored.Number, &stored.Title, &stored.Status, &stored.Kind, &stored.Source,
			&stored.WorkflowID, &stored.AssigneeUserID, &externalID, &anchor.Payload)
	if errors.Is(err, sql.ErrNoRows) {
		return anchor, nil
	}
	if err != nil {
		return MySQLIssueDispatchAnchor{}, errors.New("could not read the scoped MySQL Issue dispatch anchor")
	}
	var issue domain.Issue
	if err := json.Unmarshal(anchor.Payload, &issue); err != nil || stored.ID != issueID || issue.ID != issueID ||
		issue.ProjectID != projectID || !exactIssueDispatchProject(projectID, stored.ProjectID, issue.ProjectID) ||
		stored.Number != issue.Number || stored.Title != issue.Title || stored.Status != issue.Status ||
		stored.Kind != issue.Kind || stored.Source != issue.Source || stored.WorkflowID != issue.WorkflowID || stored.AssigneeUserID != issue.AssigneeUserID ||
		(issue.ExternalRef == nil && externalID != "" || issue.ExternalRef != nil && issue.ExternalRef.ExternalID != externalID) {
		return MySQLIssueDispatchAnchor{}, errors.New("MySQL Issue dispatch anchor disagrees with its relational scope or payload")
	}
	anchor.Exists, anchor.LatestTaskID = true, issue.LatestTaskID
	return anchor, nil
}
