// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

var (
	errBusinessNativeIssueUnavailable = apperr.New(apperr.Unavailable, "需求原生执行证据不完整").With("code", "business_report_native_issue_evidence_unavailable")
	errBusinessNativeIssueNotFound    = apperr.New(apperr.NotFound, "授权范围内无此需求")
)

// BusinessNativeIssueEvidence covers the settled, native top-level attempts
// linked to one current Issue, regardless of when execution started. It is not
// a project catalog, merge attribution, or external Insight selection.
type BusinessNativeIssueEvidence struct {
	Issue         domain.Issue
	IssueRevision int64
	Attempts      []BusinessNativeIssueAttempt
}

type BusinessNativeIssueAttempt struct {
	Run               domain.Run
	RunVersion        int64
	SettlementVersion int64
	SettlementStatus  string
	RunnerTasks       []BusinessNativeRunnerTask
}

type BusinessNativeRunnerTask struct {
	ID      string
	NodeID  string
	Status  string
	Attempt int
	Version int64
}

type BusinessNativeIssueEvidenceRepo struct {
	scopes *BusinessReportScopesRepo
	issues *IssuesRepo
	runs   *RunsRepo
	tasks  *RunnerTasksRepo
	queue  *FixedAdmissionQueue
}

func NewBusinessNativeIssueEvidenceRepo(scopes *BusinessReportScopesRepo, issues *IssuesRepo, runs *RunsRepo, tasks *RunnerTasksRepo,
	queue *FixedAdmissionQueue) (*BusinessNativeIssueEvidenceRepo, error) {
	if scopes == nil || scopes.assignments == nil || issues == nil || runs == nil || tasks == nil || queue == nil ||
		!runs.issueExecutionFence || !runs.issueDispatchEnabled || !runs.nativeScripts {
		return nil, errBusinessNativeIssueUnavailable
	}
	session := scopes.assignments.session
	prefix := strings.TrimSuffix(scopes.assignments.projects, projectTable)
	if session == nil || issues.session != session || runs.session != session || tasks.session != session || queue.session != session ||
		issues.authority != prefix+issueContentTable || runs.table != prefix+runCommandTable ||
		tasks.authority != prefix+taskAuthorityTable || tasks.byRun != prefix+taskByRunTable || queue.table != prefix+fixedAdmissionQueueTable {
		return nil, errBusinessNativeIssueUnavailable
	}
	return &BusinessNativeIssueEvidenceRepo{scopes: scopes, issues: issues, runs: runs, tasks: tasks, queue: queue}, nil
}

type businessNativeAttemptRead struct {
	attempt   BusinessNativeIssueAttempt
	address   string
	operation gocql.UUID
	settled   FixedAdmissionTicket
	proofs    []businessNativeTaskProof
}

// ReadBusinessNativeIssueEvidence releases the evidence only after both the
// native authority coordinates and the selected business scope are revalidated.
func (r *BusinessNativeIssueEvidenceRepo) ReadBusinessNativeIssueEvidence(ctx context.Context, selection string, actor projectstore.BusinessReportActor,
	projectID, issueID string) (BusinessNativeIssueEvidence, error) {
	var zero BusinessNativeIssueEvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if !validProjectID(projectID) || !validProjectID(issueID) {
		return zero, apperr.New(apperr.Invalid, "项目或需求标识无效")
	}
	scope, err := r.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return zero, errBusinessNativeIssueNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	read, err := r.readScopedIssue(ctx, projectID, issueID, nil, -1, nil)
	if err != nil {
		return zero, err
	}
	if err := r.revalidateScopedIssue(ctx, read); err != nil {
		return zero, err
	}
	if err := r.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	return read.result, nil
}

type businessNativeIssueRead struct {
	head     scyllaIssueRecord
	links    []issueExecutionLink
	attempts []businessNativeAttemptRead
	result   BusinessNativeIssueEvidence
	delivery businessNativeIssueDelivery
	archived bool
}

type businessNativeIssueDelivery struct {
	refs             []domain.DeliveryMR
	legacyURL, label string
}

const businessNativeIssueWitnessFields = issueExecution | issueDispatch

func (r *BusinessNativeIssueEvidenceRepo) readScopedIssue(ctx context.Context, projectID, issueID string,
	expected *businessReportIssueHead, remainingAttempts int, archived *executionstorage.MySQLMongoHistoricalIssueReport,
) (businessNativeIssueRead, error) {
	var zero businessNativeIssueRead
	row, found, err := r.issues.issueRecord(ctx, issueID, businessNativeIssueWitnessFields)
	if err != nil {
		return zero, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	if !found || row.project != projectID || row.deletionState != "" {
		return zero, errBusinessNativeIssueNotFound
	}
	if row.executionPending != 0 || row.dispatchKey != "" || expected != nil && businessReportHeadForIssue(row) != *expected {
		return zero, errBusinessNativeIssueUnavailable
	}
	if remainingAttempts >= 0 && row.executionLinks > int64(remainingAttempts) {
		return zero, errBusinessNativeProjectLimit
	}
	observed, found, err := r.issues.issueRecord(ctx, issueID, businessNativeIssueWitnessFields|issuePayload)
	if err != nil || !found || !matchesBusinessNativeIssue(row, observed) {
		return zero, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	issue, err := observed.issue()
	if err != nil {
		return zero, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	if archived != nil && (archived.ID != row.id || archived.ProjectID != row.project) {
		return zero, errBusinessNativeIssueUnavailable
	}
	links, imports, err := r.readReportIssueLinks(ctx, row, archived != nil)
	if err != nil {
		return zero, err
	}
	_, attachedImport := imports.tasks[issue.LatestTaskID]
	if issue.LatestTaskID != "" && !slices.ContainsFunc(links, func(link issueExecutionLink) bool { return link.TaskID == issue.LatestTaskID }) &&
		!attachedImport && (archived == nil || archived.LatestTaskID != issue.LatestTaskID) {
		return zero, errBusinessNativeIssueUnavailable
	}
	read := businessNativeIssueRead{head: row, links: links, attempts: make([]businessNativeAttemptRead, 0, len(links)),
		archived: archived != nil,
		delivery: businessNativeIssueDelivery{refs: issue.DeliveryMRs, legacyURL: issue.DeliveryMRURL, label: issue.DeliveryMRState},
		result: BusinessNativeIssueEvidence{Issue: businessNativeIssueProjection(issue), IssueRevision: row.revision,
			Attempts: make([]BusinessNativeIssueAttempt, 0, len(links))}}
	for _, link := range links {
		attempt, err := r.readBusinessNativeAttempt(ctx, link)
		if err != nil {
			return zero, err
		}
		read.attempts = append(read.attempts, attempt)
		read.result.Attempts = append(read.result.Attempts, attempt.attempt)
	}
	slices.SortFunc(read.result.Attempts, func(a, b BusinessNativeIssueAttempt) int {
		return cmp.Or(a.Run.CreatedAt.Compare(b.Run.CreatedAt), cmp.Compare(a.Run.ID, b.Run.ID))
	})
	return read, nil
}

func (r *BusinessNativeIssueEvidenceRepo) revalidateScopedIssue(ctx context.Context, before businessNativeIssueRead) error {
	links, _, err := r.readReportIssueLinks(ctx, before.head, before.archived)
	if err != nil || !slices.Equal(before.links, links) {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	for _, attempt := range before.attempts {
		if err := r.revalidateBusinessNativeAttempt(ctx, attempt); err != nil {
			return err
		}
	}
	current, found, err := r.issues.issueRecord(ctx, before.head.id, businessNativeIssueWitnessFields)
	if err != nil || !found || !matchesBusinessNativeIssue(before.head, current) {
		return errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	return nil
}

func (r *BusinessNativeIssueEvidenceRepo) readReportIssueLinks(ctx context.Context, row scyllaIssueRecord,
	archived bool,
) ([]issueExecutionLink, scyllaImportedIssueHistory, error) {
	imports, err := r.issues.readImportedIssueHistory(ctx, row.id, row.project)
	if err != nil || !archived && (len(imports.tasks) != 0 || len(imports.started) != 0) {
		return nil, scyllaImportedIssueHistory{}, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	links, err := r.readBusinessIssueLinks(ctx, row)
	return links, imports, err
}

func matchesBusinessNativeIssue(before, after scyllaIssueRecord) bool {
	return before.id == after.id && before.project == after.project && before.revision == after.revision && before.operation == after.operation &&
		before.executionLinks == after.executionLinks && after.executionPending == 0 && after.deletionState == "" && after.dispatchKey == ""
}

func (r *BusinessNativeIssueEvidenceRepo) readBusinessIssueLinks(ctx context.Context, row scyllaIssueRecord) ([]issueExecutionLink, error) {
	query := "SELECT entry_id,payload FROM " + r.issues.authority + " WHERE issue_id=? AND kind=?"
	iter := r.issues.query(ctx, query, row.id, issueExecutionHistoryKind).Consistency(gocql.LocalQuorum).PageSize(issueIndexPageSize).Iter()
	links := make([]issueExecutionLink, 0)
	var key string
	var payload []byte
	previous := ""
	for iter.Scan(&key, &payload) {
		link, err := decodeIssueExecutionLink(row.id, payload)
		if err != nil || link.ProjectID != row.project || link.RunID != key || key <= previous || int64(len(links)) >= row.executionLinks {
			return nil, errors.Join(errBusinessNativeIssueUnavailable, err, iter.Close())
		}
		previous = key
		links = append(links, link)
	}
	if err := iter.Close(); err != nil || int64(len(links)) != row.executionLinks {
		return nil, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	var pending string
	err := r.issues.query(ctx, "SELECT entry_id FROM "+r.issues.authority+" WHERE issue_id=? AND kind=? LIMIT 1",
		row.id, issueExecutionPendingKind).Consistency(gocql.LocalQuorum).Scan(&pending)
	if !errors.Is(err, gocql.ErrNotFound) {
		return nil, errors.Join(errBusinessNativeIssueUnavailable, err)
	}
	return links, nil
}

func businessNativeIssueProjection(issue domain.Issue) domain.Issue {
	result := domain.Issue{ID: issue.ID, ProjectID: issue.ProjectID, Number: issue.Number, Status: issue.Status,
		Kind: issue.Kind, Source: issue.Source, CompletedAt: issue.CompletedAt, DeliveryState: issue.DeliveryState,
		CloseSource: issue.CloseSource, AssigneeUserID: issue.AssigneeUserID, RepositoryIDs: issue.EffectiveRepositoryIDs()}
	if requirementID := issue.RequirementTAPDID(); requirementID != "" {
		result.ExternalRef = &domain.ExternalRef{Source: "tapd", ExternalID: requirementID}
	}
	result.Clarification.StartedAt = issue.Clarification.StartedAt
	for _, operation := range issue.Operations {
		result.Operations = append(result.Operations, domain.IssueOperation{At: operation.At, Action: operation.Action, ActorUserID: operation.ActorUserID})
	}
	return result
}
