// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const (
	issueContentTable     = "mantis_execution_issues"
	issueIndexTable       = "mantis_execution_issue_index"
	issueImageTable       = "mantis_execution_issue_image_chunks"
	issueCounterTable     = "mantis_execution_issue_counters"
	issueCommentIDTable   = "mantis_execution_issue_comment_ids"
	issueContentLimit     = 4 << 20
	issueMutationAttempts = 12
)

var (
	_                            issuestore.ContentStore       = (*IssuesRepo)(nil)
	_                            issuestore.ScopedContentStore = (*IssuesRepo)(nil)
	errIssueContentInvalid                                     = errors.New("invalid ScyllaDB issue content")
	ErrIssueContentCommitUnknown                               = errors.New("ScyllaDB issue content commit could not be confirmed")
)

// IssuesRepo owns requirement content without execution-history lifecycle methods.
type IssuesRepo struct {
	session                                             *gocql.Session
	projects                                            *ProjectsRepo
	accounts                                            *AccountsRepo
	authority, index, imageChunks, counters, commentIDs string
	dispatchImports, dispatchImportPublication          string
	deletionEnabled                                     bool
	reportCatalog                                       *businessReportIssueIndex
	nativeMRCandidates                                  *nativeMRCandidates
	workflowReferences                                  *WorkflowsRepo
}

func OpenIssuesRepo(ctx context.Context, session *gocql.Session, keyspace string,
	projects *ProjectsRepo, accounts *AccountsRepo,
) (*IssuesRepo, error) {
	if projects == nil || accounts == nil || projects.session != session || accounts.session != session ||
		projects.projects != qualifiedTable(keyspace, projectTable) || accounts.table != qualifiedTable(keyspace, accountsTable) {
		return nil, errors.New("ScyllaDB issues require project and account authority in the same keyspace")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version != audit.TargetVersion || audit.Version < catalogWorkerRuntimeVersion {
		return nil, errors.New("ScyllaDB execution issues require a current catalog")
	}
	repo := &IssuesRepo{session: session, projects: projects, accounts: accounts,
		authority: qualifiedTable(keyspace, issueContentTable), index: qualifiedTable(keyspace, issueIndexTable),
		imageChunks: qualifiedTable(keyspace, issueImageTable), counters: qualifiedTable(keyspace, issueCounterTable),
		commentIDs: qualifiedTable(keyspace, issueCommentIDTable), deletionEnabled: audit.Version >= catalogIssueDeletionVersion}
	if audit.Version == len(audit.History) && hasBusinessReportIssueCatalogRelease(audit.History[audit.Version-1]) {
		if projects.reportIssues == nil {
			return nil, errBusinessReportIssueCatalog
		}
		repo.reportCatalog = projects.reportIssues
	}
	if audit.Version == len(audit.History) && hasNativeMRDiscoveryCatalogRelease(audit.History[audit.Version-1]) {
		repo.nativeMRCandidates = newNativeMRCandidates(session, keyspace)
	}
	if hasMySQLIssueDispatchCatalog(audit) {
		repo.dispatchImports = qualifiedTable(keyspace, mysqlIssueDispatchImportTable)
		repo.dispatchImportPublication = qualifiedTable(keyspace, mySQLRunPublicationTable)
	}
	if hasWorkflowReferenceCatalogRelease(audit.History[audit.Version-1]) {
		repo.workflowReferences = &WorkflowsRepo{session: session, authority: qualifiedTable(keyspace, workflowTable),
			references:     workflowReferenceFence{session: session, table: qualifiedTable(keyspace, workflowReferenceFenceTable)},
			referenceReads: closedReadCohort[string, workflowAuthorityRows]{serializePerKey: true}}
	}
	return repo, nil
}

type scyllaIssueRecord struct {
	id, project      string
	number, revision int64
	operation        gocql.UUID
	payload, images  []byte
	now              time.Time
	executionLinks   int64
	executionPending int64
	dispatchKey      string
	deletionState    string
}

type issueReadProjection uint8

const (
	issuePayload issueReadProjection = 1 << iota
	issueImages
	issueExecution
	issueDispatch
)

func (r *IssuesRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *IssuesRepo) cas(ctx context.Context, query string, args ...any) (bool, error) {
	return r.query(ctx, query, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).Idempotent(false).MapScanCAS(make(map[string]any))
}

func (r *IssuesRepo) issueRecord(ctx context.Context, id string, projection issueReadProjection) (scyllaIssueRecord, bool, error) {
	if !validProjectID(id) {
		return scyllaIssueRecord{}, false, nil
	}
	row := scyllaIssueRecord{id: id}
	var millis int64
	columns := "project_id,issue_number,revision,operation_id,toUnixTimestamp(now())"
	values := []any{&row.project, &row.number, &row.revision, &row.operation, &millis}
	if projection&issuePayload != 0 {
		columns += ",payload"
		values = append(values, &row.payload)
	}
	if projection&issueImages != 0 {
		columns += ",images"
		values = append(values, &row.images)
	}
	if projection&issueExecution != 0 {
		columns += ",execution_links,execution_pending"
		values = append(values, &row.executionLinks, &row.executionPending)
	}
	if projection&issueDispatch != 0 {
		columns += ",dispatch_reservation"
		values = append(values, &row.dispatchKey)
	}
	if r.deletionEnabled {
		columns += ",deletion_state"
		values = append(values, &row.deletionState)
	}
	err := r.query(ctx, "SELECT "+columns+" FROM "+r.authority+" WHERE issue_id=? AND kind=0 AND entry_id=''", id).
		Consistency(gocql.LocalSerial).Scan(values...)
	if errors.Is(err, gocql.ErrNotFound) {
		return scyllaIssueRecord{}, false, nil
	}
	if err != nil {
		return scyllaIssueRecord{}, false, err
	}
	if row.project != "" && !validProjectID(row.project) || row.revision <= 0 || row.number < 0 || row.number > math.MaxInt ||
		row.operation == (gocql.UUID{}) || millis <= 0 || row.executionPending < 0 || row.executionPending > row.executionLinks ||
		row.dispatchKey != "" && !validIssueReservationKey(row.dispatchKey) || !validIssueDeletionState(row.deletionState) {
		return scyllaIssueRecord{}, false, errIssueContentInvalid
	}
	row.now = time.UnixMilli(millis).UTC()
	return row, true, nil
}

func (row scyllaIssueRecord) issue() (domain.Issue, error) {
	var issue domain.Issue
	if row.deletionState == issueDeletionComplete {
		return issue, issuestore.ErrIssueNotFound
	}
	if len(row.payload) == 0 || len(row.payload) > issueContentLimit || json.Unmarshal(row.payload, &issue) != nil ||
		issue.ID != row.id || issue.ProjectID != row.project || int64(issue.Number) != row.number {
		return domain.Issue{}, errIssueContentInvalid
	}
	return issue, nil
}

func (row scyllaIssueRecord) issueWriteError() error {
	if row.deletionState == issueDeletionComplete {
		return issuestore.ErrIssueNotFound
	}
	if row.deletionState != "" {
		return issuestore.ErrIssueDeleting
	}
	return nil
}

func (r *IssuesRepo) Issue(id string) (domain.Issue, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, found, err := r.issueRecord(ctx, id, issuePayload)
	if err != nil || !found {
		return domain.Issue{}, false
	}
	issue, err := row.issue()
	return issue, err == nil
}

func (r *IssuesRepo) IssueProjectID(id string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, _, err := r.issueRecord(ctx, id, 0)
	if row.deletionState == issueDeletionComplete {
		return "", nil
	}
	return row.project, err
}

func (r *IssuesRepo) ResponsibleUser(issue domain.Issue) (domain.User, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	userID := issue.AssigneeUserID
	if userID == 0 {
		project, _, err := r.projects.ReadProject(ctx, issue.ProjectID)
		if err != nil {
			return domain.User{}, err
		}
		userID = project.OwnerID
	}
	if userID <= 0 {
		return domain.User{}, errors.New("项目未配置 Owner，需求也未配置责任人")
	}
	user, found, err := r.accounts.Identity(userID)
	if err != nil {
		return domain.User{}, err
	}
	if !found {
		return domain.User{}, errors.New("需求责任人或项目 Owner 未关联有效用户")
	}
	return user, nil
}
