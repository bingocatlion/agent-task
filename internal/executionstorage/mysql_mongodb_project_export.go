// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"agentflow/internal/domain"
)

const (
	MySQLMongoProjectExportVersion       = 1
	MySQLMongoIssueDispatchExportVersion = 2
	MySQLMongoSettledFamilyExportVersion = 3
	mySQLMongoProjectScope               = "one-settled-keyed-project-root"
	mySQLMongoIssueDispatchScope         = "settled-project-roots-and-issue-dispatch"
	mySQLMongoSettledFamilyScope         = "settled-project-run-families"
	mysqlMongoMaxSnapshotBytes           = 32 << 20
	mysqlMongoMaxProofBytes              = 8 << 20
)

type MySQLMongoProjectExportPlan struct {
	Kind                  string                  `json:"kind"`
	Version               int                     `json:"version"`
	Scope                 string                  `json:"scope"`
	ProjectID             string                  `json:"projectId"`
	SourceIdentitySHA256  string                  `json:"sourceIdentitySha256"`
	SourceSHA256          string                  `json:"sourceSha256"`
	OriginalRunID         string                  `json:"originalRunId"`
	Counts                MySQLMongoProjectCounts `json:"counts"`
	MRHistoryVersion      int                     `json:"mrHistoryVersion,omitempty"`
	InsightHistoryVersion int                     `json:"insightHistoryVersion,omitempty"`
	IssueRosterVersion    int                     `json:"issueRosterVersion,omitempty"`
}

type MySQLMongoProjectCounts struct {
	RootRuns              int `json:"rootRuns,omitempty"`
	ChildRuns             int `json:"childRuns,omitempty"`
	MRHistoryRows         int `json:"mrHistoryRows,omitempty"`
	MRRepositoryAnchors   int `json:"mrRepositoryAnchors,omitempty"`
	InsightHistoryRows    int `json:"insightHistoryRows,omitempty"`
	IssueRosterRows       int `json:"issueRosterRows,omitempty"`
	IssueDispatchAttempts int `json:"issueDispatchAttempts,omitempty"`
	IssueDispatchTasks    int `json:"issueDispatchTasks,omitempty"`
	ProjectMembers        int `json:"projectMembers"`
	WorkflowIDs           int `json:"workflowIds"`
	WorkflowRevisions     int `json:"workflowRevisions"`
	PresentDispatches     int `json:"presentDispatches"`
	SealedDispatches      int `json:"sealedDispatches"`
	DeletedDispatches     int `json:"deletedDispatches"`
	Nodes                 int `json:"nodes"`
	Events                int `json:"events"`
	Logs                  int `json:"logs"`
	Telemetry             int `json:"telemetry"`
	Artifacts             int `json:"artifacts"`
}

// MySQLMongoProjectSnapshot is a bounded transfer input for an isolated
// MongoDB candidate. Use PlanMySQLMongoProjectExport for public evidence.
type MySQLMongoProjectSnapshot struct {
	Plan                  MySQLMongoProjectExportPlan
	Project               MySQLMigrationProjectEvidence   `json:"-"`
	ProjectReferences     []byte                          `json:"-"`
	Accounts              []MySQLMongoAccountAnchor       `json:"-"`
	Workflows             []MySQLMongoWorkflowAnchor      `json:"-"`
	IssueID               string                          `json:"-"`
	FamilyIssues          []string                        `json:"-"`
	Root                  *MySQLSettledMigrationRoot      `json:"-"`
	Logs                  []MySQLMigrationRootLog         `json:"-"`
	Artifacts             []MySQLMongoArtifact            `json:"-"`
	Dispatches            []MySQLMongoDispatch            `json:"-"`
	ProofRows             []MySQLMongoProofRow            `json:"-"`
	Roots                 []MySQLMongoProjectRoot         `json:"-"`
	IssueDispatch         MySQLIssueDispatchLedger        `json:"-"`
	IssueDispatchAnchors  []MySQLIssueDispatchAnchor      `json:"-"`
	OriginalDeliverySHA   string                          `json:"-"`
	OriginalDeliveryRows  []MySQLReverseStageRow          `json:"-"`
	OriginalInsightRoster []MySQLMongoFrozenInsightSource `json:"-"`
}

type MySQLIssueDispatchLedger = issueDispatchMigrationLedger
type MySQLIssueDispatchAttempt = issueDispatchMigrationAttempt
type MySQLIssueDispatchTask = issueDispatchMigrationTask

type MySQLIssueDispatchAnchor struct {
	ID            string
	Exists        bool
	IssueSequence int64
	LatestTaskID  string
	Payload       json.RawMessage
}

type MySQLMongoProjectRoot struct {
	Root      *MySQLSettledMigrationRoot
	Logs      []MySQLMigrationRootLog
	Artifacts []MySQLMongoArtifact
}

type MySQLMongoAccountAnchor struct {
	ID           int64
	Exists       bool
	LoginSHA256  string
	PlatformRole sql.NullString
}

type MySQLMongoWorkflowAnchor struct {
	Evidence  MySQLMigrationWorkflowEvidence
	Head      []byte
	Revisions []MySQLMongoWorkflowRevision
}

type MySQLMongoWorkflowRevision struct {
	ID         string
	Definition []byte
	CreatedAt  time.Time
}

type MySQLMongoDispatch struct {
	Key         string
	RunID       string
	Fingerprint string
	Disposition string
	CreatedAt   time.Time
}

type MySQLMongoArtifact struct {
	Header MySQLMigrationRootArtifact
	Chunks [][]byte
}

// MySQLMongoProofRow uses an ordered, versioned JSON tuple in binary storage.
// Nullable SQL scalars carry their validity separately. Raw JSON is stored as
// bytes so JSON null, SQL NULL, and data with arbitrary numbers remain distinct.
type MySQLMongoProofRow struct {
	Kind    string
	ID      string
	Encoded []byte
}

func PlanMySQLMongoProjectExport(ctx context.Context, source *sql.DB, projectID string) (MySQLMongoProjectExportPlan, error) {
	return planMySQLMongoProjectExport(ctx, source, projectID, false, MySQLMongoOfflineHistory{})
}

// PlanMySQLMongoProjectExportWithIssueDispatch includes the settled SQL
// reservation ledger when exporting to a backend that can publish it natively.
func PlanMySQLMongoProjectExportWithIssueDispatch(ctx context.Context, source *sql.DB, projectID string) (MySQLMongoProjectExportPlan, error) {
	return planMySQLMongoProjectExport(ctx, source, projectID, true, MySQLMongoOfflineHistory{})
}

// PlanMySQLMongoProjectExportWithMRHistory additionally binds the scoped raw
// SQL MR history to the exact offline plan. It does not attest to live delivery.
func PlanMySQLMongoProjectExportWithMRHistory(ctx context.Context, source *sql.DB, projectID string) (MySQLMongoProjectExportPlan, error) {
	return PlanMySQLMongoProjectExportWithHistory(ctx, source, projectID, MySQLMongoOfflineHistory{MR: true})
}

// MySQLMongoOfflineHistory selects additional historical evidence to archive.
// These options archive evidence for offline verification.
type MySQLMongoOfflineHistory struct {
	SettledFamilies     bool
	MR                  bool
	MRLineage           bool
	MRRepositoryAnchors bool
	Insight             bool
	IssueRoster         bool
	IssueReportHistory  bool
}

func PlanMySQLMongoProjectExportWithHistory(ctx context.Context, source *sql.DB, projectID string, history MySQLMongoOfflineHistory) (MySQLMongoProjectExportPlan, error) {
	return planMySQLMongoProjectExport(ctx, source, projectID, true, history)
}

func planMySQLMongoProjectExport(ctx context.Context, source *sql.DB, projectID string, allowLedger bool, history MySQLMongoOfflineHistory) (MySQLMongoProjectExportPlan, error) {
	if source == nil {
		return MySQLMongoProjectExportPlan{}, errors.New("MongoDB migration export requires a MySQL source")
	}
	conn, err := source.Conn(ctx)
	if err != nil {
		return MySQLMongoProjectExportPlan{}, errors.New("could not open the MySQL export source")
	}
	defer conn.Close()
	snapshot, err := readMySQLMongoProjectSnapshotWithHistory(ctx, conn, projectID, allowLedger, history)
	return snapshot.Plan, err
}

// WithFrozenMySQLMongoProjectExport keeps the original instance's durable
// read-only fence and its pinned global read lock through candidate commit.
// The consumer rechecks the source fence immediately before each commit attempt.
func WithFrozenMySQLMongoProjectExport(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withFrozenMySQLMongoProjectExport(ctx, source, projectID, sourceIdentity, sourceSHA, false, MySQLMongoOfflineHistory{}, consume)
}

func WithFrozenMySQLMongoProjectExportWithIssueDispatch(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withFrozenMySQLMongoProjectExport(ctx, source, projectID, sourceIdentity, sourceSHA, true, MySQLMongoOfflineHistory{}, consume)
}

func WithFrozenMySQLMongoProjectExportWithMRHistory(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, projectID, sourceIdentity, sourceSHA, MySQLMongoOfflineHistory{MR: true}, consume)
}

func WithFrozenMySQLMongoProjectExportWithHistory(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	history MySQLMongoOfflineHistory, consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withFrozenMySQLMongoProjectExport(ctx, source, projectID, sourceIdentity, sourceSHA, true, history, consume)
}

func withFrozenMySQLMongoProjectExport(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string, allowLedger bool, history MySQLMongoOfflineHistory,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	if consume == nil {
		return errors.New("MongoDB migration stage requires an in-process consumer")
	}
	return withFrozenMySQLMongoProjectExportSession(ctx, source, projectID, sourceIdentity, sourceSHA, allowLedger, history,
		func(_ *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			return consume(snapshot, checkFence)
		})
}

func withFrozenMySQLMongoProjectExportSession(ctx context.Context, source *sql.DB, projectID, sourceIdentity, sourceSHA string,
	allowLedger bool, history MySQLMongoOfflineHistory,
	consume func(*sql.Conn, MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	if !migrationDigestPattern.MatchString(sourceIdentity) || !migrationDigestPattern.MatchString(sourceSHA) {
		return errors.New("MongoDB migration stage requires the exact MySQL export identity and digest")
	}
	pinned, checkFence, err := pinMySQLMongoSource(ctx, source, sourceIdentity)
	if err != nil {
		return err
	}
	defer unlockMySQLMigrationSource(pinned)
	snapshot, err := readMySQLMongoProjectSnapshotWithHistory(ctx, pinned, projectID, allowLedger, history)
	if err != nil {
		return err
	}
	if snapshot.Plan.SourceSHA256 != sourceSHA {
		return errors.New("MySQL export source digest changed since the offline project plan")
	}
	return consume(pinned, snapshot, checkFence)
}

func pinMySQLMongoSource(ctx context.Context, source *sql.DB, sourceIdentity string) (*sql.Conn, func(context.Context) error, error) {
	pinned, err := lockMySQLMigrationSource(ctx, source)
	if err != nil {
		return nil, nil, err
	}
	checkFence := func(ctx context.Context) error {
		identity, err := identifyMySQLMigrationSource(ctx, pinned)
		if err != nil || identity != sourceIdentity {
			return errors.New("MySQL export source identity changed")
		}
		return checkDurableMySQLCutoverFence(ctx, pinned)
	}
	if err := checkFence(ctx); err != nil {
		unlockMySQLMigrationSource(pinned)
		return nil, nil, err
	}
	return pinned, checkFence, nil
}

func readMySQLMongoProjectSnapshot(ctx context.Context, source *sql.Conn, projectID string, allowLedger bool) (MySQLMongoProjectSnapshot, error) {
	return readMySQLMongoProjectSnapshotWithHistory(ctx, source, projectID, allowLedger, MySQLMongoOfflineHistory{})
}

func readMySQLMongoProjectSnapshotWithHistory(ctx context.Context, source *sql.Conn, projectID string, allowLedger bool, history MySQLMongoOfflineHistory) (MySQLMongoProjectSnapshot, error) {
	identity, err := identifyMySQLMigrationSource(ctx, source)
	if err != nil {
		return MySQLMongoProjectSnapshot{}, err
	}
	snapshot := MySQLMongoProjectSnapshot{Plan: MySQLMongoProjectExportPlan{
		Kind: "mysql-mongodb-project-export", Version: MySQLMongoProjectExportVersion, Scope: mySQLMongoProjectScope,
		ProjectID: projectID, SourceIdentitySHA256: identity,
	}}
	builder := mysqlMongoProjectExportBuilder{snapshot: &snapshot}
	err = withMySQLFrozenMigrationProject(ctx, source, projectID, func(project *mysqlFrozenMigrationProject) error {
		if history.SettledFamilies {
			if history != (MySQLMongoOfflineHistory{SettledFamilies: true}) || !project.issueDispatch.empty() {
				return errors.New("MongoDB settled family export requires a project without additional historical archives or Issue dispatch history")
			}
			return builder.collectSettledFamilies(ctx, project)
		}
		if !project.issueDispatch.empty() {
			if !allowLedger {
				return errDispatchLedgerMigrationUnsupported
			}
			snapshot.Plan.Version = MySQLMongoIssueDispatchExportVersion
			snapshot.Plan.Scope = mySQLMongoIssueDispatchScope
			snapshot.IssueDispatch = project.issueDispatch
			if err := builder.collectWithIssueDispatch(ctx, project); err != nil {
				return err
			}
		} else if err := builder.collect(ctx, project); err != nil {
			return err
		}
		if history.MR || history.MRLineage || history.MRRepositoryAnchors {
			if err := builder.collectMRHistory(ctx, project, history); err != nil {
				return err
			}
		}
		if history.Insight {
			if err := builder.collectInsightHistory(ctx, project); err != nil {
				return err
			}
		}
		if history.IssueReportHistory {
			return builder.collectIssueReportHistory(ctx, project)
		}
		if history.IssueRoster || history.MRRepositoryAnchors {
			return builder.collectIssueRoster(ctx, project)
		}
		return nil
	})
	if err != nil {
		return MySQLMongoProjectSnapshot{}, err
	}
	digest, err := HashMySQLMongoProjectRowsForVersion(snapshot.Plan.Version, snapshot.ProofRows)
	if err != nil {
		return MySQLMongoProjectSnapshot{}, err
	}
	snapshot.Plan.SourceSHA256 = digest
	return snapshot, nil
}

// HashMySQLMongoProjectRows is shared by the frozen source and by the
// independent destination reader, which reads the stored typed proof rows.
func HashMySQLMongoProjectRows(rows []MySQLMongoProofRow) (string, error) {
	return HashMySQLMongoProjectRowsForVersion(MySQLMongoProjectExportVersion, rows)
}

func HashMySQLMongoProjectRowsForVersion(version int, rows []MySQLMongoProofRow) (string, error) {
	var scope string
	switch version {
	case MySQLMongoProjectExportVersion:
		scope = mySQLMongoProjectScope
	case MySQLMongoIssueDispatchExportVersion:
		scope = mySQLMongoIssueDispatchScope
	case MySQLMongoSettledFamilyExportVersion:
		scope = mySQLMongoSettledFamilyScope
	default:
		return "", errors.New("unknown MySQL MongoDB project export proof version")
	}
	sha := sha256.New()
	writer := json.NewEncoder(sha)
	if err := writer.Encode([]any{"mysql-mongodb-project-export", version, scope}); err != nil {
		return "", err
	}
	for _, row := range rows {
		if err := writer.Encode([]any{row.Kind, row.ID, row.Encoded}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(sha.Sum(nil)), nil
}

type mysqlMongoProjectExportBuilder struct {
	snapshot *MySQLMongoProjectSnapshot
	bytes    int
	rootID   string
}

func (b *mysqlMongoProjectExportBuilder) addBytes(n int) error {
	if n < 0 || n > mysqlMongoMaxSnapshotBytes-b.bytes {
		return errors.New("MySQL project exceeds the bounded MongoDB migration snapshot")
	}
	b.bytes += n
	return nil
}

func (b *mysqlMongoProjectExportBuilder) row(kind, id string, fields ...any) error {
	if b.rootID != "" {
		id = strconv.Itoa(len(b.rootID)) + ":" + b.rootID + id
		fields = append([]any{b.rootID}, fields...)
	}
	data, err := json.Marshal(fields)
	if err != nil || len(data) > mysqlMongoMaxProofBytes {
		return errors.New("MySQL project contains an unrepresentable MongoDB migration proof row")
	}
	if err := b.addBytes(len(data)); err != nil {
		return err
	}
	b.snapshot.ProofRows = append(b.snapshot.ProofRows, MySQLMongoProofRow{Kind: kind, ID: id, Encoded: data})
	return nil
}

func (b *mysqlMongoProjectExportBuilder) collect(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	b.snapshot.Project = project.project
	b.snapshot.Plan.Counts.ProjectMembers = len(project.project.Members)
	if len(project.unkeyed) != 0 {
		return errors.New("MongoDB migration export v1 excludes unkeyed and nested runs")
	}
	for _, original := range project.dispatches {
		entry := original.entry
		if entry.Disposition == "present" {
			if b.snapshot.Root != nil {
				return errors.New("MongoDB migration export v1 requires exactly one settled keyed root")
			}
			root, err := project.readRoot(ctx, original)
			if err != nil {
				return err
			}
			b.snapshot.Root = root
			b.snapshot.Plan.Counts.PresentDispatches++
		}
		if entry.Disposition == "sealed" {
			b.snapshot.Plan.Counts.SealedDispatches++
		}
		if entry.Disposition == "deleted" {
			b.snapshot.Plan.Counts.DeletedDispatches++
		}
		dispatch := MySQLMongoDispatch{Key: entry.Key, RunID: entry.RunID, Fingerprint: entry.Fingerprint,
			Disposition: entry.Disposition, CreatedAt: original.createdAt.UTC()}
		if err := b.row("dispatch", entry.Key, dispatch); err != nil {
			return err
		}
		b.snapshot.Dispatches = append(b.snapshot.Dispatches, dispatch)
	}
	if b.snapshot.Root == nil {
		return errors.New("MongoDB migration export v1 requires exactly one settled keyed root")
	}
	if err := b.collectAnchors(ctx, project); err != nil {
		return err
	}
	root := MySQLMongoProjectRoot{Root: b.snapshot.Root}
	if err := b.collectRun(ctx, &root); err != nil {
		return err
	}
	b.snapshot.Logs, b.snapshot.Artifacts = root.Logs, root.Artifacts
	return nil
}

func (b *mysqlMongoProjectExportBuilder) collectAnchors(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	s := b.snapshot
	err := project.tx.QueryRowContext(ctx, `SELECT JSON_OBJECT('id', JSON_EXTRACT(payload, '$.id'),
		'archivedAt', JSON_EXTRACT(payload, '$.archivedAt'), 'workflowId', JSON_EXTRACT(payload, '$.workflowId'),
		'sopBindings', JSON_EXTRACT(payload, '$.sopBindings'), 'sopPlaybooks', JSON_EXTRACT(payload, '$.sopPlaybooks'))
		FROM projects WHERE id = ?`, project.project.ID).Scan(&s.ProjectReferences)
	if err != nil {
		return errors.New("could not read the scoped MySQL project authority")
	}
	if err := b.row("project", project.project.ID, project.project, s.ProjectReferences); err != nil {
		return err
	}
	if err := b.collectAccounts(ctx, project); err != nil {
		return err
	}
	for _, id := range project.order {
		if err := b.collectWorkflow(ctx, project, project.workflows[id]); err != nil {
			return err
		}
	}
	if s.Plan.Version != MySQLMongoProjectExportVersion {
		return nil
	}
	var scope domain.TelemetryContext
	if err := json.Unmarshal(s.Root.Run.ExecutionContext, &scope); err != nil || scope.ProjectID != project.project.ID {
		return errors.New("MongoDB migration export v1 requires an explicit original project in the run context")
	}
	s.IssueID = scope.IssueID
	if s.IssueID == "" {
		return nil
	}
	return b.collectLinkedIssue(ctx, project, s.IssueID)
}

func (b *mysqlMongoProjectExportBuilder) collectLinkedIssue(ctx context.Context, project *mysqlFrozenMigrationProject, issueID string) error {
	var id, owningProject, embeddedProject string
	err := project.tx.QueryRowContext(ctx, `SELECT id, COALESCE(project_id, ''),
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.projectId')), 'null'), '') FROM issues WHERE id = ?`, issueID).
		Scan(&id, &owningProject, &embeddedProject)
	if err != nil || id != issueID || owningProject != project.project.ID || embeddedProject != "" && embeddedProject != owningProject {
		return fmt.Errorf("MongoDB migration export v%d requires an exact linked MySQL Issue project", b.snapshot.Plan.Version)
	}
	return b.row("issue_scope", id, owningProject)
}

func (b *mysqlMongoProjectExportBuilder) collectAccounts(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	required := make(map[int64]bool, len(project.project.Members)+1)
	if owner := project.project.OwnerUserID; owner != nil && *owner > 0 {
		required[*owner] = true
	}
	for _, member := range project.project.Members {
		required[member.UserID] = true
	}
	roots := b.snapshot.Roots
	if b.snapshot.Plan.Version == MySQLMongoProjectExportVersion {
		roots = []MySQLMongoProjectRoot{{Root: b.snapshot.Root}}
	}
	for _, root := range roots {
		if id := root.Root.originalRun.ResponsibleUserID; id > 0 {
			required[id] = true
		}
		for _, raw := range root.Root.Nodes {
			var node domain.NodeRun
			if err := json.Unmarshal(raw.Payload, &node); err != nil {
				return errors.New("invalid MySQL approval during MongoDB export")
			}
			if node.Approval != nil && node.Approval.UserID > 0 {
				addMySQLMongoHistoricalAccount(required, node.Approval.UserID)
			}
		}
	}
	for _, attempt := range b.snapshot.IssueDispatch.Attempts {
		addMySQLMongoHistoricalAccount(required, attempt.ActorID)
	}
	for _, anchor := range b.snapshot.IssueDispatchAnchors {
		if !anchor.Exists {
			continue
		}
		var issue domain.Issue
		if err := json.Unmarshal(anchor.Payload, &issue); err != nil {
			return errors.New("invalid MySQL Issue account evidence during MongoDB export")
		}
		addMySQLMongoHistoricalAccount(required, issue.AssigneeUserID)
		for _, operation := range issue.Operations {
			addMySQLMongoHistoricalAccount(required, operation.ActorUserID)
		}
	}
	ids := make([]int64, 0, len(required))
	for id := range required {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		row := MySQLMongoAccountAnchor{ID: id}
		var login sql.NullString
		err := project.tx.QueryRowContext(ctx, `SELECT login_name, platform_role FROM users WHERE id = ?`, id).Scan(&login, &row.PlatformRole)
		switch {
		case errors.Is(err, sql.ErrNoRows) && !required[id]:
		case err != nil || !login.Valid || login.String == "":
			return errors.New("invalid or missing MySQL export account binding")
		default:
			hash := sha256.Sum256([]byte(login.String))
			row.Exists, row.LoginSHA256 = true, hex.EncodeToString(hash[:])
		}
		if err := b.row("account", "", row); err != nil {
			return err
		}
		b.snapshot.Accounts = append(b.snapshot.Accounts, row)
	}
	return nil
}

func addMySQLMongoHistoricalAccount(required map[int64]bool, id int64) {
	if _, exists := required[id]; id > 0 && !exists {
		required[id] = false
	}
}

func (b *mysqlMongoProjectExportBuilder) collectWorkflow(ctx context.Context, project *mysqlFrozenMigrationProject, evidence MySQLMigrationWorkflowEvidence) error {
	if evidence.Head == nil || evidence.Origin != mysqlMigrationProjectWorkflow {
		return errors.New("MongoDB migration export v1 requires a current project-owned workflow head")
	}
	workflow := MySQLMongoWorkflowAnchor{Evidence: evidence}
	err := project.tx.QueryRowContext(ctx, `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4) FROM workflows WHERE id = ?`, evidence.ID).
		Scan(&workflow.Head)
	if err != nil || !mysqlMigrationDigestMatches(workflow.Head, evidence.Head.SHA256) {
		return errors.New("MySQL export workflow head conflicts with the original audit")
	}
	if err := b.row("workflow", evidence.ID, evidence, workflow.Head); err != nil {
		return err
	}
	b.snapshot.Plan.Counts.WorkflowIDs++
	for _, revision := range evidence.Revisions {
		if revision.Origin != mysqlMigrationProjectWorkflow {
			return errors.New("MongoDB migration export v1 requires project-owned workflow history")
		}
		record := MySQLMongoWorkflowRevision{ID: revision.ID}
		var wrapper []byte
		err := project.tx.QueryRowContext(ctx, `SELECT CAST(payload AS CHAR CHARACTER SET utf8mb4),
			CAST(JSON_EXTRACT(payload, '$.payload') AS CHAR CHARACTER SET utf8mb4), created_at
			FROM definition_revisions WHERE id = ? AND kind = 'workflow' AND entity_id = ?`, revision.ID, evidence.ID).
			Scan(&wrapper, &record.Definition, &record.CreatedAt)
		if err != nil || record.CreatedAt.IsZero() || !mysqlMigrationDigestMatches(record.Definition, revision.Definition.SHA256) {
			return errors.New("MySQL export workflow revision conflicts with the original audit")
		}
		record.CreatedAt = record.CreatedAt.UTC()
		if err := b.row("workflow_revision", revision.ID, evidence.ID, revision, record.CreatedAt, wrapper); err != nil {
			return err
		}
		workflow.Revisions = append(workflow.Revisions, record)
		b.snapshot.Plan.Counts.WorkflowRevisions++
	}
	b.snapshot.Workflows = append(b.snapshot.Workflows, workflow)
	return nil
}

func (b *mysqlMongoProjectExportBuilder) collectRun(ctx context.Context, record *MySQLMongoProjectRoot) error {
	root := record.Root
	r := root.Run
	if b.snapshot.Plan.OriginalRunID == "" {
		b.snapshot.Plan.OriginalRunID = r.ID
	}
	if err := b.row("run", r.ID, r.Kind, r.WorkflowID, r.Status, r.QuotaBucket, r.QuotaProjectID, r.QuotaParentRunID,
		r.QuotaExempt, r.AdmissionState, mysqlMigrationPlanTime(r.QueueEnteredAt), r.Revision, r.Input, r.HumanContext,
		r.CancelRequested, r.PauseRequested, r.SandboxID, r.Repositories, r.Repository, r.Snapshot, r.ExecutionContext,
		r.Usage, r.ToolCalls, r.TelemetrySequence, r.LogSequence, r.Generation, mysqlMigrationPlanTime(r.WorkspaceCleanedAt),
		mysqlMigrationPlanTime(r.CreatedAt), mysqlMigrationPlanTime(r.UpdatedAt)); err != nil {
		return err
	}
	for _, node := range root.Nodes {
		if err := b.row("node", node.NodeID, node.Status, node.Attempt, node.Payload); err != nil {
			return err
		}
	}
	for _, event := range root.Events {
		if err := b.row("event", event.ID, event.Sequence, event.NodeID, event.Type, event.Message, event.Payload,
			mysqlMigrationPlanTime(event.Timestamp)); err != nil {
			return err
		}
	}
	if err := root.WalkLogs(ctx, func(log MySQLMigrationRootLog) error {
		if err := b.row("log", r.ID, log.Sequence, log.Payload); err != nil {
			return err
		}
		record.Logs = append(record.Logs, log)
		return nil
	}); err != nil {
		return err
	}
	for _, event := range root.Telemetry {
		if err := b.row("telemetry", r.ID, event.Sequence, event.Payload); err != nil {
			return err
		}
	}
	for _, artifact := range root.Artifacts {
		if err := b.collectArtifact(ctx, record, artifact); err != nil {
			return err
		}
	}
	counts := &b.snapshot.Plan.Counts
	counts.Nodes += len(root.Nodes)
	counts.Events += len(root.Events)
	counts.Logs += root.LogCount
	counts.Telemetry += len(root.Telemetry)
	counts.Artifacts += len(root.Artifacts)
	root.tx = nil
	return nil
}

func (b *mysqlMongoProjectExportBuilder) collectArtifact(ctx context.Context, record *MySQLMongoProjectRoot, header MySQLMigrationRootArtifact) error {
	proof := header.Verified
	if err := b.row("artifact", proof.ID, proof, header.NodeID, header.Attempt, header.BlobID, header.Name, header.Path,
		header.MediaType, header.RepositoryDir, header.StoredSize, header.StoredSHA256, header.InlineSQLNull,
		mysqlMigrationPlanTime(header.CreatedAt)); err != nil {
		return err
	}
	artifact := MySQLMongoArtifact{Header: header}
	err := record.Root.WalkArtifactBody(ctx, proof.ID, func(sequence int64, data []byte) error {
		if err := b.addBytes(len(data)); err != nil {
			return err
		}
		hash := sha256.Sum256(data)
		if err := b.row("artifact_chunk", proof.ID, sequence, len(data), hex.EncodeToString(hash[:])); err != nil {
			return err
		}
		artifact.Chunks = append(artifact.Chunks, slices.Clone(data))
		return nil
	})
	if err == nil {
		record.Artifacts = append(record.Artifacts, artifact)
	}
	return err
}
