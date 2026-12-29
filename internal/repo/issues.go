package repo

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
)

// ---------- Issues ----------

var _ issuestore.Store = (*IssuesRepo)(nil)

// IssueRecords returns the issue authority paired with this run store.
func (r *RunsRepo) IssueRecords() *IssuesRepo {
	return r.issues
}

// TaskRecords shares the task rows owned by issue lifecycle operations.
func (r *IssuesRepo) TaskRecords() *TasksRepo {
	return r.tasks
}

// IssueAnalyticsViews loads the columns analytics needs without hydrating the
// full issue payload (clarification, comments, and delivery lock blobs).
func (r *IssuesRepo) IssueAnalyticsViews() []domain.Issue {
	type liteRow struct {
		ID                     string    `gorm:"column:id"`
		ProjectID              string    `gorm:"column:project_id"`
		Title                  string    `gorm:"column:title"`
		Status                 string    `gorm:"column:status"`
		Kind                   string    `gorm:"column:kind"`
		Source                 string    `gorm:"column:source"`
		WorkflowID             string    `gorm:"column:workflow_id"`
		AssigneeUserID         *int64    `gorm:"column:assignee_user_id"`
		ExternalID             string    `gorm:"column:external_id"`
		ExternalURL            string    `gorm:"column:external_url"`
		TapdID                 string    `gorm:"column:tapd_id"`
		ClarificationStartedAt string    `gorm:"column:clarification_started_at"`
		DeliveryState          string    `gorm:"column:delivery_state"`
		CreatedAt              time.Time `gorm:"column:created_at"`
		DeliveryMRURL          string    `gorm:"column:delivery_mr_url"`
		DeliveryMRState        string    `gorm:"column:delivery_mr_state"`
		DeliveryMRs            string    `gorm:"column:delivery_mrs"`
	}
	var rows []liteRow
	if err := r.DB.Table("issues").Select(
		"id", "project_id", "title", "status", "kind", "source", "workflow_id", "assignee_user_id", "external_id", "created_at",
		r.sqlPayloadJSONText("externalRef.externalUrl")+" AS external_url",
		r.sqlPayloadJSONText("tapdId")+" AS tapd_id",
		r.sqlPayloadJSONText("clarification.startedAt")+" AS clarification_started_at",
		r.sqlPayloadJSONText("deliveryState")+" AS delivery_state",
		r.sqlPayloadJSONText("deliveryMrUrl")+" AS delivery_mr_url",
		r.sqlPayloadJSONText("deliveryMrState")+" AS delivery_mr_state",
		r.sqlPayloadJSONText("deliveryMrs")+" AS delivery_mrs",
	).Find(&rows).Error; err != nil {
		return []domain.Issue{}
	}
	out := make([]domain.Issue, 0, len(rows))
	for _, row := range rows {
		issue := domain.Issue{
			ID:              row.ID,
			ProjectID:       row.ProjectID,
			Title:           row.Title,
			Status:          row.Status,
			Kind:            row.Kind,
			Source:          row.Source,
			TapdID:          strings.TrimSpace(row.TapdID),
			WorkflowID:      row.WorkflowID,
			DeliveryState:   strings.TrimSpace(row.DeliveryState),
			DeliveryMRURL:   strings.TrimSpace(row.DeliveryMRURL),
			DeliveryMRState: strings.TrimSpace(row.DeliveryMRState),
			CreatedAt:       row.CreatedAt,
		}
		if row.DeliveryMRs != "" {
			_ = jsonUnmarshal([]byte(row.DeliveryMRs), &issue.DeliveryMRs)
		}
		if started, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(row.ClarificationStartedAt)); err == nil {
			issue.Clarification.StartedAt = started
		}
		if row.AssigneeUserID != nil {
			issue.AssigneeUserID = *row.AssigneeUserID
		}
		extID := strings.TrimSpace(row.ExternalID)
		extURL := strings.TrimSpace(row.ExternalURL)
		if extID != "" || extURL != "" {
			issue.ExternalRef = &domain.ExternalRef{Source: issue.Source, ExternalID: extID, ExternalURL: extURL}
		}
		out = append(out, issue)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (r *IssuesRepo) OpenWorkflowIssueIDs(ctx context.Context, workflowID string) ([]string, error) {
	var rows []struct {
		ID         string
		WorkflowID string
		Bindings   sql.NullString
	}
	status := "status"
	if r.isMySQL() {
		status = "CAST(status AS BINARY)"
	}
	err := r.DB.WithContext(ctx).Table("issues").
		Select("id", "workflow_id", r.sqlPayloadJSONText("sopBindings")+" AS bindings").
		Where(status+" <> ? OR status IS NULL", "closed").Order("id").Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, row := range rows {
		if row.WorkflowID == workflowID {
			ids = append(ids, row.ID)
			continue
		}
		if !row.Bindings.Valid {
			continue
		}
		var bindings []domain.IssueSOPBinding
		if err := jsonUnmarshal([]byte(row.Bindings.String), &bindings); err != nil {
			return nil, fmt.Errorf("read workflow bindings for issue %q: %w", row.ID, err)
		}
		for _, binding := range bindings {
			if strings.TrimSpace(binding.WorkflowID) == workflowID {
				ids = append(ids, row.ID)
				break
			}
		}
	}
	return ids, nil
}

func (r *IssuesRepo) Issues() []domain.Issue {
	var rows []issueRow
	if err := r.DB.Find(&rows).Error; err != nil {
		return []domain.Issue{}
	}
	out := make([]domain.Issue, 0, len(rows))
	for _, row := range rows {
		var issue domain.Issue
		if jsonUnmarshal(row.Payload, &issue) != nil {
			continue
		}
		if row.AssigneeUserID != nil {
			issue.AssigneeUserID = *row.AssigneeUserID
		} else {
			issue.AssigneeUserID = 0
		}
		out = append(out, issue)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ProjectID == out[j].ProjectID {
			return out[i].Number > out[j].Number
		}
		return out[i].ProjectID < out[j].ProjectID
	})
	if len(out) == 0 {
		// 与 master 保持同一 wire 行为：空结果序列化为 null 而非 []。
		return nil
	}
	return out
}

func (r *IssuesRepo) IssueTaskForRun(runID string) (string, string, bool) {
	return r.tasks.taskLinkForRun(runID)
}

func (r *IssuesRepo) Issue(id string) (domain.Issue, bool) {
	var row issueRow
	if err := r.DB.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.Issue{}, false
	}
	issue, err := row.toIssue()
	return issue, err == nil
}

func (row issueRow) toIssue() (domain.Issue, error) {
	var issue domain.Issue
	if err := jsonUnmarshal(row.Payload, &issue); err != nil {
		return domain.Issue{}, err
	}
	if row.AssigneeUserID != nil {
		issue.AssigneeUserID = *row.AssigneeUserID
	} else {
		issue.AssigneeUserID = 0
	}
	return issue, nil
}

func (r *IssuesRepo) PutIssue(v domain.Issue) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.putIssueLocked(v)
}

var _ issuestore.ProjectDispatchReserver = (*IssuesRepo)(nil)

// ReserveIssueDispatch is the compatibility entry point for callers without
// a prior authorization snapshot.
func (r *IssuesRepo) ReserveIssueDispatch(task domain.Task) (domain.Task, bool, error) {
	projectID, err := r.IssueProjectID(task.IssueID)
	if err != nil {
		return domain.Task{}, false, err
	}
	return r.ReserveIssueDispatchForProject(task, projectID)
}

func (r *IssuesRepo) ReserveIssueDispatchForProject(task domain.Task, projectID string) (domain.Task, bool, error) {
	projectID = strings.TrimSpace(projectID)
	var stored domain.Task
	var created bool
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		// An accepted reservation is itself a blocker until the Run exists or
		// the existing failure/release path settles the Task reservation.
		if err := r.lockProjectForWork(tx, projectID); err != nil {
			return err
		}
		current, err := r.lockIssueProjectScope(tx, task.IssueID)
		if err != nil {
			return err
		}
		if current != projectID {
			return issuestore.ErrIssueScopeChanged
		}
		if _, managed, err := latestIssueDispatchAttempt(tx, task.ID); err != nil {
			return err
		} else if managed {
			return dispatchAttemptConflict()
		}
		stored, created, err = r.tasks.createTask(tx, task)
		return err
	}, r.admissionTxOptions()...)
	if err != nil {
		return domain.Task{}, false, err
	}
	return stored, created, nil
}

func (r *IssuesRepo) lockIssueIdentity(tx *gorm.DB, id string) error {
	var issue issueRow
	err := r.locking(tx).Select("id").Where("id = ?", id).Take(&issue).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return issuestore.ErrIssueNotFound
	}
	return err
}

// PutSyncedIssue refreshes tracker data without changing an existing issue's
// local lifecycle. Reload under the write lock so an edit made after the
// tracker snapshot was read is preserved too.
func (r *IssuesRepo) PutSyncedIssue(v domain.Issue) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.saveIssueLocked(v, true, false)
}

// PutProjectSyncedIssue commits the provider refresh and the request's local
// edits together. A resync requires the original issue to still exist.
func (r *IssuesRepo) PutProjectSyncedIssue(ctx context.Context, v, existing domain.Issue, projectID string, edit func(*domain.Issue) error) error {
	if v.ProjectID != projectID {
		return issuestore.ErrIssueScopeChanged
	}
	if v.Source != "tapd" || v.ExternalRef == nil || v.ExternalRef.ExternalID == "" {
		return apperr.New(apperr.Invalid, "缺少 TAPD 工作项标识")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var row issueRow
	err := r.DB.WithContext(ctx).Where("id = ?", v.ID).Take(&row).Error
	exists := err == nil
	var old domain.Issue
	previous := issueWriteScope{}
	switch {
	case exists:
		old, err = row.toIssue()
		if err != nil {
			return err
		}
		project, err := row.executionProjectID()
		if err != nil {
			return err
		}
		if old.ID != existing.ID || project != existing.ProjectID || project != "" && project != projectID ||
			old.Source != v.Source || !sameTrackerWorkItem(old.ExternalRef, existing.ExternalRef) {
			return issuestore.ErrIssueScopeChanged
		}
		previous = issueWriteScope{projectID: project, exists: true, payload: row.Payload}
		synced := old
		synced.ProjectID = projectID
		synced.Title, synced.Description, synced.Priority = v.Title, v.Description, v.Priority
		ref := *v.ExternalRef
		ref.Imported = ref.Imported || old.ExternalRef != nil && old.ExternalRef.Imported
		synced.ExternalRef = &ref
		if synced.AssigneeUserID == 0 {
			synced.AssigneeUserID = v.AssigneeUserID
		}
		v = synced
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return err
	case existing.ID != "":
		return issuestore.ErrIssueNotFound
	}
	issue, err := r.prepareIssueForSaveFrom(v, old, exists, true)
	if err != nil {
		return err
	}
	if err := edit(&issue); err != nil {
		return err
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return r.writeIssueInScope(tx, issue, previous)
	}, r.admissionTxOptions()...)
}

func sameTrackerWorkItem(a, b *domain.ExternalRef) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.ExternalID == b.ExternalID && a.ExternalType == b.ExternalType && a.ExternalURL == b.ExternalURL
}

// PatchIssue loads the current row, applies fn, and writes it back under the
// same lock as PutIssue so a clarification job cannot clobber a concurrent save.
func (r *IssuesRepo) PatchIssue(id string, fn func(*domain.Issue) error) (domain.Issue, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.Issue{}, errors.New("issue id is required")
	}
	if fn == nil {
		return domain.Issue{}, errors.New("patch function is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var row issueRow
	if err := r.DB.Where("id = ?", id).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.Issue{}, ErrIssueNotFound
		}
		return domain.Issue{}, err
	}
	old, err := row.toIssue()
	if err != nil {
		return domain.Issue{}, err
	}
	// Keep the exact database snapshot when a patch mutates slices in place.
	issue, err := row.toIssue()
	if err != nil {
		return domain.Issue{}, err
	}
	if err := fn(&issue); err != nil {
		return issue, err
	}
	if issue.ID != id {
		return issue, fmt.Errorf("issue patch cannot change ID")
	}
	projectID, err := row.executionProjectID()
	if err != nil {
		return issue, err
	}
	issue, err = r.prepareIssueForSaveFrom(issue, old, true, false)
	if err != nil {
		return issue, err
	}
	expected := issueWriteScope{projectID: projectID, exists: true, payload: row.Payload}
	if err := r.DB.Transaction(func(tx *gorm.DB) error {
		return r.writeIssueInScope(tx, issue, expected)
	}, r.admissionTxOptions()...); err != nil {
		return issue, err
	}
	stored, ok := r.Issue(id)
	if ok {
		return stored, nil
	}
	return issue, nil
}

func (r *IssuesRepo) putIssueLocked(v domain.Issue) error {
	return r.saveIssueLocked(v, false, false)
}

func (r *IssuesRepo) saveIssueLocked(v domain.Issue, fromSync, existingOnly bool) error {
	issue, previous, err := r.prepareIssueWrite(v, fromSync, existingOnly)
	if err != nil {
		return err
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		return r.writeIssueInScope(tx, issue, previous)
	}, r.admissionTxOptions()...)
}

type issueWriteScope struct {
	projectID string
	exists    bool
	payload   []byte
}

func (r *IssuesRepo) lockIssueProjectScope(tx *gorm.DB, issueID string) (string, error) {
	var row issueRow
	err := r.locking(tx).Select("project_id", "payload").Where("id = ?", issueID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", issuestore.ErrIssueNotFound
	}
	if err != nil {
		return "", err
	}
	return row.executionProjectID()
}

func (row issueRow) executionProjectID() (string, error) {
	if project := strings.TrimSpace(row.ProjectID); project != "" {
		return project, nil
	}
	issue, err := row.toIssue()
	return strings.TrimSpace(issue.ProjectID), err
}

func (r *IssuesRepo) prepareIssueWrite(v domain.Issue, fromSync, existingOnly bool) (domain.Issue, issueWriteScope, error) {
	var row issueRow
	err := r.DB.Where("id = ?", v.ID).Take(&row).Error
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		if existingOnly {
			return v, issueWriteScope{}, ErrIssueNotFound
		}
		issue, err := r.prepareIssueForSaveFrom(v, domain.Issue{}, false, fromSync)
		return issue, issueWriteScope{}, err
	case err != nil:
		return v, issueWriteScope{}, err
	}
	old, err := row.toIssue()
	if err != nil {
		return v, issueWriteScope{}, err
	}
	projectID, err := row.executionProjectID()
	if err != nil {
		return v, issueWriteScope{}, err
	}
	issue, err := r.prepareIssueForSaveFrom(v, old, true, fromSync)
	return issue, issueWriteScope{projectID: projectID, exists: true}, err
}

func (r *IssuesRepo) writeIssueInScope(tx *gorm.DB, v domain.Issue, previous issueWriteScope) error {
	projectID := strings.TrimSpace(v.ProjectID)
	moving := previous.exists && previous.projectID != projectID
	if moving || !previous.exists {
		if err := r.lockProjectForWork(tx, projectID); err != nil {
			return err
		}
	}
	if !previous.exists {
		err := tx.Table("issues").Create(issueValues(v)).Error
		if errors.Is(err, gorm.ErrDuplicatedKey) {
			return issuestore.ErrIssueScopeChanged
		}
		return err
	}
	var row issueRow
	err := r.locking(tx).Select("project_id", "payload").Where("id = ?", v.ID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrIssueNotFound
	}
	if err != nil {
		return err
	}
	project, err := row.executionProjectID()
	if err != nil {
		return err
	}
	if project != previous.projectID {
		return issuestore.ErrIssueScopeChanged
	}
	if previous.payload != nil && !bytes.Equal(previous.payload, row.Payload) {
		return issuestore.ErrIssueEditStale
	}
	if moving {
		var pending int64
		if err := tx.Model(&taskRow{}).Where("issue_id = ? AND status = ? AND COALESCE(run_id, '') = ''", v.ID, "queued").
			Count(&pending).Error; err != nil {
			return err
		}
		if pending != 0 {
			return apperr.New(apperr.Conflict, "需求正在派发，请完成或停止后再移动")
		}
	}
	return tx.Model(&issueRow{}).Where("id = ?", v.ID).Updates(issueValues(v)).Error
}

func (r *IssuesRepo) prepareIssueForSaveFrom(v, old domain.Issue, exists, fromSync bool) (domain.Issue, error) {
	v, err := issuestore.PrepareIssueForSave(v, old, exists, fromSync, time.Now().UTC())
	if err != nil {
		return v, err
	}
	if !exists && v.Number == 0 {
		v.Number, err = nextIssueNumber(r.DB, v.ProjectID)
		if err != nil {
			return v, err
		}
	}
	if v.AssigneeUserID == 0 {
		if project, found := r.projects.Project(v.ProjectID); found {
			v.AssigneeUserID = project.OwnerID
		}
	}
	if !v.WithoutSOP() {
		issuestore.BindDefaultWorkflow(&v, r.projectWorkflowID(v.ProjectID), r.projectIssueWorkflowID(v.ProjectID))
	}
	return v, nil
}

func nextIssueNumber(db *gorm.DB, projectID string) (int, error) {
	var maxNumber sql.NullInt64
	if err := db.Raw(`SELECT MAX(number) FROM issues WHERE project_id=?`, projectID).Scan(&maxNumber).Error; err != nil {
		return 0, err
	}
	return int(maxNumber.Int64) + 1, nil
}

func issueValues(v domain.Issue) map[string]any {
	ext := ""
	if v.ExternalRef != nil {
		ext = v.ExternalRef.ExternalID
	}
	var assignee any
	if v.AssigneeUserID > 0 {
		assignee = v.AssigneeUserID
	}
	return map[string]any{
		"id": v.ID, "project_id": v.ProjectID, "number": v.Number, "title": v.Title,
		"status": v.Status, "kind": v.Kind, "source": v.Source, "workflow_id": v.WorkflowID,
		"assignee_user_id": assignee, "external_id": ext, "payload": mustJSON(v),
		"created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}
}

// ResponsibleUser resolves the explicit issue responsibility first and falls
// back to the project's separately configured owner.
func (r *IssuesRepo) ResponsibleUser(issue domain.Issue) (domain.User, error) {
	userID := issue.AssigneeUserID
	if userID == 0 {
		project, ok := r.projects.Project(issue.ProjectID)
		if !ok || project.OwnerID == 0 {
			return domain.User{}, errors.New("项目未配置 Owner，需求也未配置责任人")
		}
		userID = project.OwnerID
	}
	user, ok := r.users.User(userID)
	if !ok {
		return domain.User{}, errors.New("需求责任人或项目 Owner 未关联有效用户")
	}
	return user, nil
}

// projectWorkflowID returns the project's configured default LOOP.
// DefaultIssueWorkflow returns the LOOP a new issue of the project would be
// bound to when it is saved without one (see bindDefaultWorkflow).
func (r *IssuesRepo) DefaultIssueWorkflow(projectID, source, kind string) string {
	v := domain.Issue{ProjectID: projectID, Source: source, Kind: kind}
	issuestore.BindDefaultWorkflow(&v, r.projectWorkflowID(projectID), r.projectIssueWorkflowID(projectID))
	return v.WorkflowID
}

func (r *IssuesRepo) projectWorkflowID(projectID string) string {
	if strings.TrimSpace(projectID) == "" {
		return ""
	}
	if p, ok := payloadOne[domain.Project](r.DB, "projects", projectID); ok {
		return strings.TrimSpace(p.WorkflowID)
	}
	return ""
}

func (r *IssuesRepo) projectIssueWorkflowID(projectID string) string {
	return projectIssueWorkflowIDIn(r.DB, projectID)
}

func projectIssueWorkflowIDIn(db *gorm.DB, projectID string) string {
	id := ProjectIssueWorkflowID(projectID)
	if id == "" {
		return ""
	}
	if _, ok := payloadOne[domain.WorkflowDefinition](db, "workflows", id); ok {
		return id
	}
	return ""
}

func (r *IssuesRepo) IssueHasTask(issueID string) bool {
	return r.IssueHasTaskForWorkflow(issueID, "")
}

func (r *IssuesRepo) IssueHasTaskForWorkflow(issueID, workflowID string) bool {
	issueID = strings.TrimSpace(issueID)
	if issueID == "" {
		return false
	}
	workflowID = strings.TrimSpace(workflowID)
	for _, task := range r.tasks.Tasks() {
		if task.IssueID != issueID || issuestore.IsAbandonedDispatch(task) {
			continue
		}
		taskWF := strings.TrimSpace(task.WorkflowID)
		// 旧 Task 可能没有 workflowId，按「这条需求已经跑过」处理，避免定时任务重复派发。
		if workflowID == "" || taskWF == "" || taskWF == workflowID {
			return true
		}
	}
	if workflowID != "" {
		return false
	}
	if issue, ok := r.Issue(issueID); ok && strings.TrimSpace(issue.LatestTaskID) != "" {
		task, found := r.tasks.Task(issue.LatestTaskID)
		return !found || task.IssueID != issue.ID || !issuestore.IsAbandonedDispatch(task)
	}
	return false
}

// ---------- Issue comments ----------

func (r *IssuesRepo) Comments(issueID string) []domain.IssueComment {
	out := payloadList[domain.IssueComment](r.DB, "issue_comments", "issue_id = ?", issueID)
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (r *IssuesRepo) PutComment(v domain.IssueComment) error {
	v.CreatedAt = time.Now().UTC()
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.lockIssueIdentity(tx, v.IssueID); err != nil {
			return err
		}
		return upsert(tx, "issue_comments", map[string]any{
			"id": v.ID, "issue_id": v.IssueID, "payload": mustJSON(v), "created_at": timePtr(v.CreatedAt),
		})
	})
}
