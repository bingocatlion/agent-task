package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"gorm.io/gorm"
)

// ---------- MR delivery states ( Gongfeng MCP delivery analytics ) ----------

func (r mrDeliveryStateRow) toDomain() domain.MRDeliveryState {
	item := domain.MRDeliveryState{
		MRProject: r.MRProject, MRIID: r.MRIID, MRURL: r.MRURL, State: r.State,
		TargetBranch: r.TargetBranch, IssueID: r.IssueID,
	}
	if r.RegisteredBy != nil {
		item.RegisteredBy = *r.RegisteredBy
	}
	if r.MergedAt != nil {
		item.MergedAt = r.MergedAt.UTC()
	}
	if r.CheckedAt != nil {
		item.CheckedAt = r.CheckedAt.UTC()
	}
	if r.Created != nil {
		item.CreatedAt = r.Created.UTC()
	}
	if r.Updated != nil {
		item.UpdatedAt = r.Updated.UTC()
	}
	return item
}

func mrDeliveryRowValues(item domain.MRDeliveryState, now time.Time) map[string]any {
	checked := timePtr(item.CheckedAt)
	return map[string]any{
		"mr_project": item.MRProject, "mr_iid": item.MRIID, "mr_url": item.MRURL,
		"state": item.State, "target_branch": domain.NormalizeBranchName(item.TargetBranch),
		"issue_id": item.IssueID, "merged_at": timePtr(item.MergedAt), "checked_at": checked,
		"created_at": timePtr(item.CreatedAt), "updated_at": timePtr(now),
	}
}

func (r *DeliveryRepo) mrDeliveryState(project string, iid int) (domain.MRDeliveryState, bool) {
	return mrDeliveryStateDB(r.DB, project, iid)
}

func mrDeliveryStateDB(db *gorm.DB, project string, iid int) (domain.MRDeliveryState, bool) {
	var row mrDeliveryStateRow
	if err := db.Where("mr_project = ? AND mr_iid = ?", project, iid).Take(&row).Error; err != nil {
		return domain.MRDeliveryState{}, false
	}
	return row.toDomain(), true
}

// EnsureMRDeliveryState registers (or refreshes) the link between an MR and an
// issue. The baseline-promote marker issue is protected from being overwritten
// by regular work items.
func (r *DeliveryRepo) EnsureMRDeliveryState(project string, iid int, url, issueID string) error {
	if project == "" || iid <= 0 {
		return nil
	}
	url = strings.TrimSpace(url)
	issueID = strings.TrimSpace(issueID)
	now := time.Now().UTC()
	return r.DB.Transaction(func(tx *gorm.DB) error {
		existing, ok := mrDeliveryStateDB(tx, project, iid)
		if !ok {
			_, err := insertIgnore(tx, "mr_delivery_states", mrDeliveryRowValues(domain.MRDeliveryState{
				MRProject: project, MRIID: iid, MRURL: url, State: "unknown", IssueID: issueID,
			}, now))
			return err
		}
		originalURL, originalIssueID := existing.MRURL, existing.IssueID
		if url != "" {
			existing.MRURL = url
		}
		if existing.IssueID == issueID || issueID == domain.BaselinePromoteIssueID {
			// keep
		} else if existing.IssueID == domain.BaselinePromoteIssueID {
			// never demote the baseline marker
		} else if issueID != "" {
			existing.IssueID = issueID
		}
		if existing.MRURL == originalURL && existing.IssueID == originalIssueID {
			return nil
		}
		return upsert(tx, "mr_delivery_states", mrDeliveryRowValues(existing, now))
	})
}

// SetMRDeliveryRegisteredBy records who registered an MR the first time; a
// later registration by someone else keeps the original user.
func (r *DeliveryRepo) SetMRDeliveryRegisteredBy(project string, iid int, userID int64) error {
	if project == "" || iid <= 0 || userID <= 0 {
		return nil
	}
	return r.DB.Table("mr_delivery_states").
		Where("mr_project = ? AND mr_iid = ? AND registered_by IS NULL", project, iid).
		Update("registered_by", userID).Error
}

func (r *DeliveryRepo) UpdateMRDeliveryState(project string, iid int, state string, targetBranch string, mergedAt, checkedAt time.Time) error {
	if project == "" || iid <= 0 {
		return nil
	}
	state = strings.TrimSpace(state)
	if state == "" {
		state = "unknown"
	}
	targetBranch = domain.NormalizeBranchName(targetBranch)
	if checkedAt.IsZero() {
		checkedAt = time.Now().UTC()
	}
	if err := r.recordMRState(project, iid, state, targetBranch, mergedAt, checkedAt); err != nil {
		return err
	}
	classified := r.classifyMRDelivery(domain.MRDeliveryState{
		MRProject:    project,
		State:        state,
		TargetBranch: targetBranch,
	})
	existing, ok := r.mrDeliveryState(project, iid)
	if !ok {
		return nil
	}
	if domain.IsBaselinePromoteIssueID(existing.IssueID) {
		if classified == "merged" {
			return r.PromoteIntegratedIssuesIfBaselineLanded(project, checkedAt)
		}
		return nil
	}
	if existing.IssueID != "" {
		if !r.shouldWriteIssueDeliveryFromMR(existing.IssueID, existing.MRURL) {
			return nil
		}
		if classified == "merged" {
			return r.MarkIssueDelivered(existing.IssueID, existing.MRURL, checkedAt)
		}
		return r.syncIssueMRState(existing.IssueID, existing.MRURL, classified)
	}
	return nil
}

// recordMRState stores a looked-up Gongfeng state without touching issues.
func (r *DeliveryRepo) recordMRState(project string, iid int, state, targetBranch string, mergedAt, checkedAt time.Time) error {
	values := map[string]any{"state": state, "target_branch": domain.NormalizeBranchName(targetBranch), "checked_at": checkedAt.UTC(), "updated_at": time.Now().UTC()}
	if state != "merged" {
		values["merged_at"] = nil
	} else if !mergedAt.IsZero() {
		// A response without a timestamp must not erase an authoritative time.
		values["merged_at"] = mergedAt.UTC()
	}
	return r.DB.Model(&mrDeliveryStateRow{}).
		Where("mr_project = ? AND mr_iid = ?", project, iid).
		Updates(values).Error
}

// MarkIssueDelivered locks a work item from MR polling / reconcile. mrURL must
// be one of the item's delivery MRs (or the item has none yet).
func (r *DeliveryRepo) MarkIssueDelivered(issueID, mrURL string, deliveredAt time.Time) error {
	return r.markIssueDelivered(issueID, singleDeliveryMR(mrURL), deliveredAt, false)
}

// MarkIssueDeliveredFromSOP locks a work item after a new LOOP run succeeds.
// Unlike MarkIssueDelivered, it may lock a human-reopened item again.
func (r *DeliveryRepo) MarkIssueDeliveredFromSOP(issueID, mrURL string, deliveredAt time.Time) error {
	return r.MarkIssueDeliveredFromSOPMRs(issueID, singleDeliveryMR(mrURL), deliveredAt)
}

// MarkIssueDeliveredFromSOPMRs is MarkIssueDeliveredFromSOP for a run that
// delivered one MR per repository. The list replaces the item's delivery MRs;
// an empty list keeps MRs from earlier deliveries.
func (r *DeliveryRepo) MarkIssueDeliveredFromSOPMRs(issueID string, mrs []domain.DeliveryMR, deliveredAt time.Time) error {
	return r.markIssueDelivered(issueID, mrs, deliveredAt, true)
}

// MarkIssueDeliveredFromSOPInProject commits the Issue and its MR delivery
// facts only while the Issue still belongs to the project that initiated the Run.
func (r *DeliveryRepo) MarkIssueDeliveredFromSOPInProject(issueID, projectID string, mrs []domain.DeliveryMR, deliveredAt time.Time) error {
	return r.commitIssueDelivery(issueID, &projectID, mrs, deliveredAt, true)
}

func (r *DeliveryRepo) commitIssueDelivery(issueID string, expectedProject *string, mrs []domain.DeliveryMR, deliveredAt time.Time, fromSOP bool) error {
	if deliveredAt.IsZero() {
		deliveredAt = time.Now().UTC()
	}
	r.issues.mu.Lock()
	defer r.issues.mu.Unlock()

	return r.DB.Transaction(func(tx *gorm.DB) error {
		var row issueRow
		if err := r.locking(tx).Where("id = ?", issueID).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				if expectedProject == nil {
					return nil
				}
				return issuestore.ErrIssueNotFound
			}
			return err
		}
		scope, err := row.executionProjectID()
		if err != nil {
			return err
		}
		if row.ID != issueID || expectedProject != nil && scope != *expectedProject {
			return issuestore.ErrIssueScopeChanged
		}
		old, err := row.toIssue()
		if err != nil {
			return err
		}
		issue, err := row.toIssue()
		if err != nil {
			return err
		}
		issue.ProjectID = scope
		if issueDeliverySkipped(issue, mrs, deliveredAt, fromSOP) ||
			(strings.EqualFold(issue.DeliveryState, "reopened") && !deliveredAt.After(issue.DeliveryUpdatedAt)) {
			return nil
		}
		txDeps := &deps{DB: tx}
		delivery := &DeliveryRepo{deps: txDeps, catalog: &CatalogRepo{deps: txDeps}}
		if err := delivery.applyIssueDelivery(&issue, mrs, deliveredAt, fromSOP); err != nil {
			return err
		}
		issues := &IssuesRepo{deps: txDeps, projects: &ProjectsRepo{deps: txDeps}}
		issue, err = issues.prepareIssueForSaveFrom(issue, old, true, false)
		if err != nil {
			return err
		}
		return tx.Model(&issueRow{}).Where("id = ?", row.ID).Updates(issueValues(issue)).Error
	}, r.admissionTxOptions()...)
}

func singleDeliveryMR(mrURL string) []domain.DeliveryMR {
	mrURL = strings.TrimSpace(mrURL)
	if mrURL == "" {
		return nil
	}
	mr := domain.DeliveryMR{URL: mrURL}
	if project, iid, _, ok := domain.ParseDeliveryMRURL(mrURL); ok {
		mr.Project, mr.IID = project, iid
	}
	return []domain.DeliveryMR{mr}
}

// registerDeliveryMR links the MR to the issue for polling and returns its
// classified state. A live Gongfeng lookup result is stored first.
func (r *DeliveryRepo) registerDeliveryMR(issueID string, mr domain.DeliveryMR, at time.Time) (string, error) {
	project, iid := mr.Project, mr.IID
	if project == "" || iid <= 0 {
		if p, n, _, ok := domain.ParseDeliveryMRURL(mr.URL); ok {
			project, iid = p, n
		}
	}
	if project == "" || iid <= 0 {
		return "unknown", nil
	}
	err := r.EnsureMRDeliveryState(project, iid, mr.URL, issueID)
	if st := strings.TrimSpace(mr.GongfengState); st != "" && err == nil {
		err = r.recordMRState(project, iid, st, mr.TargetBranch, time.Time{}, at)
	}
	return r.lookupMRDeliveryState(mr.URL), err
}

func (r *DeliveryRepo) markIssueDelivered(issueID string, mrs []domain.DeliveryMR, deliveredAt time.Time, fromSOP bool) error {
	issueID = strings.TrimSpace(issueID)
	if issueID == "" {
		return nil
	}
	return r.commitIssueDelivery(issueID, nil, mrs, deliveredAt, fromSOP)
}

func (r *DeliveryRepo) applyIssueDelivery(issue *domain.Issue, mrs []domain.DeliveryMR, deliveredAt time.Time, fromSOP bool) error {
	issue.DeliveryState = "merged"
	if len(mrs) > 0 && (fromSOP || len(issue.DeliveryMRList()) == 0) {
		list := make([]domain.DeliveryMR, 0, len(mrs))
		for _, mr := range mrs {
			state, err := r.registerDeliveryMR(issue.ID, mr, deliveredAt)
			if err != nil {
				return err
			}
			mr.State = state
			list = append(list, mr)
		}
		issue.SetDeliveryMRs(list)
	} else {
		for _, mr := range mrs {
			issue.SetDeliveryMRState(mr.URL, r.lookupMRDeliveryState(mr.URL))
		}
		if fromSOP {
			list := issue.DeliveryMRList()
			for idx := range list {
				list[idx].State = r.lookupMRDeliveryState(list[idx].URL)
			}
			issue.SetDeliveryMRs(list)
		}
	}
	issue.DeliveryUpdatedAt = deliveredAt.UTC()
	if issue.Status != "closed" {
		issue.Status = "done"
	}
	issue.AutomationState = "ignored"
	return nil
}

// issueDeliverySkipped reports whether a delivery signal must leave the work
// item untouched. deliveredAt must already be resolved (non-zero).
func issueDeliverySkipped(issue domain.Issue, mrs []domain.DeliveryMR, deliveredAt time.Time, fromSOP bool) bool {
	// A manually closed issue is an explicit terminal state. Background MR
	// polling and stale LOOP callbacks must not change it.
	if issue.ManuallyClosed() {
		return true
	}
	// A human reopen must stay open until a new LOOP succeeds. MR poll / reconcile
	// uses "now" as checkedAt and would otherwise immediately lock the item again.
	if strings.EqualFold(issue.DeliveryState, "reopened") && !fromSOP {
		return true
	}
	// Poll / reconcile may see leftover MRs from earlier LOOP runs. Those rows
	// stay in mr_delivery_states for analytics, but must not replace the
	// work item's delivery MRs.
	if !fromSOP {
		for _, mr := range mrs {
			if len(issue.DeliveryMRList()) > 0 && !issue.HasDeliveryMR(mr.URL) {
				return true
			}
		}
	}
	return issue.DeliveryState == "merged" && !deliveredAt.After(issue.DeliveryUpdatedAt)
}

func (r *DeliveryRepo) ReopenDeliveredIssue(issueID string) (domain.Issue, error) {
	now := time.Now().UTC()
	return r.issues.PatchIssue(issueID, func(issue *domain.Issue) error {
		return issuestore.ReopenDeliveredIssue(issue, now)
	})
}

// ReconcileMergedMRDeliveries applies terminal delivery state for MR rows that
// were already merged before this version was deployed. Human-reopened items
// stay open until a new LOOP succeeds.
func (r *DeliveryRepo) ReconcileMergedMRDeliveries() error {
	var rows []mrDeliveryStateRow
	if err := r.DB.Where("state = 'merged' AND issue_id <> '' AND issue_id <> ?", domain.BaselinePromoteIssueID).Find(&rows).Error; err != nil {
		return err
	}
	type mergedDelivery struct {
		issueID, mrURL string
		at             time.Time
	}
	items := []mergedDelivery{}
	for _, row := range rows {
		if r.classifyMRDelivery(row.toDomain()) != "merged" {
			continue
		}
		at := time.Time{}
		if row.Updated != nil {
			at = *row.Updated
		}
		if row.CheckedAt != nil {
			at = *row.CheckedAt
		}
		items = append(items, mergedDelivery{issueID: row.IssueID, mrURL: row.MRURL, at: at})
	}
	for _, item := range items {
		if err := r.MarkIssueDelivered(item.issueID, item.mrURL, item.at); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileUnlinkedDeliveryMRs attaches MR links from the succeeded run
// that owns the current delivery. It does not change the issue lifecycle.
func (r *DeliveryRepo) ReconcileUnlinkedDeliveryMRs() error {
	return r.reconcileSuccessfulDeliveries(true)
}

// ReconcileCompletedDeliveries locks issues whose latest LOOP succeeded
// before delivery locking shipped.
func (r *DeliveryRepo) ReconcileCompletedDeliveries() error {
	return r.reconcileSuccessfulDeliveries(false)
}

func (r *DeliveryRepo) reconcileSuccessfulDeliveries(linksOnly bool) error {
	for _, issue := range r.issues.Issues() {
		if !issueNeedsDeliveryRecovery(issue, linksOnly) {
			continue
		}
		task, found := r.tasks.Task(strings.TrimSpace(issue.LatestTaskID))
		if !found || task.IssueID != issue.ID || strings.TrimSpace(task.RunID) == "" || !linksOnly && task.Status != "completed" {
			continue
		}
		run, err := r.runs.ReadEvaluationRun(task.RunID)
		if err != nil {
			return err
		}
		if run.ID != task.RunID || !deliveryRunMatchesIssue(run, issue) {
			continue
		}
		mrs := domain.ResolveRunDeliveryMRs(run, nil)
		if linksOnly && len(mrs) == 0 {
			continue
		}
		if err := r.commitRecoveredDelivery(issue, task, run, mrs, linksOnly); err != nil {
			return err
		}
	}
	return nil
}

func issueNeedsDeliveryRecovery(issue domain.Issue, linksOnly bool) bool {
	if issue.ManuallyClosed() || strings.TrimSpace(issue.LatestTaskID) == "" {
		return false
	}
	if linksOnly {
		return issue.DeliveryLocked() && len(issue.DeliveryMRList()) == 0
	}
	return !issue.DeliveryLocked() && !strings.EqualFold(issue.DeliveryState, "reopened")
}

func deliveryRunMatchesIssue(run domain.Run, issue domain.Issue) bool {
	scope := run.ExecutionContext
	return run.Status == "succeeded" && !scope.IsEvolutionReplay() &&
		(scope.ProjectID == "" || scope.ProjectID == issue.ProjectID) &&
		(scope.IssueID == "" || scope.IssueID == issue.ID)
}

func (r *DeliveryRepo) commitRecoveredDelivery(snapshot domain.Issue, task domain.Task, run domain.Run, mrs []domain.DeliveryMR, linksOnly bool) error {
	r.issues.mu.Lock()
	defer r.issues.mu.Unlock()
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var row issueRow
		if err := r.locking(tx).Where("id = ?", snapshot.ID).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		projectID, err := row.executionProjectID()
		if err != nil {
			return err
		}
		if row.ID != snapshot.ID || projectID != snapshot.ProjectID {
			return nil
		}
		issue, err := row.toIssue()
		if err != nil {
			return err
		}
		issue.ProjectID = projectID
		if strings.TrimSpace(issue.LatestTaskID) != task.ID || !issue.DeliveryUpdatedAt.Equal(snapshot.DeliveryUpdatedAt) ||
			!issueNeedsDeliveryRecovery(issue, linksOnly) {
			return nil
		}
		var currentTask taskRow
		if err := r.locking(tx).Select("id", "issue_id", "run_id", "status").Where("id = ?", task.ID).Take(&currentTask).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if currentTask.ID != task.ID || currentTask.IssueID != issue.ID || currentTask.RunID != run.ID ||
			(!linksOnly && currentTask.Status != "completed") {
			return nil
		}
		var currentRun runRow
		if err := r.locking(tx).Select("id", "status", "revision", "execution_generation", "execution_context", "updated_at").
			Where("id = ?", run.ID).Take(&currentRun).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		latest := runFromRow(currentRun)
		if latest.ID != run.ID || latest.Revision != run.Revision || latest.Generation != run.Generation ||
			!latest.UpdatedAt.Equal(run.UpdatedAt) || !deliveryRunMatchesIssue(latest, issue) {
			return nil
		}
		txDeps := &deps{DB: tx}
		delivery := &DeliveryRepo{deps: txDeps, catalog: &CatalogRepo{deps: txDeps}}
		at := run.UpdatedAt
		if at.IsZero() || linksOnly {
			at = time.Now().UTC()
		}
		before := issue
		if linksOnly {
			for i := range mrs {
				state, err := delivery.registerDeliveryMR(issue.ID, mrs[i], at)
				if err != nil {
					return err
				}
				mrs[i].State = state
			}
			issue.SetDeliveryMRs(mrs)
		} else if err := delivery.applyIssueDelivery(&issue, mrs, at, false); err != nil {
			return err
		}
		issues := &IssuesRepo{deps: txDeps, projects: &ProjectsRepo{deps: txDeps}}
		issue, err = issues.prepareIssueForSaveFrom(issue, before, true, false)
		if err != nil {
			return err
		}
		return tx.Model(&issueRow{}).Where("id = ?", row.ID).Updates(issueValues(issue)).Error
	}, r.admissionTxOptions()...)
}

// ReconcileDeliveryMRStates refreshes deliveryMrState labels for locked issues.
func (r *DeliveryRepo) ReconcileDeliveryMRStates() error {
	for _, issue := range r.issues.Issues() {
		if !issue.DeliveryLocked() {
			continue
		}
		list := issue.DeliveryMRList()
		if len(list) == 0 {
			if issue.DeliveryMRState != "" {
				issue.DeliveryMRState = ""
				_ = r.issues.PutIssue(issue)
			}
			continue
		}
		for idx := range list {
			state := r.lookupMRDeliveryState(list[idx].URL)
			// Keep a mainline label after the human-owned baseline → default MR
			// landed; the work MR still targets the integrate branch.
			if state == "" || domain.KeepMainlineDeliveryLabel(list[idx].State, state) {
				continue
			}
			list[idx].State = state
		}
		before := issue
		issue.SetDeliveryMRs(list)
		if deliveryMRFieldsEqual(before, issue) {
			continue
		}
		_ = r.issues.PutIssue(issue)
	}
	return r.ReconcileBaselinePromoteDeliveries()
}

// PromoteIssueToMainline marks a baseline-integrated issue as on the default
// branch after the human-owned promote MR merged. The work MR URL is kept.
func (r *DeliveryRepo) PromoteIssueToMainline(issueID, mrURL string, at time.Time) error {
	issueID = strings.TrimSpace(issueID)
	if issueID == "" {
		return nil
	}
	issue, ok := r.issues.Issue(issueID)
	if !ok {
		return nil
	}
	if strings.EqualFold(issue.DeliveryState, "reopened") {
		return nil
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	changed := false
	if issue.DeliveryState != "merged" {
		issue.DeliveryState = "merged"
		if issue.Status != "closed" {
			issue.Status = "done"
		}
		issue.AutomationState = "ignored"
		changed = true
	}
	before := issue
	if trimmed := strings.TrimSpace(mrURL); trimmed != "" {
		issue.SetDeliveryMRState(trimmed, "merged")
	} else if len(issue.DeliveryMRList()) == 0 {
		issue.DeliveryMRState = "merged"
	}
	if !deliveryMRFieldsEqual(before, issue) {
		changed = true
	}
	if at.After(issue.DeliveryUpdatedAt) {
		issue.DeliveryUpdatedAt = at.UTC()
		changed = true
	}
	if !changed {
		return nil
	}
	return r.issues.PutIssue(issue)
}

// PromoteIntegratedIssuesIfBaselineLanded no longer upgrades labels from a
// promote MR's timestamp. Whether baseline work is on the default branch is
// decided by commit containment in the MR sync.
func (r *DeliveryRepo) PromoteIntegratedIssuesIfBaselineLanded(string, time.Time) error {
	return nil
}

// ReconcileBaselinePromoteDeliveries used to fan a merged promote MR out by
// timestamp. Commit containment in the MR sync owns that decision now.
func (r *DeliveryRepo) ReconcileBaselinePromoteDeliveries() error {
	return nil
}

func (r *DeliveryRepo) promoteIntegratedIssues(project string, promoteAt time.Time) error {
	seen := map[string]struct{}{}
	var rows []mrDeliveryStateRow
	if err := r.DB.Where("mr_project = ? AND issue_id <> '' AND issue_id <> ?", project, domain.BaselinePromoteIssueID).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		item := row.toDomain()
		if domain.IsBaselinePromoteIssueID(item.IssueID) {
			continue
		}
		at := item.UpdatedAt
		if !item.CheckedAt.IsZero() {
			at = item.CheckedAt
		}
		if r.classifyMRDelivery(domain.MRDeliveryState{MRProject: project, State: item.State, TargetBranch: item.TargetBranch}) != "integrated" {
			continue
		}
		if !domain.WorkLandedWithPromote(at.UTC(), promoteAt) {
			continue
		}
		if err := r.PromoteIssueToMainline(item.IssueID, item.MRURL, promoteAt); err != nil {
			return err
		}
		seen[item.IssueID] = struct{}{}
	}
	for _, issue := range r.issues.Issues() {
		if _, ok := seen[issue.ID]; ok {
			continue
		}
		if !domain.WorkLandedWithPromote(issue.DeliveryUpdatedAt, promoteAt) {
			continue
		}
		for _, mr := range issue.DeliveryMRList() {
			if !strings.EqualFold(mr.State, "integrated") {
				continue
			}
			proj, _, _, ok := domain.ParseDeliveryMRURL(mr.URL)
			if !ok || !strings.EqualFold(strings.TrimSpace(proj), project) {
				continue
			}
			if err := r.PromoteIssueToMainline(issue.ID, mr.URL, promoteAt); err != nil {
				return err
			}
		}
	}
	return nil
}

// recoverUnlinkedDeliveryMRs reads the issue's latest succeeded LOOP. Branch
// lookup already ran at delivery time; this pass only recovers MR URLs quoted
// in artifacts so a missed link can be attached without reopening the item.
// MergedWorkMRs lists merged work MRs for one Gongfeng project. Baseline
// promote rows are omitted; the caller decides landing from commit refs.
func (r *DeliveryRepo) MergedWorkMRs(project string) ([]domain.MRDeliveryState, error) {
	project = strings.TrimSpace(project)
	if project == "" {
		return nil, nil
	}
	var rows []mrDeliveryStateRow
	if err := r.DB.Where("mr_project = ? AND state = ? AND issue_id <> '' AND issue_id <> ?", project, "merged", domain.BaselinePromoteIssueID).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.MRDeliveryState, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.toDomain())
	}
	return out, nil
}

// ApplyDefaultBranchLanding sets the delivery label from whether the work
// commit is contained in the default branch. The work MR URL is kept.
func (r *DeliveryRepo) ApplyDefaultBranchLanding(issueID, mrURL string, onDefault bool) error {
	if onDefault {
		return r.PromoteIssueToMainline(issueID, mrURL, time.Now().UTC())
	}
	return r.demoteIssueToBaseline(issueID, mrURL)
}

func (r *DeliveryRepo) demoteIssueToBaseline(issueID, mrURL string) error {
	issue, ok := r.issues.Issue(strings.TrimSpace(issueID))
	if !ok || strings.EqualFold(issue.DeliveryState, "reopened") {
		return nil
	}
	mrURL = strings.TrimSpace(mrURL)
	if mrURL == "" || !strings.EqualFold(issue.DeliveryMRState, "merged") {
		return nil
	}
	before := issue
	if !issue.SetDeliveryMRState(mrURL, "integrated") {
		return nil
	}
	if deliveryMRFieldsEqual(before, issue) {
		return nil
	}
	return r.issues.PutIssue(issue)
}

func (r *DeliveryRepo) lookupMRDeliveryState(mrURL string) string {
	project, iid, _, ok := domain.ParseDeliveryMRURL(mrURL)
	if !ok {
		return ""
	}
	states := r.MRDeliveryStatesMap([]domain.MRDeliveryKey{{Project: project, IID: iid}})
	if st, ok := states[domain.MRDeliveryKey{Project: project, IID: iid}]; ok {
		if classified := r.classifyMRDelivery(st); classified != "" {
			return classified
		}
	}
	return "unknown"
}

func (r *DeliveryRepo) classifyMRDelivery(st domain.MRDeliveryState) string {
	def, integ := r.branchContextForMRProject(st.MRProject)
	return domain.ClassifyMRDeliveryState(st.State, st.TargetBranch, def, integ)
}

func (r *DeliveryRepo) branchContextForMRProject(project string) (defaultBranch, integrate string) {
	integrate = domain.DefaultIntegrateBranch
	project = strings.TrimSpace(project)
	if project == "" {
		return "", integrate
	}
	for _, repo := range r.catalog.Repositories() {
		if strings.EqualFold(strings.TrimSpace(repo.GongfengProjectID), project) {
			return strings.TrimSpace(repo.DefaultBranch), strings.TrimSpace(repo.IntegrateBranch)
		}
	}
	return "", integrate
}

func (r *DeliveryRepo) shouldWriteIssueDeliveryFromMR(issueID, mrURL string) bool {
	issue, ok := r.issues.Issue(strings.TrimSpace(issueID))
	if !ok {
		return false
	}
	if len(issue.DeliveryMRList()) == 0 {
		return true
	}
	return issue.HasDeliveryMR(mrURL)
}

func (r *DeliveryRepo) syncIssueMRState(issueID, mrURL, state string) error {
	issue, ok := r.issues.Issue(strings.TrimSpace(issueID))
	if !ok {
		return nil
	}
	if !r.shouldWriteIssueDeliveryFromMR(issue.ID, mrURL) {
		return nil
	}
	state = strings.TrimSpace(state)
	if strings.TrimSpace(mrURL) == "" || state == "" {
		return nil
	}
	before := issue
	issue.SetDeliveryMRState(mrURL, state)
	if deliveryMRFieldsEqual(before, issue) {
		return nil
	}
	return r.issues.PutIssue(issue)
}

func deliveryMRFieldsEqual(a, b domain.Issue) bool {
	if a.DeliveryMRURL != b.DeliveryMRURL || a.DeliveryMRState != b.DeliveryMRState || len(a.DeliveryMRs) != len(b.DeliveryMRs) {
		return false
	}
	for i := range a.DeliveryMRs {
		if a.DeliveryMRs[i] != b.DeliveryMRs[i] {
			return false
		}
	}
	return true
}

func (r *DeliveryRepo) MRDeliveryStatesMap(keys []domain.MRDeliveryKey) map[domain.MRDeliveryKey]domain.MRDeliveryState {
	out, _ := r.LookupMRDeliveryStates(context.Background(), keys)
	return out
}

func (r *DeliveryRepo) LookupMRDeliveryStates(ctx context.Context, keys []domain.MRDeliveryKey) (map[domain.MRDeliveryKey]domain.MRDeliveryState, error) {
	out := map[domain.MRDeliveryKey]domain.MRDeliveryState{}
	if len(keys) == 0 {
		return out, nil
	}
	conditions := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys)*2)
	for _, k := range keys {
		if k.Project == "" || k.IID <= 0 {
			continue
		}
		conditions = append(conditions, "(mr_project = ? AND mr_iid = ?)")
		args = append(args, k.Project, k.IID)
	}
	if len(conditions) == 0 {
		return out, nil
	}
	var rows []mrDeliveryStateRow
	if err := r.DB.WithContext(ctx).Where(strings.Join(conditions, " OR "), args...).Find(&rows).Error; err != nil {
		return out, err
	}
	for _, row := range rows {
		item := row.toDomain()
		out[domain.MRDeliveryKey{Project: item.MRProject, IID: item.MRIID}] = item
	}
	return out, nil
}

func (r *DeliveryRepo) MRDeliveryStatesNeedingRefresh(staleBefore time.Time) ([]domain.MRDeliveryState, error) {
	var rows []mrDeliveryStateRow
	if err := r.DB.
		Where("(state NOT IN ('merged', 'closed') OR (state='merged' AND (target_branch='' OR merged_at IS NULL))) AND (checked_at IS NULL OR checked_at < ?)", staleBefore.UTC()).
		Order("checked_at IS NULL DESC, checked_at ASC").
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := []domain.MRDeliveryState{}
	for _, row := range rows {
		out = append(out, row.toDomain())
	}
	return out, nil
}

func (r *DeliveryRepo) ListMRDeliveryStates() ([]domain.MRDeliveryState, error) {
	var rows []mrDeliveryStateRow
	if err := r.DB.Order("updated_at DESC").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := []domain.MRDeliveryState{}
	for _, row := range rows {
		out = append(out, row.toDomain())
	}
	return out, nil
}

// DiscoverMRDeliveryStatesFromArtifacts registers MR links found in run artifacts.
func (r *DeliveryRepo) DiscoverMRDeliveryStatesFromArtifacts() error {
	var rows []struct {
		ExecutionContext string `gorm:"column:execution_context"`
		Name             string `gorm:"column:name"`
		NodeID           string `gorm:"column:node_id"`
		Content          string `gorm:"column:content"`
	}
	if err := r.DB.Table("run_artifacts").
		Joins("JOIN runs r ON r.id = run_artifacts.run_id").
		Where("run_artifacts.content LIKE ? AND (run_artifacts.name IN ('mr-body','e2e-report','closeout') OR run_artifacts.node_id='mr' OR run_artifacts.name LIKE '%mr%') AND run_artifacts.name NOT LIKE '%patch%' AND run_artifacts.name NOT LIKE '%diff%'", "%merge_requests/%").
		Select("r.execution_context AS execution_context, run_artifacts.name AS name, run_artifacts.node_id AS node_id, run_artifacts.content AS content").
		Find(&rows).Error; err != nil {
		return err
	}
	type pending struct {
		project string
		iid     int
		url     string
		issueID string
		pri     int
	}
	seen := map[string]pending{}
	for _, row := range rows {
		pri := domain.MRArtifactPriority(row.Name, "", row.NodeID)
		if pri <= 0 {
			continue
		}
		issueID := issueIDFromExecutionContext(row.ExecutionContext)
		for _, ref := range domain.ParseGongfengMRs(row.Content) {
			key := ref.Project + "#" + fmt.Sprintf("%d", ref.IID)
			if cur, exists := seen[key]; exists && (cur.pri > pri || (cur.pri == pri && len(cur.url) >= len(ref.URL))) {
				continue
			}
			seen[key] = pending{project: ref.Project, iid: ref.IID, url: ref.URL, issueID: issueID, pri: pri}
		}
	}
	for _, item := range seen {
		if err := r.EnsureMRDeliveryState(item.project, item.iid, item.url, item.issueID); err != nil {
			return err
		}
	}
	return nil
}

func issueIDFromExecutionContext(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var ctx domain.TelemetryContext
	if json.Unmarshal([]byte(raw), &ctx) != nil {
		return ""
	}
	return strings.TrimSpace(ctx.IssueID)
}

// ---------- Delivery analytics ----------

// deliveryRunIssueID returns the run's requirement ID when the run counts
// toward deliveries under filter; buildDeliveries and countDeliveryGroups
// must share this so the overview badge matches the delivery tab.
func deliveryRunIssueID(filter domain.AnalyticsFilter, run domain.Run, issues map[string]domain.Issue) (string, bool) {
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	if issueID == "" {
		return "", false
	}
	if filter.WorkflowID != "" && run.WorkflowID != filter.WorkflowID {
		return "", false
	}
	if !analyticsRunInWindow(run, filter) {
		return "", false
	}
	issue := issues[issueID]
	if filter.UserID != "" && !analyticsRunMatchesUser(run, filter.UserID, issue) {
		return "", false
	}
	if filter.IssueSource != "" && !analyticsIssueMatchesSource(issue, filter.IssueSource) {
		return "", false
	}
	if filter.RequirementsOnly && !analyticsIsRequirementIssue(issue) {
		return "", false
	}
	return issueID, true
}

// countDeliveryGroups is the overview counterpart of len(buildDeliveries):
// same run filter and grouping, without MR lookups or phase accounting.
func countDeliveryGroups(filter domain.AnalyticsFilter, runs []domain.Run, issues map[string]domain.Issue) int {
	groups := map[string]struct{}{}
	for _, run := range runs {
		issueID, ok := deliveryRunIssueID(filter, run, issues)
		if !ok {
			continue
		}
		groups[analyticsreport.DeliveryGroupKey(issueID, issues[issueID], run)] = struct{}{}
	}
	return len(groups)
}

// buildDeliveries 按需求聚合全部关联执行。issues 允许传入已加载的需求快照，
// 传 nil 时内部自行加载，避免同一次分析重复查询。
func (r *DeliveryRepo) buildDeliveries(filter domain.AnalyticsFilter, now time.Time, runs []domain.Run, workflowDefs map[string]domain.WorkflowDefinition, issues map[string]domain.Issue) []domain.AnalyticsDelivery {

	if issues == nil {
		issues = map[string]domain.Issue{}
		for _, issue := range r.issues.Issues() {
			issues[issue.ID] = issue
		}
	}
	mrRuns := make([]domain.Run, 0, len(runs))
	for _, run := range runs {
		if _, ok := deliveryRunIssueID(filter, run, issues); ok {
			mrRuns = append(mrRuns, run)
		}
	}

	projectCache := map[string]domain.Project{}
	lanes := func(issue domain.Issue, attempts []domain.Run) []domain.RequirementLane {
		var project domain.Project
		if issue.ID != "" && r.catalog != nil && r.catalog.projects != nil {
			cached, seen := projectCache[issue.ProjectID]
			if !seen {
				cached, _ = r.catalog.projects.Project(issue.ProjectID)
				projectCache[issue.ProjectID] = cached
			}
			project = cached
		}
		return compactDeliveryLanes(BuildRequirementSnapshot(issue, project, attempts, nil, workflowDefs, now).Lanes)
	}
	out, mrsByIssue := analyticsreport.BuildDeliveries(now, mrRuns, workflowDefs, issues, r.mrTextsByRun(mrRuns), lanes)
	r.applyMRDeliveryStates(out, mrsByIssue, issues)
	return out
}
func (r *DeliveryRepo) applyMRDeliveryStates(items []domain.AnalyticsDelivery, mrsByIssue map[string][]analyticsreport.MRRef, issues map[string]domain.Issue) {
	if len(items) == 0 {
		return
	}
	// 收集该批次所有 issue 关联到的全部 MR（不只是展示用的那个），逐一 ensure 并批量查状态。
	keySet := make(map[domain.MRDeliveryKey]struct{})
	ensured := map[string]struct{}{}
	ensure := func(project string, iid int, url, issueID string) {
		if project == "" || iid <= 0 {
			return
		}
		ensureKey := fmt.Sprintf("%s\x00%d\x00%s\x00%s", project, iid, url, issueID)
		if _, ok := ensured[ensureKey]; !ok {
			_ = r.EnsureMRDeliveryState(project, iid, url, issueID)
			ensured[ensureKey] = struct{}{}
		}
		keySet[domain.MRDeliveryKey{Project: project, IID: iid}] = struct{}{}
	}
	for i := range items {
		for _, ref := range mrsByIssue[items[i].IssueID] {
			ensure(ref.Project, ref.IID, ref.URL, items[i].IssueID)
		}
		// 兜底：展示用的 MR 一般已在 mrs 中，这里再确保一次。
		ensure(items[i].MRProject, items[i].MRIID, items[i].MRURL, items[i].IssueID)
	}

	var states map[domain.MRDeliveryKey]domain.MRDeliveryState
	var repositories []domain.Repository
	if len(keySet) > 0 {
		keys := make([]domain.MRDeliveryKey, 0, len(keySet))
		for k := range keySet {
			keys = append(keys, k)
		}
		states = r.MRDeliveryStatesMap(keys)
		repositories = r.catalog.Repositories()

	}
	analyticsreport.ApplyMRDeliveryStates(items, mrsByIssue, issues, states, repositories)
}
func (r *DeliveryRepo) mrTextsByRun(runs []domain.Run) map[string]string {
	out := map[string]string{}
	if len(runs) == 0 {
		return out
	}
	if len(runs) > 500 {
		for start := 0; start < len(runs); start += 500 {
			for id, value := range r.mrTextsByRun(runs[start:min(start+500, len(runs))]) {
				out[id] = value
			}
		}
		return out
	}
	ids := make([]string, 0, len(runs))
	byID := map[string]domain.Run{}
	for _, run := range runs {
		ids = append(ids, run.ID)
		byID[run.ID] = run
	}
	var rows []runArtifactRow
	if err := r.DB.Where("run_id IN ? AND content LIKE ? AND name NOT LIKE ? AND name NOT LIKE ?", ids, "%merge_requests/%", "%patch%", "%diff%").
		Select("run_id", "name", "path", "node_id", "content").Order("created_at, id").Find(&rows).Error; err != nil {
		return out
	}
	for _, row := range rows {
		run := byID[row.RunID]
		run.Artifacts = append(run.Artifacts, domain.Artifact{Name: row.Name, Path: row.Path, NodeID: row.NodeID, Content: row.Content})
		byID[row.RunID] = run
	}
	for id, run := range byID {
		out[id] = analyticsreport.RunMRText(run)
	}
	return out
}

func compactDeliveryLanes(lanes []domain.RequirementLane) []domain.RequirementLane {
	if len(lanes) == 0 {
		return nil
	}
	out := make([]domain.RequirementLane, len(lanes))
	for i, lane := range lanes {
		lane.Stages = nil
		out[i] = lane
	}
	return out
}
