package httpapi

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/evolution"
	"agentflow/internal/projectstore"
	"agentflow/internal/runeval"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

const (
	sopDetectionInterval    = 10 * time.Second
	sopDetectionTimeout     = 3 * time.Minute
	sopDetectionLease       = sopDetectionTimeout + time.Minute
	sopDetectionUnavailable = "SOP 检测存储不可用"
)

type sopDetectionRuns interface {
	runstore.HTTPStore
	runstore.RunSummaryReader
	runstore.SOPDetections
	runstore.EvolutionReplayUsage
	ReadLatestRunEval(string) (domain.RunEvalRecord, bool, error)
}

func (h *evolutionHandlers) sopDetectionStores() (projectstore.SOPDetectionSettings, sopDetectionRuns, accountstore.EvaluationAccounts, bool) {
	selectedAccounts := h.accountStore != nil && h.accountStore != h.repo.UsersRepo
	if (h.projectSettings == nil) != (h.runHTTP == nil) || selectedAccounts != (h.runHTTP != nil) {
		return nil, nil, nil, false
	}
	settings, projectsOK := h.projectAccessStore().(projectstore.SOPDetectionSettings)
	runs, runsOK := h.runHTTPStorage().(sopDetectionRuns)
	accounts, accountsOK := h.accountStorage().(accountstore.EvaluationAccounts)
	return settings, runs, accounts, projectsOK && runsOK && accountsOK
}

func (h *evolutionHandlers) readSOPDetectionSetting(projectID string) (domain.SOPDetectionConfig, bool, error) {
	settings, available := h.projectAccessStore().(projectstore.SOPDetectionSettings)
	if !available {
		return domain.SOPDetectionConfig{}, false, fmt.Errorf("%s", sopDetectionUnavailable)
	}
	return settings.ReadSOPDetection(projectID)
}

func (h *evolutionHandlers) sopDetectionModel(projectID string) string {
	config, _, _ := h.readSOPDetectionSetting(projectID)
	return strings.TrimSpace(config.Model)
}

func (h *evolutionHandlers) putSOPDetection(c *gin.Context) {
	projectID := strings.TrimSpace(c.Query("projectId"))
	if projectID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择项目"})
		return
	}
	settings, _, accounts, available := h.sopDetectionStores()
	if !available {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
		return
	}
	_, found, err := settings.ReadSOPDetection(projectID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
		return
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "项目不存在"})
		return
	}
	project, found, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
		return
	}
	if !h.allowEvolutionProject(c, project, found && project.ID == projectID, false) || !h.requireProjectWriter(c, projectID) {
		return
	}
	var setting domain.EvoSOPDetectionSetting
	if !decode(c, &setting) {
		return
	}
	config := domain.SOPDetectionConfig{}
	if setting.Enabled {
		current, loggedIn := h.requestUser(c.Request, true)
		if !loggedIn {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "请登录并选择检测模型"})
			return
		}
		user, found, err := accounts.ReadRunEvalAccount(current.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": sopDetectionUnavailable})
			return
		}
		if !found || accountstore.CanonicalLogin(user.LoginName) != accountstore.CanonicalLogin(current.LoginName) {
			c.JSON(http.StatusForbidden, gin.H{"error": "配置账号不可用"})
			return
		}
		if assistantModelUnspecified(setting.Model) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请选择检测模型"})
			return
		}
		model, err := resolveFeatureModel(user, setting.Model)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		config = domain.SOPDetectionConfig{Enabled: true, Model: model, EnabledAt: time.Now().UTC(), ConfiguredBy: user.ID}
	}
	config, err = settings.UpdateSOPDetection(c.Request.Context(), projectstore.SOPDetectionUpdate{
		ProjectID: projectID, ActorID: h.currentUserID(c), MayManageAnyProject: !h.authRequired() || h.isPlatformAdmin(c.Request),
		AllowOpenProject: !h.fixedExecution, Config: config,
	})
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, domain.EvoSOPDetectionSetting{Enabled: config.Enabled, Model: config.Model})
}

type sopTraceEvaluator func(context.Context, string, domain.SOPDetectionConfig, domain.Run) (domain.RunEvalResult, error)

func (h *evolutionHandlers) monitorSOPDetection(ctx context.Context, recovery <-chan struct{}) {
	if recovery != nil {
		select {
		case <-ctx.Done():
			return
		case <-recovery:
		}
	}
	ticker := time.NewTicker(sopDetectionInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		h.sweepSOPDetections(ctx, h.evaluateSOPTrace)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *evolutionHandlers) sweepSOPDetections(ctx context.Context, evaluate sopTraceEvaluator) {
	settings, runs, accounts, available := h.sopDetectionStores()
	if !available {
		return
	}
	projects, err := settings.SOPDetectionProjects()
	if err != nil {
		log.Printf("SOP detection projects: %v", err)
		return
	}
	now := time.Now().UTC()
	scannedProjects := map[string]bool{}
	for _, project := range projects {
		if ctx.Err() != nil {
			return
		}
		if project.Config.EnabledAt.IsZero() {
			continue
		}
		if budget := h.projectBudgetStatus(project.ID, now); budget.Exceeded {
			log.Printf("SOP detection project %s skipped: %s", project.ID, budget.Reason)
			scannedProjects[project.ID] = true
			continue
		}
		scannedProjects[project.ID] = true
		var disabledWFIDs []string
		for wfID, pol := range h.repo.EvoSOPPolicies(project.ID) {
			if (!pol.Enabled || evolution.IsSOPPolicySleeping(pol, now)) && strings.TrimSpace(wfID) != "" {
				disabledWFIDs = append(disabledWFIDs, wfID)
			}
		}
		ids, err := runs.PendingSOPDetectionsExcludingWorkflows(project.ID, disabledWFIDs, project.Config.EnabledAt, time.Now().UTC().Add(-sopDetectionLease), 2)
		if err != nil {
			log.Printf("SOP detection queue %s: %v", project.ID, err)
			continue
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			if err := h.detectSOPRun(ctx, settings, runs, accounts, project, id, evaluate); err != nil {
				log.Printf("SOP detection run %s: %v", id, err)
			}
		}
	}

	// Also auto-detect runs for individually enabled SOP policies without requiring
	// the legacy project-level SOP detection toggle.
	staleBefore := time.Now().UTC().Add(-sopDetectionLease)
	since := time.Now().UTC().AddDate(0, 0, -evoDefaultWindowDays)
	policiesByProject := map[string]map[string]domain.EvoSOPPolicy{}
	for _, policy := range h.repo.AllEnabledEvoSOPPolicies() {
		if scannedProjects[policy.ProjectID] || evolution.IsSOPPolicySleeping(policy, now) {
			continue
		}
		if policiesByProject[policy.ProjectID] == nil {
			policiesByProject[policy.ProjectID] = map[string]domain.EvoSOPPolicy{}
		}
		policiesByProject[policy.ProjectID][policy.WorkflowID] = policy
	}
	for projectID, wfPolicies := range policiesByProject {
		if ctx.Err() != nil {
			return
		}
		if budget := h.projectBudgetStatus(projectID, now); budget.Exceeded {
			log.Printf("SOP policy detection project %s skipped: %s", projectID, budget.Reason)
			continue
		}
		wfIDs := make([]string, 0, len(wfPolicies))
		for wfID := range wfPolicies {
			wfIDs = append(wfIDs, wfID)
		}
		if len(wfIDs) == 0 {
			continue
		}
		ids, err := runs.PendingSOPDetectionsForWorkflows(projectID, wfIDs, since, staleBefore, 4)
		if err != nil {
			log.Printf("SOP policy detection queue %s: %v", projectID, err)
			continue
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			run, err := readSOPRun(runs, projectID, id)
			if err != nil {
				log.Printf("SOP policy detection run %s: %v", id, err)
				continue
			}
			if run.ID == "" || strings.TrimSpace(run.WorkflowID) == "" {
				continue
			}
			policy, enabled := wfPolicies[run.WorkflowID]
			if !enabled || !policy.Enabled {
				continue
			}
			user, err := h.sopDetectionActor(accounts, projectID, policy.UpdatedBy)
			if err != nil {
				continue
			}
			config, found, err := settings.ReadSOPDetection(projectID)
			if err != nil || !found || config.Enabled && !config.EnabledAt.IsZero() {
				continue
			}
			wf, found, err := h.resolveSOPWorkflow(ctx, projectID, run.WorkflowID, []domain.Run{run})
			if err != nil || !found {
				continue
			}
			_, resolvedModel, ok := h.applySOPModelCredentials(ctx, user, firstNonEmpty(strings.TrimSpace(policy.Model), strings.TrimSpace(config.Model)), wf, evoAutoAllowSharedKey())
			if !ok {
				continue
			}
			model := firstNonEmpty(strings.TrimSpace(policy.Model), strings.TrimSpace(resolvedModel), strings.TrimSpace(config.Model))
			if model == "" {
				continue
			}
			cfg := domain.SOPDetectionConfig{Enabled: true, Model: model, EnabledAt: since, ConfiguredBy: user.ID}
			job := sopDetectionJob{projectID: projectID, setting: config, config: cfg, policy: policy, hasPolicy: true, run: run}
			if err := h.detectSOPRunWithConfig(ctx, settings, runs, accounts, job, evaluate); err != nil {
				log.Printf("SOP policy detection run %s: %v", id, err)
			}
		}
	}
}

func readSOPRun(runs sopDetectionRuns, projectID, id string) (domain.Run, error) {
	scope, found, err := runs.RunAccess(id)
	if err != nil || !found || scope.ID != id || scope.ProjectID != projectID || scope.PersonalWorkspace {
		return domain.Run{}, err
	}
	run, err := runs.ReadSOPDetectionRun(id)
	if err != nil || run.ID != id || run.IsWorkspace() || run.ExecutionContext.IsEvolutionReplay() {
		return domain.Run{}, err
	}
	if stamp := strings.TrimSpace(run.ExecutionContext.ProjectID); stamp != "" && stamp != projectID {
		return domain.Run{}, nil
	}
	// Unstamped historical runs depend on the current linked issue.
	scope, found, err = runs.RunAccess(id)
	if err != nil || !found || scope.ID != id || scope.ProjectID != projectID || scope.PersonalWorkspace {
		return domain.Run{}, err
	}
	return run, nil
}

func (h *evolutionHandlers) sopDetectionActor(accounts accountstore.EvaluationAccounts, projectID string, id int64) (domain.User, error) {
	user, found, err := accounts.ReadRunEvalAccount(id)
	if err != nil {
		return domain.User{}, err
	}
	denied := fmt.Errorf("检测配置账号已失去项目权限")
	if !found || user.ID != id || !h.speakerProjectWriter(projectID, user, id) {
		return domain.User{}, denied
	}
	if h.runHTTP != nil {
		// Workflow policies and findings use the primary evolution store. The
		// selected account must also represent a writer on that live project.
		primaryUser, found, err := h.repo.UsersRepo.Identity(id)
		if err != nil {
			return domain.User{}, err
		}
		if !found || primaryUser.StaffID != user.StaffID || accountstore.CanonicalLogin(primaryUser.LoginName) != accountstore.CanonicalLogin(user.LoginName) {
			return domain.User{}, denied
		}
		_, live, err := h.repo.ProjectsRepo.ReadSOPDetection(projectID)
		if err != nil {
			return domain.User{}, err
		}
		if !live {
			return domain.User{}, denied
		}
		membership, found, err := h.repo.ProjectMembership(projectID)
		if err != nil {
			return domain.User{}, err
		}
		if !found || membership.ID != projectID {
			return domain.User{}, denied
		}
		if h.authRequired() && !h.repo.IsPlatformAdmin(user.LoginName) && !membership.HasWritableMember(id) &&
			(h.fixedExecution || !projectOpen(membership)) {
			return domain.User{}, denied
		}
	}
	return user, nil
}

type sopDetectionJob struct {
	projectID string
	setting   domain.SOPDetectionConfig
	config    domain.SOPDetectionConfig
	policy    domain.EvoSOPPolicy
	hasPolicy bool
	run       domain.Run
}

func (h *evolutionHandlers) detectSOPRun(ctx context.Context, settings projectstore.SOPDetectionSettings, runs sopDetectionRuns, accounts accountstore.EvaluationAccounts, project projectstore.SOPDetectionProject, runID string, evaluate sopTraceEvaluator) error {
	run, err := readSOPRun(runs, project.ID, runID)
	if err != nil || run.ID == "" {
		return err
	}
	job := sopDetectionJob{projectID: project.ID, run: run, setting: project.Config, config: project.Config}
	job.policy, job.hasPolicy = h.repo.EvoSOPPolicyStored(project.ID, run.WorkflowID)
	if job.hasPolicy && strings.TrimSpace(job.policy.Model) != "" {
		job.config.Model = strings.TrimSpace(job.policy.Model)
	}
	return h.detectSOPRunWithConfig(ctx, settings, runs, accounts, job, evaluate)
}

func (h *evolutionHandlers) currentSOPDetection(settings projectstore.SOPDetectionSettings, job sopDetectionJob) (bool, error) {
	config, found, err := settings.ReadSOPDetection(job.projectID)
	if err != nil || !found || config != job.setting {
		return false, err
	}
	policy, found := h.repo.EvoSOPPolicyStored(job.projectID, job.run.WorkflowID)
	if found != job.hasPolicy {
		return false, nil
	}
	return !found || policy.Enabled && !evolution.IsSOPPolicySleeping(policy, time.Now().UTC()) &&
		policy.Model == job.policy.Model && policy.UpdatedBy == job.policy.UpdatedBy, nil
}

func (h *evolutionHandlers) detectSOPRunWithConfig(ctx context.Context, settings projectstore.SOPDetectionSettings, runs sopDetectionRuns, accounts accountstore.EvaluationAccounts, job sopDetectionJob, evaluate sopTraceEvaluator) error {
	projectID, cfg, run := job.projectID, job.config, job.run
	if run.HistoricalGroup() || (run.Status != "succeeded" && run.Status != "failed") || run.CreatedAt.Before(cfg.EnabledAt) {
		return nil
	}
	if current, err := h.currentSOPDetection(settings, job); err != nil || !current {
		return err
	}
	if h.runHTTP != nil {
		if _, err := h.sopDetectionActor(accounts, projectID, cfg.ConfiguredBy); err != nil {
			return err
		}
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	rec := domain.RunEvalRecord{
		ID: domain.SOPDetectionEvalID(run.ID), RunID: run.ID, SOPDetection: true,
		Status: domain.RunEvalRunning, Model: cfg.Model, CreatedBy: cfg.ConfiguredBy, CreatedAt: now,
	}
	claimed, err := runs.ClaimSOPDetection(projectID, rec, now.Add(-sopDetectionLease))
	if err != nil || !claimed {
		return err
	}
	scanCtx, cancel := context.WithTimeout(ctx, sopDetectionTimeout)
	defer cancel()
	rec.Result, err = evaluate(scanCtx, projectID, cfg, run)
	if ctx.Err() != nil {
		// The claim expires so a new instance can resume after shutdown.
		return nil
	}
	rec.FinishedAt = time.Now().UTC()
	rec.Status = domain.RunEvalSucceeded
	rec.Score, rec.Passed = rec.Result.Score, rec.Result.Passed
	if err == nil && !rec.Passed {
		// Publish before settling the claim so interrupted work is retried.
		// A failed publication leaves an expiring claim and can be reconciled.
		if err := h.publishSOPDetection(settings, runs, accounts, job, rec); err != nil {
			return err
		}
	}
	if err != nil {
		rec.Status = domain.RunEvalFailed
		rec.Error = domain.TrimEvoText(err.Error(), 400)
	}
	// A clean or failed result also settles the claim and suppresses another
	// evaluation. Keep a stale claim retryable after a settings or writer change.
	if current, err := h.currentSOPDetection(settings, job); err != nil || !current {
		return err
	}
	if h.runHTTP != nil {
		if _, err := h.sopDetectionActor(accounts, projectID, cfg.ConfiguredBy); err != nil {
			return err
		}
	}
	return runs.FinishSOPDetection(projectID, rec)
}

func (h *evolutionHandlers) evaluateSOPTrace(ctx context.Context, projectID string, cfg domain.SOPDetectionConfig, run domain.Run) (domain.RunEvalResult, error) {
	_, runs, accounts, available := h.sopDetectionStores()
	if !available {
		return domain.RunEvalResult{}, fmt.Errorf("%s", sopDetectionUnavailable)
	}
	user, err := h.sopDetectionActor(accounts, projectID, cfg.ConfiguredBy)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	model, err := resolveFeatureModel(user, cfg.Model)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	tools, err := runs.ReadSOPDetectionTools(projectID, run.ID, 2000)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	evidence := runeval.SOPTraceCandidates(run, tools)
	system, prompt := runeval.SOPTracePrompt(run.Status, evidence)
	raw, _, err := runAssistantCLI(ctx, assistantCLIRequest{
		Prompt: prompt, SystemPrompt: system, Model: model, UserID: user.ID, ReviewOnly: true,
	}, user, func(assistantStreamEvent) {})
	if err != nil {
		return domain.RunEvalResult{}, fmt.Errorf("检测模型调用失败，请检查模型、执行器及账号配置")
	}
	return runeval.ParseSOPTraceResult(raw, evidence)
}

func (h *evolutionHandlers) publishSOPDetection(settings projectstore.SOPDetectionSettings, store sopDetectionRuns, accounts accountstore.EvaluationAccounts, job sopDetectionJob, rec domain.RunEvalRecord) error {
	h.findingsM.Lock()
	defer h.findingsM.Unlock()
	projectID, run := job.projectID, job.run
	if current, err := h.currentSOPDetection(settings, job); err != nil || !current {
		if err != nil {
			return err
		}
		return fmt.Errorf("SOP 检测配置已变化")
	}
	if _, err := h.sopDetectionActor(accounts, projectID, job.config.ConfiguredBy); err != nil {
		return err
	}
	if claimed, err := store.OwnsSOPDetection(projectID, rec); err != nil || !claimed {
		if err != nil {
			return err
		}
		return fmt.Errorf("SOP 检测运行归属或领取状态已变化")
	}
	input, err := h.sopDetectionInput(store, projectID, run)
	if err != nil {
		return err
	}
	input.SOPDetections[run.ID] = rec
	findings := h.repo.EvoFindings(projectID, domain.EvoFindingOpen, domain.EvoFindingProposed)
	queue := h.repo.EvoQueue(projectID)
	for _, finding := range evolution.Diagnose(input) {
		detected := slices.ContainsFunc(finding.Clusters, func(cluster domain.EvoSignalCluster) bool {
			return cluster.Kind == evolution.SignalSOPDetection && slices.ContainsFunc(cluster.Occurrences, func(item domain.EvoClusterOccurrence) bool {
				return item.RunID == run.ID
			})
		})
		if detected {
			if h.runHTTP == nil {
				if _, err := h.saveDiagnosedFinding(finding, findings, queue); err != nil {
					return err
				}
				continue
			}
			user, err := h.sopDetectionActor(accounts, projectID, job.config.ConfiguredBy)
			if err != nil {
				return err
			}
			if claimed, err := store.OwnsSOPDetection(projectID, rec); err != nil || !claimed {
				if err != nil {
					return err
				}
				return fmt.Errorf("SOP 检测运行归属或领取状态已变化")
			}
			finding.SelectedSOPDetection = true
			finding = h.prepareDiagnosedFinding(finding, findings, queue)
			mayManage := !h.authRequired() || h.repo.IsPlatformAdmin(user.LoginName)
			if err := h.repo.PutSelectedSOPFinding(finding, user.ID, mayManage, !h.fixedExecution); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *evolutionHandlers) sopDetectionInput(store sopDetectionRuns, projectID string, run domain.Run) (evolution.DiagnoseInput, error) {
	days := evoDefaultWindowDays
	if h.runHTTP == nil {
		runs, err := h.queryEvolutionWindowRuns(projectID, days, evoMaxDiagnoseRuns)
		if err != nil {
			return evolution.DiagnoseInput{}, err
		}
		if !slices.ContainsFunc(runs, func(item domain.Run) bool { return item.ID == run.ID }) {
			runs = append(runs, run)
		}
		return h.diagnoseInput(projectID, days, runs, h.repo.EvoLevel)
	}
	since := time.Now().UTC().AddDate(0, 0, -days)
	summaries, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: projectID, From: since}, "")
	if err != nil {
		return evolution.DiagnoseInput{}, err
	}
	input := evolution.DiagnoseInput{ProjectID: projectID, WindowDays: days,
		Runs:  []domain.Run{run},
		Level: h.repo.EvoLevel,
		Agent: func(wf domain.WorkflowDefinition, id string) (domain.AgentDefinition, bool) {
			agent, found := h.evolvableAgent(wf, id)
			return agent, found && (agent.ProjectID == "" || agent.ProjectID == projectID || agent.Shared)
		},
		Rule: func(id string) (domain.RuleDefinition, bool) {
			rule, found := h.repo.Rule(id)
			return rule, found && (rule.ProjectID == "" || rule.ProjectID == projectID || rule.Shared)
		},
	}
	for _, summary := range summaries {
		if len(input.Runs) >= evoMaxDiagnoseRuns || summary.ID == run.ID || !domain.TerminalRunStatus(summary.Status) {
			continue
		}
		other, err := readSOPRun(store, projectID, summary.ID)
		if err != nil {
			return evolution.DiagnoseInput{}, err
		}
		if other.ID != "" && domain.TerminalRunStatus(other.Status) {
			input.Runs = append(input.Runs, other)
		}
	}
	// Feedback and pins from the primary store are keyed by run ID and
	// cannot be joined to execution records from another database.
	input.Evals, input.SOPDetections, err = readEvolutionRunEvals(store, input.Runs)
	return input, err
}
