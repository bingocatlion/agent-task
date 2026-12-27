package httpapi

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/evolution"
)

// Trials and post-release watches.
//
// A proposal that passed replay can start a trial: a share of new business
// runs that use the asset start with the candidate (canary arm), the rest
// keep the live body (control arm). The engine assigns the arm at run start
// and freezes it in the run's asset pins, so the sweeper splits runs by pin
// hash and compares how the asset's nodes ended in each arm. A released
// version is then watched against the version it replaced; a degradation is
// flagged (L2) or rolled back (L3).

const evoTrialSweepInterval = 2 * time.Minute

// startCanary moves a passed proposal into a trial. The catalog asset is not
// touched; release happens on promotion.
func (h *evolutionHandlers) startCanary(p domain.EvoProposal, asset evoAsset, userID int64, percent, minRuns int, note string, auto bool) (domain.EvoProposal, error) {
	if err := privateEvolutionAsset(asset, p.ProjectID); err != nil {
		return p, err
	}
	if auto && !h.autoEvolution(asset) {
		return p, evoConflict("自动进化尚未启用，请使用人工确认的 L2 流程")
	}
	if p.Status != domain.EvoProposalPending || !p.Summary.Passed {
		return p, evoConflict("只有回放通过、等待确认的提案可以开始试用")
	}
	if strings.TrimSpace(p.CandidateContent) == "" {
		return p, evoConflict("提案没有候选正文")
	}
	if domain.ContentHash(asset.Content) != p.BaseHash {
		return p, evoConflict("资产在提案生成后被修改过，请打回后重新生成")
	}
	percent, minRuns = evolution.ClampCanary(percent, minRuns)
	now := time.Now().UTC()
	p.Status = domain.EvoProposalCanary
	p.Canary = &domain.EvoCanary{Percent: percent, MinRuns: minRuns, Status: domain.EvoCanaryRunning, Auto: auto, StartedBy: userID, StartedAt: now,
		Verdict: "试用中，每组需要 " + strconv.Itoa(minRuns) + " 次运行"}
	if note = strings.TrimSpace(note); note != "" {
		p.DecisionNote = note
	}
	if err := h.repo.PutEvoProposal(p); err != nil {
		return p, err
	}
	stored, _ := h.repo.EvoProposal(p.ID)
	return stored, nil
}

// maybeSweepTrials runs the trial / watch sweep at most every
// evoTrialSweepInterval; it loads run states, so it is slower than replays.
func (h *evolutionHandlers) maybeSweepTrials(now time.Time) {
	h.trialM.Lock()
	due := now.Sub(h.trialAt) >= evoTrialSweepInterval
	if due {
		h.trialAt = now
	}
	h.trialM.Unlock()
	if due {
		h.sweepTrials(now)
	}
}

func (h *evolutionHandlers) sweepTrials(now time.Time) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("evolution trial sweep panic: %v", r)
		}
	}()
	for _, p := range h.repo.EvoProposals("", 100, domain.EvoProposalCanary) {
		h.sweepCanary(p, now)
	}
	for _, p := range h.repo.EvoProposals("", 200, domain.EvoProposalReleased) {
		if p.Watch.Active() {
			h.sweepWatch(p, now)
		}
	}
}

// trialSample rechecks the selected scope and current availability even for
// terminal runs. A remembered score cannot establish current evidence.
func (h *evolutionHandlers) trialSample(projectID, runID string, asset evoAsset) (evoTrialRunSample, bool, error) {
	run, status := h.readEvolutionRun(runID, projectID)
	if status == http.StatusServiceUnavailable {
		return evoTrialRunSample{}, false, errEvolutionRunStorageUnavailable
	}
	if status != http.StatusOK || run.ExecutionContext.IsEvolutionReplay() {
		return evoTrialRunSample{}, false, nil
	}
	score, ok := evolution.AssetRunScore(run, h.evolutionAssetNodes(run, projectID, asset.Kind, asset.ID))
	out := evoTrialRunSample{
		score:  score,
		tokens: evolution.RunTokens(run),
		tools:  evolution.RunToolCalls(run),
		durMs:  evolution.RunDurationMs(run),
	}
	return out, ok, nil
}

// The engine records pins in the proposal and asset store even when it
// writes Run snapshots through a selected execution backend.
func (h *evolutionHandlers) readEvolutionAssetPins(kind, id string, since, until time.Time, limit int) ([]domain.RunAssetPin, error) {
	pins, err := h.repo.ReadAssetPinsBetween(kind, id, since, until, limit)
	if err != nil {
		return nil, errEvolutionRunStorageUnavailable
	}
	return pins, nil
}

func (h *evolutionHandlers) trialProjectAvailable(projectID string) bool {
	if h.runHTTP == nil && h.projectSettings == nil {
		return true
	}
	if h.runHTTP == nil || h.projectSettings == nil {
		return false
	}
	p, found := h.projectSettings.Project(projectID)
	return found && p.ID == projectID && p.ArchivedAt == nil
}

// armStats scores the pinned runs whose start body has the given hash and
// aggregates their average token, tool-call, and duration metrics.
func (h *evolutionHandlers) armStats(projectID string, pins []domain.RunAssetPin, hash string, asset evoAsset, limit int) (domain.EvoArmStats, error) {
	stats := domain.EvoArmStats{}
	var acc evolution.ArmMetricAcc
	for _, pin := range pins {
		if pin.Hash != hash {
			continue
		}
		if limit > 0 && stats.Runs >= limit {
			break
		}
		sample, ok, err := h.trialSample(projectID, pin.RunID, asset)
		if err != nil {
			return domain.EvoArmStats{}, err
		}
		if ok {
			evolution.AddScore(&stats, sample.score)
			acc.Add(sample.tokens, sample.tools, sample.durMs)
		}
	}
	acc.Apply(&stats)
	return stats, nil
}

func (h *evolutionHandlers) endCanary(p domain.EvoProposal, now time.Time, canaryStatus, verdict string) {
	p.Canary.Status = canaryStatus
	p.Canary.Verdict = verdict
	p.Canary.EndedAt = now
	p.Canary.CheckedAt = now
	p.Status = domain.EvoProposalFailed
	p.Error = verdict
	if err := h.repo.PutEvoProposal(p); err != nil {
		log.Printf("evolution trial %s persist: %v", p.ID, err)
		return
	}
	if canaryStatus == domain.EvoCanaryFailed {
		h.recordSOPProposalOutcome(p, false, verdict, now)
	}
}

func (h *evolutionHandlers) judgeCanaryEvidence(p domain.EvoProposal, asset evoAsset) (domain.EvoCanary, error) {
	result := *p.Canary
	pins, err := h.readEvolutionAssetPins(asset.Kind, asset.ID, result.StartedAt, time.Time{}, evolution.TrialRunScanLimit)
	if err != nil {
		return domain.EvoCanary{}, err
	}
	result.Canary, err = h.armStats(p.ProjectID, pins, domain.ContentHash(p.CandidateContent), asset, 0)
	if err != nil {
		return domain.EvoCanary{}, err
	}
	result.Control, err = h.armStats(p.ProjectID, pins, p.BaseHash, asset, 0)
	if err != nil {
		return domain.EvoCanary{}, err
	}
	result.ProbWorse = evolution.ProbWorse(result.Canary, result.Control)
	result.Status, result.Verdict = evolution.JudgeCanaryWithPreferences(result, h.proposalPreferences(p))
	return result, nil
}

func (h *evolutionHandlers) sweepCanary(p domain.EvoProposal, now time.Time) domain.EvoProposal {
	if p.Canary == nil || !p.TrialActive() || !h.trialProjectAvailable(p.ProjectID) {
		return p
	}
	asset, ok := h.loadAsset(p.AssetKind, p.AssetID)
	if !ok {
		h.endCanary(p, now, domain.EvoCanaryAborted, "资产已删除，试用已终止")
		return p
	}
	if privateEvolutionAsset(asset, p.ProjectID) != nil || domain.ContentHash(asset.Content) != p.BaseHash {
		h.endCanary(p, now, domain.EvoCanaryAborted, "试用期间资产在进化流程外被修改，试用已终止，请重新生成提案")
		return p
	}
	after, err := h.judgeCanaryEvidence(p, asset)
	if err != nil {
		log.Printf("evolution trial %s evidence: %v", p.ID, err)
		return p
	}
	before := *p.Canary
	p.Canary = &after
	if after.Status == domain.EvoCanaryFailed {
		h.endCanary(p, now, domain.EvoCanaryFailed, after.Verdict)
		return p
	}
	if after != before {
		p.Canary.CheckedAt = now
		if err := h.repo.PutEvoProposal(p); err != nil {
			log.Printf("evolution trial %s persist: %v", p.ID, err)
			return p
		}
		stored, found := h.repo.EvoProposal(p.ID)
		if !found {
			return p
		}
		if !stored.TrialActive() {
			return stored
		}
		p = stored
	}
	if after.Status == domain.EvoCanaryPassed && p.Canary.Status == domain.EvoCanaryPassed && h.autoEvolution(asset) {
		if allowed, reason := h.proposalAllowsAutoRelease(p); !allowed {
			if p.AutoReleaseBlocked != reason {
				p.AutoReleaseBlocked = reason
				_ = h.repo.PutEvoProposal(p)
			}
			return p
		}
		released, err := h.releaseProposal(p, asset, 0, "L3 自动全量："+after.Verdict, false)
		if err != nil {
			log.Printf("evolution trial %s auto release: %v", p.ID, err)
			return p
		}
		return released
	}
	return p
}

func (h *evolutionHandlers) readWatchEvidence(projectID string, watch domain.EvoWatch, asset evoAsset) (domain.EvoWatch, error) {
	// Old mixed-store watches may have persisted a baseline from primary Run
	// shadows. Requalify it from selected evidence before judging this watch.
	if !watch.BaselineReady || h.runHTTP != nil {
		since := watch.StartedAt.AddDate(0, 0, -evolution.WatchBaselineDays)
		pins, err := h.readEvolutionAssetPins(asset.Kind, asset.ID, since, watch.StartedAt, evolution.TrialRunScanLimit)
		if err != nil {
			return domain.EvoWatch{}, err
		}
		watch.Baseline, err = h.armStats(projectID, pins, watch.PrevHash, asset, evolution.WatchBaselineRuns)
		if err != nil {
			return domain.EvoWatch{}, err
		}
		watch.BaselineReady = true
	}
	pins, err := h.readEvolutionAssetPins(asset.Kind, asset.ID, watch.StartedAt, time.Time{}, evolution.TrialRunScanLimit)
	if err != nil {
		return domain.EvoWatch{}, err
	}
	watch.Current, err = h.armStats(projectID, pins, watch.Hash, asset, 0)
	if err != nil {
		return domain.EvoWatch{}, err
	}
	watch.ProbWorse = evolution.ProbWorse(watch.Current, watch.Baseline)
	return watch, nil
}

func (h *evolutionHandlers) sweepWatch(p domain.EvoProposal, now time.Time) domain.EvoProposal {
	w := p.Watch
	if !w.Active() || !h.trialProjectAvailable(p.ProjectID) {
		return p
	}
	save := func() bool {
		if err := h.repo.PutEvoProposal(p); err != nil {
			log.Printf("evolution watch %s persist: %v", p.ID, err)
			return false
		}
		stored, found := h.repo.EvoProposal(p.ID)
		if !found {
			return false
		}
		p, w = stored, stored.Watch
		return w != nil
	}
	asset, ok := h.loadAsset(p.AssetKind, p.AssetID)
	if !ok || privateEvolutionAsset(asset, p.ProjectID) != nil || domain.ContentHash(asset.Content) != w.Hash {
		w.Status, w.Verdict, w.EndedAt, w.CheckedAt = domain.EvoWatchEnded, "资产已被修改、回滚或删除，停止观察", now, now
		save()
		return p
	}
	before := *w
	evidence, err := h.readWatchEvidence(p.ProjectID, before, asset)
	if err != nil {
		log.Printf("evolution watch %s evidence: %v", p.ID, err)
		return p
	}
	healthyRuns, err := h.proposalSOPWatchHealthyRuns(p)
	if err != nil {
		log.Printf("evolution watch %s workflow: %v", p.ID, err)
		return p
	}
	*w = evidence
	status, verdict := evolution.JudgeWatchWithHealthyRuns(*w, now.Sub(w.StartedAt), healthyRuns)
	w.Status, w.Verdict = status, verdict
	if status == domain.EvoWatchHealthy || status == domain.EvoWatchEnded {
		w.EndedAt = now
	}
	after := *w
	after.CheckedAt = before.CheckedAt
	if after != before {
		w.CheckedAt = now
		if !save() {
			stored, _ := h.repo.EvoProposal(p.ID)
			return stored
		}
	}
	if status != domain.EvoWatchDegraded || w.Status != domain.EvoWatchDegraded || !h.autoEvolution(asset) {
		return p
	}
	target, found := h.repo.AssetVersion(asset.Kind, asset.ID, w.PrevVersion)
	if !found {
		return p
	}
	if open, exists := h.repo.OpenEvoProposalForAsset(asset.Kind, asset.ID); exists {
		log.Printf("evolution watch %s: auto rollback skipped, proposal %s is open", p.ID, open.ID)
		return p
	}
	if _, err := h.rollbackTo(asset, target, 0, "L3 自动回滚："+verdict); err != nil {
		log.Printf("evolution watch %s auto rollback: %v", p.ID, err)
		return p
	}
	stored, _ := h.repo.EvoProposal(p.ID)
	return stored
}

// proposalSOPWatchHealthyRuns aligns post-release watch completion with the
// governing SOP's batchSize so completing one full SOP batch without degradation
// settles the watch and unlocks the next optimization round immediately.
func (h *evolutionHandlers) proposalSOPWatchHealthyRuns(p domain.EvoProposal) (int, error) {
	if strings.TrimSpace(p.ProjectID) == "" {
		return 0, nil
	}
	readWorkflow := func(wfID string) (domain.WorkflowDefinition, bool, error) {
		return h.resolveSOPWorkflow(context.Background(), p.ProjectID, wfID, []domain.Run{})
	}
	checkWF := func(wfID string) (int, error) {
		wfID = strings.TrimSpace(wfID)
		if wfID == "" {
			return 0, nil
		}
		if pol, stored := h.repo.EvoSOPPolicyStored(p.ProjectID, wfID); stored && pol.Enabled {
			_, found, err := readWorkflow(wfID)
			if err != nil || !found {
				return 0, err
			}
			return evolution.NormalizeSOPBatchSize(pol.BatchSize), nil
		}
		return 0, nil
	}
	if n, err := checkWF(p.WorkflowID); err != nil || n > 0 {
		return n, err
	}
	if strings.TrimSpace(p.FindingID) != "" {
		if f, ok := h.repo.EvoFinding(p.FindingID); ok && f.ProjectID == p.ProjectID {
			for _, wfID := range f.WorkflowIDs {
				if n, err := checkWF(wfID); err != nil || n > 0 {
					return n, err
				}
			}
		}
	}
	// Fallback for legacy released proposals created before WorkflowID was stamped:
	// match any enabled SOP policy in the same project whose workflow uses this asset.
	policies := h.repo.EvoSOPPolicies(p.ProjectID)
	minBatch := 0
	for wfID, pol := range policies {
		if !pol.Enabled {
			continue
		}
		wf, ok, err := readWorkflow(wfID)
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		uses := false
		for _, node := range wf.Nodes {
			if p.AssetKind == domain.EvoAssetAgent && node.AgentID == p.AssetID {
				uses = true
				break
			}
			if p.AssetKind == domain.EvoAssetRule && node.AgentID != "" {
				if ag, found := h.repo.Agent(node.AgentID); found {
					for _, rid := range ag.Rules {
						if rid == p.AssetID {
							uses = true
							break
						}
					}
				}
			}
			if uses {
				break
			}
		}
		if uses {
			b := evolution.NormalizeSOPBatchSize(pol.BatchSize)
			if minBatch == 0 || b < minBatch {
				minBatch = b
			}
		}
	}
	return minBatch, nil
}

// rollbackTo writes a stored version back into the live asset, appends a
// rollback version and closes released proposals (and their watches) newer
// than the target.
func (h *evolutionHandlers) rollbackTo(asset evoAsset, target domain.AssetVersion, userID int64, note string) (domain.AssetVersion, error) {
	if note = strings.TrimSpace(note); note == "" {
		note = "回滚到 v" + strconv.Itoa(target.Version)
	}
	return h.repo.RollbackEvoAsset(asset.Kind, asset.ID, domain.ContentHash(asset.Content), target.Version, userID, note)
}
