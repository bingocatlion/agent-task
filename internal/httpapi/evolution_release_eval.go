package httpapi

import (
	"net/http"
	"reflect"

	"agentflow/internal/domain"
	"agentflow/internal/evolution"
	"agentflow/internal/runstore"
)

type evoReleaseEvalDimension struct {
	Name   string `json:"name"`
	Weight int    `json:"weight"`
	Before int    `json:"before"`
	After  int    `json:"after"`
}

type evoReleaseEvalScores struct {
	Before     int                       `json:"before"`
	After      int                       `json:"after"`
	Threshold  int                       `json:"threshold"`
	Model      string                    `json:"model"`
	Dimensions []evoReleaseEvalDimension `json:"dimensions"`
}

type evoReleaseEvaluation struct {
	ReplayID    string                `json:"replayId"`
	SourceRunID string                `json:"sourceRunId"`
	ReplayRunID string                `json:"replayRunId"`
	Scores      *evoReleaseEvalScores `json:"scores,omitempty"`
}

type evoProposalDetailResponse struct {
	domain.EvoProposal
	ReleaseEvaluation *evoReleaseEvaluation `json:"releaseEvaluation,omitempty"`
}

// Use one paired replay so the score change describes the same input and
// does not combine unrelated models or evaluation policies.
func (h *evolutionHandlers) releaseEvaluation(p domain.EvoProposal) *evoReleaseEvaluation {
	var first *evoReleaseEvaluation
	evals := h.runEvaluations()
	if h.runHTTP != nil {
		evals, _ = h.runHTTP.(runstore.Evaluations)
	}
	for _, r := range p.Replays {
		if r.FinishedAt.IsZero() || r.Outcome == "" || r.Outcome == domain.EvoOutcomeBlocked || r.SourceRunID == "" || r.RunID == "" {
			continue
		}
		source, sourceStatus := h.readEvolutionRun(r.SourceRunID, p.ProjectID)
		replay, replayStatus := h.readEvolutionRun(r.RunID, p.ProjectID)
		if sourceStatus != http.StatusOK || replayStatus != http.StatusOK ||
			!replay.ExecutionContext.IsEvolutionReplay() || replay.ExecutionContext.EvolutionReplayID != r.ID ||
			!domain.TerminalRunStatus(source.Status) || !domain.TerminalRunStatus(replay.Status) ||
			evolution.RunScore(source) != r.SourceScore || evolution.RunScore(replay) != r.Score ||
			!evoRunSettledBy(source, r.StartedAt) || !evoRunSettledBy(replay, r.FinishedAt) {
			continue
		}
		pair := &evoReleaseEvaluation{ReplayID: r.ID, SourceRunID: source.ID, ReplayRunID: replay.ID}
		if first == nil {
			first = pair
		}
		if evals == nil {
			continue
		}
		before, beforeOK := evals.LatestRunEval(source.ID)
		after, afterOK := evals.LatestRunEval(replay.ID)
		if !beforeOK || !afterOK || !evoRunSettledBy(source, before.CreatedAt) || !evoRunSettledBy(replay, after.CreatedAt) {
			continue
		}
		if pair.Scores = evoComparableRunEvalScores(before, after); pair.Scores != nil {
			return pair
		}
	}
	return first
}

func evoComparableRunEvalScores(before, after domain.RunEvalRecord) *evoReleaseEvalScores {
	if before.Status != domain.RunEvalSucceeded || after.Status != domain.RunEvalSucceeded ||
		before.Model == "" || before.Model != after.Model || before.Policy.IsZero() || after.Policy.IsZero() {
		return nil
	}
	policy := domain.EffectiveRunEvalPolicy(before.Policy)
	if !reflect.DeepEqual(policy, domain.EffectiveRunEvalPolicy(after.Policy)) {
		return nil
	}
	for _, evaluation := range []domain.RunEvalRecord{before, after} {
		score, _, err := domain.ScoreRunEvalDimensions(policy, evaluation.Result.Dimensions)
		if err != nil || score != evaluation.Score {
			return nil
		}
	}
	out := &evoReleaseEvalScores{Before: before.Score, After: after.Score, Threshold: policy.Threshold, Model: before.Model}
	for _, dim := range policy.Dimensions {
		out.Dimensions = append(out.Dimensions, evoReleaseEvalDimension{
			Name: dim.Name, Weight: max(1, dim.Weight), Before: before.Result.Dimensions[dim.ID], After: after.Result.Dimensions[dim.ID],
		})
	}
	return out
}
