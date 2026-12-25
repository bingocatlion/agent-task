// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"

	"agentflow/internal/domain"
)

type evolutionRunEvaluationReader interface {
	ReadLatestRunEval(runID string) (domain.RunEvalRecord, bool, error)
	ReadSOPDetectionEvaluations(runIDs []string) (map[string]domain.RunEvalRecord, error)
}

var errEvolutionRunEvidenceUnavailable = HTTPError{
	Status: http.StatusServiceUnavailable, Message: "运行评测证据暂不可用",
}

func (h *evolutionHandlers) loadSOPRunEvals(runs []domain.Run) (map[string]domain.RunEvalRecord, map[string]domain.RunEvalRecord, error) {
	if len(runs) == 0 {
		return map[string]domain.RunEvalRecord{}, map[string]domain.RunEvalRecord{}, nil
	}
	selected := any(h.runEvaluations())
	if h.runHTTP != nil {
		selected = h.runHTTP
	}
	reader, ok := selected.(evolutionRunEvaluationReader)
	if !ok {
		return nil, nil, errEvolutionRunEvidenceUnavailable
	}
	return readEvolutionRunEvals(reader, runs)
}

func readEvolutionRunEvals(reader evolutionRunEvaluationReader, runs []domain.Run) (map[string]domain.RunEvalRecord, map[string]domain.RunEvalRecord, error) {
	evals := make(map[string]domain.RunEvalRecord, len(runs))
	ids := make([]string, 0, len(runs))
	known := make(map[string]bool, len(runs))
	for _, run := range runs {
		if known[run.ID] {
			continue
		}
		known[run.ID] = true
		ids = append(ids, run.ID)
		record, found, err := reader.ReadLatestRunEval(run.ID)
		if err != nil || found && record.RunID != run.ID {
			return nil, nil, errEvolutionRunEvidenceUnavailable
		}
		if found && record.Status == domain.RunEvalSucceeded {
			evals[run.ID] = record
		}
	}
	detections, err := reader.ReadSOPDetectionEvaluations(ids)
	if err != nil {
		return nil, nil, errEvolutionRunEvidenceUnavailable
	}
	for id, record := range detections {
		if !known[id] || record.RunID != id || record.Status != domain.RunEvalSucceeded {
			return nil, nil, errEvolutionRunEvidenceUnavailable
		}
	}
	if detections == nil {
		detections = map[string]domain.RunEvalRecord{}
	}
	return evals, detections, nil
}
