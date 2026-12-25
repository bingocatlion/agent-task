// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"
)

type cutoverInsightArchive struct {
	records    map[string]insightstore.Execution
	executions map[string]string
}

// A record ID and external execution ID each belong to their source. A new
// source can use the same external ID independently. An overlap within one
// source must preserve both identities and the exact report facts.
func (a cutoverInsightArchive) overlap(row insightstore.Execution) (bool, error) {
	if len(a.records) == 0 {
		return false, nil
	}
	record, found := a.records[row.ID]
	recordID, knownExecution := a.executions[insightHistoricalExecutionID(row.SourceID, row.Value.ExternalExecutionID)]
	if !found && !knownExecution {
		return false, nil
	}
	if !found || !knownExecution || recordID != row.ID || record.SourceID != row.SourceID || record.ProjectID != row.ProjectID ||
		record.Value.ID != row.Value.ID || record.Value.ExternalExecutionID != row.Value.ExternalExecutionID {
		return false, errBusinessInsightUnavailable
	}
	oldFacts, err := executionstorage.FrozenInsightReplayFactsDigest(record)
	if err != nil {
		return false, errors.Join(errBusinessInsightUnavailable, err)
	}
	facts, err := executionstorage.FrozenInsightReplayFactsDigest(row)
	if err != nil || facts != oldFacts {
		return false, errors.Join(errBusinessInsightUnavailable, err)
	}
	return true, nil
}

func (r *BusinessInsightEvidenceRepo) readCutoverInsightHistory(ctx context.Context,
	projects []businessInsightProjectRead,
) (executionstorage.MySQLMongoProjectHistory, error) {
	var zero executionstorage.MySQLMongoProjectHistory
	if r.cutover == nil {
		return zero, nil
	}
	if err := r.cutover.target.checkCutoverDecisionJournal(ctx, r.cutover.decision); err != nil {
		return zero, errors.Join(errBusinessInsightUnavailable, err)
	}
	for _, project := range projects {
		if project.id == r.cutover.handoff.Stage.ProjectID {
			archive, err := r.cutover.readProjectArchive(ctx, project.id)
			if err != nil {
				return zero, errors.Join(errBusinessInsightUnavailable, err)
			}
			return archive.history, nil
		}
	}
	return zero, nil
}

func (r *BusinessInsightEvidenceRepo) readCutoverInsightArchive(ctx context.Context,
	projects []businessInsightProjectRead,
) (cutoverInsightArchive, error) {
	var zero cutoverInsightArchive
	history, err := r.readCutoverInsightHistory(ctx, projects)
	if err != nil || len(history.Insight) == 0 {
		return zero, err
	}
	// readProjectArchive has already enforced the original proof row and byte limits.
	archive := cutoverInsightArchive{
		records:    make(map[string]insightstore.Execution, len(history.Insight)),
		executions: make(map[string]string, len(history.Insight)),
	}
	for _, entry := range history.Insight {
		row := entry.Observation
		if row.ProjectID != history.ProjectID || !validInsightTime(row.Value.FinishedAt) ||
			row.ID != insightHistoricalExecutionID(row.SourceID, row.Value.ID) ||
			entry.ExecutionKey != insightHistoricalExecutionID(row.SourceID, row.Value.ExternalExecutionID) {
			return zero, errBusinessInsightUnavailable
		}
		if archive.records[row.ID].ID != "" || archive.executions[entry.ExecutionKey] != "" {
			return zero, errBusinessInsightUnavailable
		}
		archive.records[row.ID], archive.executions[entry.ExecutionKey] = row, row.ID
	}
	return archive, nil
}
