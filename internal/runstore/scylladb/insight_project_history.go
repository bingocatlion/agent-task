// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"
)

const insightProjectHistoryMaxSources = 128

var errInsightProjectHistoryUnavailable = apperr.New(apperr.Unavailable, "项目 Insight 历史完整性不可验证").
	With("code", "insight_project_history_unavailable")

// InsightProjectHistoryRepo reads a single authorized project's complete native
// Insight history from the audited source roster.
type InsightProjectHistoryRepo struct {
	history *InsightSourceHistoryRepo
	roster  *insightProjectSourceIndex
}

func NewInsightProjectHistoryRepo(writer *InsightExecutionWriter, scopes *BusinessReportScopesRepo) (*InsightProjectHistoryRepo, error) {
	history, err := NewInsightSourceHistoryRepo(writer, scopes)
	if err != nil {
		return nil, errors.Join(errInsightProjectHistoryUnavailable, err)
	}
	roster := writer.sources.roster
	if roster == nil || roster != writer.sources.projects.insightSources || roster.session != writer.sources.session {
		return nil, errInsightProjectHistoryUnavailable
	}
	return &InsightProjectHistoryRepo{history: history, roster: roster}, nil
}

// ReadInsightProjectHistory collects every roster and source witness before
// reading any observations. It rechecks the source witnesses before re-reading
// the roster and scope so the result describes a common interval. External
// record and execution IDs are scoped to their original source.
func (r *InsightProjectHistoryRepo) ReadInsightProjectHistory(ctx context.Context, selection string,
	actor projectstore.BusinessReportActor, projectID string,
) ([]insightstore.Execution, error) {
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return nil, err
	}
	if !validProjectID(projectID) {
		return nil, apperr.New(apperr.Invalid, "项目标识无效")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scope, err := r.history.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return nil, errBusinessReportDenied
	}

	budget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
	heads, err := r.collectSourceHeads(ctx, projectID, &budget)
	if err != nil {
		return nil, err
	}
	out := make([]insightstore.Execution, 0)
	for _, head := range heads {
		if !head.published {
			continue
		}
		facts, err := r.history.readHistoryRows(ctx, head, &budget)
		if err != nil {
			return nil, errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		out = append(out, facts...)
	}
	if err := r.revalidateSources(ctx, projectID, heads); err != nil {
		return nil, err
	}
	if err := r.history.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *InsightProjectHistoryRepo) readSourceIDs(ctx context.Context, project string) ([]string, error) {
	var ids []string
	var remaining int64 = insightProjectHistoryMaxSources
	reserve := func(count int64) error {
		if count > remaining {
			return errInsightProjectHistoryUnavailable
		}
		remaining -= count
		return nil
	}
	for bucket := range insightProjectSourceBuckets {
		if err := r.roster.bucket(project, bucket).walkWithBudget(ctx, reserve, func(id string) { ids = append(ids, id) }); err != nil {
			return nil, err
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (r *InsightProjectHistoryRepo) collectSourceHeads(ctx context.Context, project string, budget *insightHistoryBudget) ([]insightSourceRecord, error) {
	ids, err := r.readSourceIDs(ctx, project)
	if err != nil {
		return nil, err
	}
	heads := make([]insightSourceRecord, 0, len(ids))
	var rows int64
	for _, id := range ids {
		head, err := r.history.writer.sources.readInsightRosterSource(ctx, project, id)
		if err != nil || len(head.payload) > budget.remainingBytes {
			return nil, errors.Join(errInsightProjectHistoryUnavailable, err)
		}
		budget.remainingBytes -= len(head.payload)
		if head.published {
			if !*head.historyComplete || *head.historyCount > budget.remainingRows-rows {
				return nil, errInsightProjectHistoryUnavailable
			}
			rows += *head.historyCount
		}
		heads = append(heads, head)
	}
	return heads, nil
}

func (r *InsightProjectHistoryRepo) revalidateSources(ctx context.Context, project string, before []insightSourceRecord) error {
	sources := r.history.writer.sources
	for _, prior := range before {
		current, err := sources.readInsightRosterSource(ctx, project, prior.source.ID)
		if err != nil || current.operation != prior.operation || current.published != prior.published ||
			current.hash != prior.hash || !bytes.Equal(current.payload, prior.payload) ||
			!sameInsightWitnessValue(current.source.RevokedAt, prior.source.RevokedAt) ||
			!sameInsightWitnessValue(current.historyComplete, prior.historyComplete) ||
			!sameInsightWitnessValue(current.historyCount, prior.historyCount) {
			return errors.Join(errInsightProjectHistoryUnavailable, err)
		}
	}
	ids, err := r.readSourceIDs(ctx, project)
	if err != nil || !slices.EqualFunc(ids, before, func(id string, head insightSourceRecord) bool { return id == head.source.ID }) {
		return errors.Join(errInsightProjectHistoryUnavailable, err)
	}
	return nil
}

func sameInsightWitnessValue[T comparable](a, b *T) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}
