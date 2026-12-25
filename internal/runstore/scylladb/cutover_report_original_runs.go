// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"
)

type cutoverReportOriginalRun struct {
	run     domain.Run
	version int64
}

// Read original roots from exactly the published batch. Header and graph bytes
// come from the authenticated v26 snapshot and are compared with current CQL.
// Sealed and deleted dispatch markers are proved separately by checkProject.
func (r *cutoverReportRunAuthority) readOriginalRuns(ctx context.Context, projectID string) ([]cutoverReportOriginalRun, error) {
	archive, err := r.readProjectArchive(ctx, projectID)
	if err != nil || archive.history.ProjectID == "" {
		return nil, err
	}
	return r.readArchivedRoots(ctx, projectID, archive)
}

func (r *cutoverReportRunAuthority) readArchivedRoots(ctx context.Context, projectID string, archive cutoverReportProjectArchive,
) ([]cutoverReportOriginalRun, error) {
	partition := r.imports[projectID]
	batch := archive.stage.batchUUID()
	result := make([]cutoverReportOriginalRun, 0, archive.stage.Counts.RootRuns)
	seen := make(map[string]bool, archive.stage.Counts.RootRuns)
	for address, original := range partition {
		if original.state != commandActive {
			continue
		}
		if original.origin.BatchID != batch || original.origin.SourceSHA256 != archive.history.SourceSHA256 || seen[original.origin.OriginalRunID] {
			return nil, errBusinessReportRunCatalog
		}
		command, err := r.target.runs.readCommandHeader(ctx, address)
		if err != nil {
			return nil, errors.Join(errBusinessReportRunCatalog, err)
		}
		native, err := partition.includeNative(ctx, r.target.runs, command)
		if err != nil || native {
			return nil, errors.Join(errBusinessReportRunCatalog, err)
		}
		graph, header, err := r.target.readGraphBytes(ctx, address)
		if err != nil || artifactDigest(graph) != original.graphDigest || artifactDigest(header) != original.headerDigest {
			return nil, errors.Join(errBusinessReportRunCatalog, err)
		}
		var run domain.Run
		if err := decodeRunGraph(graph, &run); err != nil || run.ID != original.origin.OriginalRunID || run.ExecutionContext.RunID != run.ID ||
			run.ExecutionContext.ProjectID != projectID || run.ExecutionContext.ParentRunID != "" ||
			run.Status != command.run.Status || !domain.TerminalRunStatus(run.Status) {
			return nil, errors.Join(errBusinessReportRunCatalog, err)
		}
		run.Generation = command.run.Generation
		seen[run.ID] = true
		result = append(result, cutoverReportOriginalRun{run: run, version: command.version})
	}
	if len(result) != archive.stage.Counts.RootRuns {
		return nil, errBusinessReportRunCatalog
	}
	slices.SortFunc(result, func(a, b cutoverReportOriginalRun) int { return cmp.Compare(a.run.ID, b.run.ID) })
	return result, nil
}
