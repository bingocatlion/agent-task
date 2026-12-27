// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"golang.org/x/sync/errgroup"
)

const runReadParallelism = 8

var _ runstore.AccessReader = (*RunsRepo)(nil)

// encodeRunHeader is shared by the command write and explicit catalog
// backfill. Its scope, revision and status are written with the same LWT as
// the graph. Ephemeral lease fields remain in separate hot columns.
func encodeRunHeader(run domain.Run) ([]byte, error) {
	run = projectRunHeader(run)
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
	if !validDecodedRunHeader(run) {
		return nil, ErrRunGraphUnsupported
	}
	encoded, err := json.Marshal(run)
	if err != nil || len(encoded) > maxRunGraphBytes {
		return nil, ErrRunGraphUnsupported
	}
	return encoded, nil
}

func projectRunHeader(run domain.Run) domain.Run {
	run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts))
	run.Nodes, run.Events, run.Artifacts, run.Logs, run.Telemetry = nil, nil, nil, nil, nil
	run.HumanContext = ""
	if prefix := []rune(run.Input); len(prefix) > 500 {
		clipped := string(prefix[:500])
		if open := strings.LastIndex(clipped, "[[knowledge:"); open >= 0 && !strings.Contains(clipped[open:], "]]") {
			clipped = strings.TrimRight(clipped[:open], " \t")
		}
		run.Input = clipped + "…"
	}
	frozen := run.WorkflowSnapshot
	head := domain.WorkflowDefinition{
		ID: frozen.ID, Name: frozen.Name, ProjectID: frozen.ProjectID, Shared: frozen.Shared, Generic: frozen.Generic,
		Version: frozen.Version, Revision: frozen.Revision, PublishedRevision: frozen.PublishedRevision, Status: frozen.Status,
		SandboxProfileID: frozen.SandboxProfileID, AutoSelectSandbox: frozen.AutoSelectSandbox, CollaborationMode: frozen.CollaborationMode,
		ProjectCredentialIDs: frozen.ProjectCredentialIDs, MetricCategory: frozen.MetricCategory, SOPLane: frozen.SOPLane,
	}
	if frozen.Nodes != nil {
		head.Nodes = make([]domain.WorkflowNode, 0, len(frozen.Nodes))
		for _, node := range frozen.Nodes {
			// Fixed repository checkout checks membership in the frozen
			// graph by node ID, without reading workflow scripts.
			head.Nodes = append(head.Nodes, domain.WorkflowNode{ID: node.ID, Name: node.Name, Type: node.Type})
		}
	}
	run.WorkflowSnapshot = head
	return run
}

func runCreatedAtNS(run domain.Run) (int64, bool) {
	created := run.CreatedAt.UnixNano()
	return created, created > 0 && run.CreatedAt.Equal(time.Unix(0, created))
}

func validDecodedRunHeader(run domain.Run) bool {
	_, dated := runCreatedAtNS(run)
	return dated && !run.UpdatedAt.Before(run.CreatedAt) && run.Kind == "" && run.WorkflowID != "" &&
		run.WorkflowSnapshot.ID == run.WorkflowID && run.ExecutionContext.ResponsibleUserID > 0 &&
		len(run.Nodes) == 0 && len(run.Events) == 0 && len(run.Artifacts) == 0 &&
		len(run.Logs) == 0 && len(run.Telemetry) == 0 && run.HumanContext == ""
}

func (r *RunsRepo) readCommandHeader(ctx context.Context, address string) (runCommand, error) {
	if r.runIndexEnabled() {
		return r.readCommandProjection(ctx, address, "run_header")
	}
	// The pre-v8 catalog can only be inspected using the original graph.
	// A current deployment never falls back if the v8 header is missing.
	row, err := r.readCommand(ctx, address)
	if err == nil && row.state == commandActive {
		row.run = projectRunHeader(row.run)
	}
	return row, err
}

func (r *RunsRepo) readRunHeader(ctx context.Context, id string) (domain.Run, error) {
	if r.familyHandoff && validFamilyChildID(id) {
		run, err := r.loadFamilyChild(ctx, id)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return projectRunHeader(run), err
		}
	}
	projection := "run_header"
	if !r.runIndexEnabled() {
		projection = "run_payload"
	}
	row, err := r.readPublicRunCommand(ctx, id, projection, projection == "run_payload")
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return r.readFamilyRunHeader(ctx, id)
	}
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && row.state != commandActive {
		return domain.Run{}, nil
	}
	if err == nil && projection == "run_payload" {
		row.run = projectRunHeader(row.run)
	}
	return row.run, err
}

func (r *RunsRepo) readFamilyRunHeader(ctx context.Context, id string) (domain.Run, error) {
	run, err := r.loadRun(ctx, id)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return domain.Run{}, nil
	}
	return projectRunHeader(run), err
}

func (r *RunsRepo) RunHeader(id string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	return r.readRunHeader(ctx, id)
}

func (r *RunsRepo) RunWorkflowProjectID(id string) (string, error) {
	run, err := r.RunHeader(id)
	return strings.TrimSpace(run.WorkflowSnapshot.ProjectID), err
}

func (r *RunsRepo) RunAccess(id string) (runstore.Access, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	return r.readRunAccess(ctx, id)
}

func (r *RunsRepo) readRunAccess(ctx context.Context, id string) (runstore.Access, bool, error) {
	run, err := r.readRunHeader(ctx, id)
	if err != nil || run.ID == "" {
		return runstore.Access{}, false, err
	}
	return runstore.Access{ID: run.ID, ProjectID: run.ExecutionContext.ProjectID,
		ResponsibleUserID: run.ExecutionContext.ResponsibleUserID, PersonalWorkspace: run.IsPersonalWorkspace()}, true, nil
}

func (r *RunsRepo) RunAccesses(ids []string) (map[string]runstore.Access, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var unique []string
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if !seen[id] {
			unique = append(unique, id)
			seen[id] = true
		}
	}
	accesses := make([]runstore.Access, len(unique))
	group, reads := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	for i, id := range unique {
		if reads.Err() != nil {
			break
		}
		group.Go(func() error {
			access, found, err := r.readRunAccess(reads, id)
			if found {
				accesses[i] = access
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[string]runstore.Access)
	for _, access := range accesses {
		if access.ID != "" {
			out[access.ID] = access
		}
	}
	return out, nil
}

func (r *RunsRepo) RunProjectIDs(ids []string) (map[string]string, error) {
	accesses, err := r.RunAccesses(ids)
	if err != nil {
		return nil, err
	}
	projects := make(map[string]string, len(accesses))
	for id, access := range accesses {
		projects[id] = access.ProjectID
	}
	return projects, nil
}

func (r *RunsRepo) RunWithNodes(id string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	run, err := r.loadRun(ctx, id)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return domain.Run{}, nil
	}
	if err != nil {
		return domain.Run{}, err
	}
	run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts))
	run.Artifacts, run.Events, run.Logs, run.Telemetry = nil, nil, nil, nil
	return run, nil
}

func (r *RunsRepo) RunView(id string) (domain.Run, bool) {
	run, found, err := r.RunViewContext(context.Background(), id)
	return run, found && err == nil
}

func (r *RunsRepo) RunViewContext(ctx context.Context, id string) (domain.Run, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	run, err := r.loadRun(ctx, id)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return domain.Run{}, false, nil
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts))
	run.Logs, run.Telemetry = nil, nil
	timing := domain.ComputeRunTiming(run, run.Events, time.Now().UTC())
	run.Timing = &timing
	run.Events = runViewEvents(run)
	return run, true, nil
}

func runViewEvents(run domain.Run) []domain.RunEvent {
	if run.WorkflowSnapshot.CollaborationMode == "group" {
		return slices.Clone(run.Events[max(0, len(run.Events)-80):])
	}
	var selected []domain.RunEvent
	if run.WorkflowSnapshot.AutoSelectSandbox {
		for _, event := range run.Events {
			if event.Type == domain.RunEventSandboxSelected {
				selected = append(selected, event)
				break
			}
		}
	}
	if run.FailedBeforeAutoAssignment() {
		for i := len(run.Events) - 1; i >= 0; i-- {
			if run.Events[i].Type == domain.RunEventFailed {
				selected = append(selected, run.Events[i])
				break
			}
		}
	}
	return selected
}
