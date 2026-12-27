// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const businessReportRunMaxCandidates = 512

var errBusinessReportRunLimit = apperr.New(apperr.Unavailable, "项目超出单次运行目录核验容量").
	With("code", "business_report_run_catalog_limit")

// BusinessReportRunCatalogSnapshot covers original Run command coordinates in
// one current authorized project. Seals and deletions remain represented.
// ArchivedRuns contains settled roots from the verified cutover import.
// Provider attribution is evaluated separately.
type BusinessReportRunCatalogSnapshot struct {
	ProjectID    string
	Runs         []BusinessReportRunRevision
	ArchivedRuns []BusinessReportRunRevision
}

type BusinessReportRunRevision struct {
	RunID, IssueID, Status, State string
	Version                       int64
}

type BusinessReportRunCatalogRepo struct {
	keyspace string
	scopes   *BusinessReportScopesRepo
	runs     *RunsRepo
	cutover  *cutoverReportRunAuthority
}

func OpenBusinessReportRunCatalogRepo(ctx context.Context, session *gocql.Session, keyspace string) (*BusinessReportRunCatalogRepo, error) {
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || runs.reportRuns == nil {
		return nil, errors.Join(errBusinessReportRunCatalog, err)
	}
	scopes, err := OpenBusinessReportScopesRepo(ctx, session, keyspace)
	if err != nil {
		return nil, errors.Join(errBusinessReportRunCatalog, err)
	}
	cutover, err := cutoverReportAuthority(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	return &BusinessReportRunCatalogRepo{keyspace: keyspace, scopes: scopes, runs: runs, cutover: cutover}, nil
}

type businessReportRunHead struct {
	result    BusinessReportRunRevision
	operation gocql.UUID
}

func (r *BusinessReportRunCatalogRepo) ReadBusinessReportRunCatalog(ctx context.Context, selection string,
	actor projectstore.BusinessReportActor, projectID string,
) (BusinessReportRunCatalogSnapshot, error) {
	var zero BusinessReportRunCatalogSnapshot
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if !validProjectID(projectID) {
		return zero, apperr.New(apperr.Invalid, "项目标识无效")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scope, err := r.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return zero, errBusinessReportDenied
	}
	before, err := r.readProject(ctx, projectID)
	if err != nil {
		return zero, err
	}
	var archived []BusinessReportRunRevision
	if r.cutover != nil {
		original, err := r.cutover.readOriginalRuns(ctx, projectID)
		if err != nil {
			return zero, err
		}
		archived = make([]BusinessReportRunRevision, 0, len(original))
		for _, value := range original {
			run := value.run
			archived = append(archived, BusinessReportRunRevision{
				RunID: run.ID, IssueID: run.ExecutionContext.IssueID, Status: run.Status, State: commandActive, Version: value.version,
			})
		}
	}
	if err := r.revalidateProject(ctx, projectID, before); err != nil {
		return zero, err
	}
	if err := r.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	result := BusinessReportRunCatalogSnapshot{ProjectID: projectID, Runs: make([]BusinessReportRunRevision, 0, len(before)), ArchivedRuns: archived}
	for _, run := range before {
		result.Runs = append(result.Runs, run.result)
	}
	slices.SortFunc(result.Runs, func(a, b BusinessReportRunRevision) int { return cmp.Compare(a.RunID, b.RunID) })
	return result, nil
}

func (r *BusinessReportRunCatalogRepo) readProject(ctx context.Context, projectID string) (map[string]businessReportRunHead, error) {
	var total atomic.Int64
	return r.readProjectWithBudget(ctx, projectID, &total)
}

func (r *BusinessReportRunCatalogRepo) readProjectWithBudget(ctx context.Context, projectID string, total *atomic.Int64) (map[string]businessReportRunHead, error) {
	// The offline import claim precedes every staging write and remains in
	// the keyspace across reverse and restore. Those historical publishers
	// do not contribute to this native census, even after recommissioning.
	if err := r.checkProjectRunAuthority(ctx, projectID); err != nil {
		return nil, errors.Join(errBusinessReportRunCatalog, err)
	}
	reserve := func(count int64) error {
		if count > businessReportRunMaxCandidates || total.Add(count) > businessReportRunMaxCandidates {
			return errBusinessReportRunLimit
		}
		return nil
	}
	result := make(map[string]businessReportRunHead)
	var mu sync.Mutex
	group, groupCtx := errgroup.WithContext(ctx)
	for bucket := range businessReportRunBuckets {
		group.Go(func() error {
			var addresses []string
			if err := r.runs.reportRuns.bucket(projectID, bucket).walkWithBudget(groupCtx, reserve, func(address string) {
				addresses = append(addresses, address)
			}); err != nil {
				return err
			}
			for _, address := range addresses {
				head, err := r.readCommand(groupCtx, projectID, address)
				if err != nil {
					return err
				}
				mu.Lock()
				result[address] = head
				mu.Unlock()
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, errors.Join(errBusinessReportRunCatalog, err)
	}
	return result, nil
}

func (r *BusinessReportRunCatalogRepo) checkProjectRunAuthority(ctx context.Context, projectID string) error {
	if r.cutover != nil {
		return r.cutover.checkProject(ctx, projectID)
	}
	return RequireMySQLScyllaRuntimeAllowed(ctx, r.runs.session, r.keyspace)
}

func (r *BusinessReportRunCatalogRepo) readCommand(ctx context.Context, projectID, address string) (businessReportRunHead, error) {
	var zero businessReportRunHead
	command, err := r.runs.readBusinessReportCommandHeader(ctx, address)
	if err != nil || command.projectID != projectID || command.mySQLOrigin != nil || r.cutover != nil && r.cutover.containsImported(projectID, address) {
		return zero, errors.Join(errBusinessReportRunCatalog, err)
	}
	if command.state == commandActive {
		if err := r.runs.requireIssueDispatchPublication(ctx, command.run); err != nil {
			return zero, errors.Join(errBusinessReportRunCatalog, err)
		}
	}
	return businessReportRunHead{operation: command.operation, result: BusinessReportRunRevision{
		RunID: runIDPrefix + address, IssueID: command.run.ExecutionContext.IssueID, Status: command.run.Status, State: command.state,
		Version: command.version,
	}}, nil
}

// A family keeps the original command as an immutable dispatch coordinate.
// Read the current root through its verified handoff, without treating child
// Runs or retry attempts as additional dispatch coordinates in the census.
func (r *RunsRepo) readBusinessReportCommandHeader(ctx context.Context, address string) (runCommand, error) {
	command, err := r.readCommandHeader(ctx, address)
	if !r.familyHandoff || !errors.Is(err, ErrRunFamilyOwnsExecution) {
		return command, err
	}
	source, handoff, err := r.readRunFamilyHandoff(ctx, runIDPrefix+address)
	if err != nil {
		return runCommand{}, err
	}
	run, err := r.readPublicFamilyRoot(ctx, source, handoff)
	if err != nil {
		return runCommand{}, err
	}
	if run.ExecutionContext.ProjectID != source.project || !validFamilyRoot(run) {
		return runCommand{}, ErrRunFamilyHandoffConflict
	}
	return runCommand{address: address, projectID: source.project, key: source.key, fingerprint: source.fingerprint,
		state: commandFamily, version: int64(run.Revision), operation: handoff.Handle.Operation, run: projectRunHeader(run)}, nil
}

func (r *BusinessReportRunCatalogRepo) revalidateProject(ctx context.Context, projectID string, before map[string]businessReportRunHead) error {
	after, err := r.readProject(ctx, projectID)
	if err != nil || !maps.Equal(before, after) {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	if err := r.checkProjectRunAuthority(ctx, projectID); err != nil {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	return nil
}
