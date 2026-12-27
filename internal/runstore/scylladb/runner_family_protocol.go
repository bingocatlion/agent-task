// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

var _ runnertaskstore.FamilyRunnerTasks = (*RunnerTasksRepo)(nil)

func (r *RunnerTasksRepo) FamilyTasksEnabled() bool { return r.family != nil }

func (r *RunnerTasksRepo) requireFamilyRunner(ctx context.Context, runner domain.Runner) error {
	if !r.FamilyTasksEnabled() {
		return runnertaskstore.ErrTaskConflict
	}
	current, err := r.registry.CheckRunnerSession(ctx, runner.ID, runner.SessionTokenHash)
	if err != nil {
		return err
	}
	if !current {
		return runnertaskstore.ErrRunnerSessionChanged
	}
	return nil
}

type runnerFamilyStores struct {
	runs      *RunsRepo
	admission *FixedAdmissionQueue
	artifacts *ArtifactsRepo
}

func (r *RunnerTasksRepo) OfferFamilyTask(ctx context.Context, runner domain.Runner, after int64) (runnertaskstore.FamilyOffer, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if after < 0 {
		return runnertaskstore.FamilyOffer{}, 0, runnertaskstore.ErrTaskConflict
	}
	if err := r.requireFamilyRunner(ctx, runner); err != nil {
		return runnertaskstore.FamilyOffer{}, 0, err
	}
	const page = 16
	tickets, next, err := r.family.admission.ListHeld(ctx, runner.ID, after, page)
	if err != nil {
		return runnertaskstore.FamilyOffer{}, 0, err
	}
	for _, ticket := range tickets {
		_, origin, err := r.family.runs.readRunFamilyHandoff(ctx, ticket.RunID)
		if errors.Is(err, runstore.ErrRunDispatchNotFound) {
			continue
		}
		if err != nil {
			return runnertaskstore.FamilyOffer{}, 0, err
		}
		if origin.Slot != ticket {
			return runnertaskstore.FamilyOffer{}, 0, ErrRunFamilyHandoffConflict
		}
		offer, err := r.family.runs.families.findFamilyOffer(ctx, origin.Handle.RunID)
		if err != nil {
			return runnertaskstore.FamilyOffer{}, 0, err
		}
		if offer.TaskID != "" {
			return offer, ticket.Sequence, r.requireFamilyRunner(ctx, runner)
		}
	}
	if next == after {
		next = 0
	}
	return runnertaskstore.FamilyOffer{}, next, nil
}

func (s runFamilyAuthority) findFamilyOffer(ctx context.Context, root string) (runnertaskstore.FamilyOffer, error) {
	head, err := s.readHead(ctx, root)
	if errors.Is(err, gocql.ErrNotFound) {
		// The old command can be frozen before its destination is present.
		return runnertaskstore.FamilyOffer{}, nil
	}
	if err != nil || !head.lease.Until.After(head.now) {
		return runnertaskstore.FamilyOffer{}, err
	}
	q := "SELECT entry_id,payload FROM " + s.table + " WHERE root_id=? AND kind=?"
	iter := s.session.Query(q, root, runFamilyReadyTaskKind).WithContext(ctx).Consistency(gocql.LocalQuorum).PageSize(32).Iter()
	var id string
	var data []byte
	for iter.Scan(&id, &data) {
		var candidate runFamilyTaskCandidate
		if len(data) > runFamilyHandoffLimit || json.Unmarshal(data, &candidate) != nil ||
			candidate.TaskID != id || candidate.Root != root || candidate.Project != head.project || candidate.Runner != head.runner {
			return runnertaskstore.FamilyOffer{}, errors.Join(runnertaskstore.ErrTaskConflict, iter.Close())
		}
		if candidate.Generation != head.lease.Generation {
			continue
		}
		prior, _, err := s.readFamilyTask(ctx, candidate)
		if err != nil {
			return runnertaskstore.FamilyOffer{}, errors.Join(err, iter.Close())
		}
		if prior.runFamilyTaskCandidate != candidate || prior.Claim != (gocql.UUID{}) {
			continue
		}
		task, err := s.familyTaskScope(ctx, head, candidate)
		if errors.Is(err, runnertaskstore.ErrTaskConflict) {
			continue
		}
		if err != nil {
			return runnertaskstore.FamilyOffer{}, errors.Join(err, iter.Close())
		}
		if task.DesiredState == domain.RunnerTaskDesiredCancel {
			return runnertaskstore.FamilyOffer{}, iter.Close()
		}
		return runnertaskstore.FamilyOffer{RootID: root, TaskID: id, Generation: candidate.Generation}, iter.Close()
	}
	return runnertaskstore.FamilyOffer{}, iter.Close()
}

func (r *RunnerTasksRepo) familyAccess(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim,
) (runFamilyTaskAccess, error) {
	if err := r.requireFamilyRunner(ctx, runner); err != nil {
		return runFamilyTaskAccess{}, err
	}
	op, err := gocql.ParseUUID(request.Operation)
	if err != nil || op == (gocql.UUID{}) || !strings.HasPrefix(request.TaskID, domain.RunnerFamilyScriptTaskPrefix) ||
		len(request.TaskID) != len(domain.RunnerFamilyScriptTaskPrefix)+64 || request.Generation <= 0 {
		return runFamilyTaskAccess{}, runnertaskstore.ErrTaskConflict
	}
	_, original, err := r.family.runs.readRunFamilyHandoff(ctx, request.RootID)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return runFamilyTaskAccess{}, runnertaskstore.ErrTaskConflict
	}
	if err != nil {
		return runFamilyTaskAccess{}, err
	}
	if original.Slot.RunnerID != runner.ID {
		return runFamilyTaskAccess{}, runnertaskstore.ErrTaskConflict
	}
	prior, _, err := r.family.runs.families.readFamilyTask(ctx, runFamilyTaskCandidate{Root: request.RootID, TaskID: request.TaskID})
	if err != nil {
		return runFamilyTaskAccess{}, err
	}
	if prior.Generation != request.Generation || prior.Runner != runner.ID {
		return runFamilyTaskAccess{}, runnertaskstore.ErrLeaseLost
	}
	// Use the registered session digest only inside the server. The
	// request operation is public to its Runner and is not authentication.
	identity, err := json.Marshal([4]string{runner.SessionTokenHash, op.String(), request.RootID, request.TaskID})
	if err != nil {
		return runFamilyTaskAccess{}, err
	}
	digest := artifactDigest(identity)
	claim, err := gocql.ParseUUID(digest[:32])
	if err != nil {
		return runFamilyTaskAccess{}, err
	}
	return runFamilyTaskAccess{Candidate: prior.runFamilyTaskCandidate, Runner: runner.ID, Claim: claim}, nil
}

func (r *RunnerTasksRepo) ClaimFamilyTask(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim, ttl time.Duration) (domain.RunnerTask, error) {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	task, err := r.family.runs.families.claimFamilyTask(ctx, access.Candidate, access.Runner, access.Claim, ttl)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	if err := r.requireFamilyRunner(ctx, runner); err != nil {
		return domain.RunnerTask{}, err
	}
	return task, nil
}

func (r *RunnerTasksRepo) StartFamilyTask(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim) error {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return err
	}
	_, err = r.family.runs.families.startFamilyTask(ctx, access)
	return err
}

func (r *RunnerTasksRepo) RenewFamilyTask(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim, previous time.Time, ttl time.Duration) (time.Time, error) {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return time.Time{}, err
	}
	task, err := r.family.runs.families.renewFamilyTask(ctx, access, previous, ttl)
	if err != nil {
		return time.Time{}, err
	}
	return *task.LeaseUntil, nil
}

func (r *RunnerTasksRepo) ControlFamilyTask(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim) (domain.RunnerTask, error) {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	return r.family.runs.families.mutateClaimedFamilyTask(ctx, access, false, func(_ runFamilyHead, _ domain.RunnerTask, prior runFamilyTaskReceipt) (runFamilyTaskReceipt, error) {
		return prior, nil
	})
}

func (r *RunnerTasksRepo) CompleteFamilyTask(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim, outcome domain.RunnerTask) error {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return err
	}
	candidate := access.Candidate
	outcome.ID, outcome.RunnerID, outcome.RunID, outcome.NodeID, outcome.Attempt =
		candidate.TaskID, runner.ID, candidate.Node.RunID, candidate.Node.NodeID, fixedNativeScriptAttempt
	return r.family.runs.families.finishFamilyTask(ctx, access, outcome)
}

func (r *RunnerTasksRepo) UploadFamilyTaskOutput(ctx context.Context, runner domain.Runner, request runnertaskstore.FamilyClaim, path string, source io.Reader) (domain.ArtifactBlob, error) {
	access, err := r.familyAccess(ctx, runner, request)
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	reader := &scyllaArtifactSource{ctx: ctx, source: source}
	return r.family.artifacts.saveFamilyTaskArtifact(ctx, access, path, reader)
}
