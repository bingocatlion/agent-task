// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// AutoDispatchPolicy grants the managed server use of an exact binding version
// under an existing project Agent's identity. Projects are manual by default.
type AutoDispatchPolicy = storage.AutoDispatchPolicy

// AutomaticDispatchWork is local to the managed dispatcher. The Agent's
// credential hash is never serialized or accepted via the policy API.
type AutomaticDispatchWork struct {
	Actor    Actor
	Target   DispatchBinding
	Input    DispatchInput
	Recovery bool

	policyVersion int64
}

func (s *Store) AutomaticDispatchWork(ctx context.Context) ([]AutomaticDispatchWork, error) {
	rows, err := sqlite.ListAutomaticRunnerCandidates(ctx, s.db, s.now().UnixMilli())
	if err != nil {
		return nil, err
	}
	var work []AutomaticDispatchWork
	for _, row := range rows {
		job := AutomaticDispatchWork{Actor: runtimeActor(row.Actor, ""), Target: row.Target, Recovery: row.RequestID != "", policyVersion: row.PolicyVersion}
		job.Actor.credentialHash = row.CredentialHash
		request := row.RequestID
		if !job.Recovery {
			request = randomID("auto_")
		}
		job.Input = DispatchInput{ClaimInput: ClaimInput{Project: job.Actor.Project}, RequestID: request,
			BaseURL: job.Target.BaseURL, WorkflowID: job.Target.WorkflowID, PlatformProject: job.Target.PlatformProject}
		work = append(work, job)
	}
	return work, nil
}

func (s *Store) ReserveAutomaticDispatch(ctx context.Context, job AutomaticDispatchWork) (*Dispatch, error) {
	if job.policyVersion <= 0 {
		return nil, nil
	}
	return s.reserveDispatch(ctx, job.Actor, job.Input, keyedDispatchPrefix, &job.Target, job.policyVersion)
}

func (s *Store) AutomaticDispatchPermitted(ctx context.Context, actor Actor, target DispatchBinding) (bool, error) {
	return sqlite.AutomaticRunnerPermitted(ctx, s.db, actor.ID, actor.credentialHash, target, 0, s.now().UnixMilli())
}

func (s *Store) AutoDispatchPolicy(ctx context.Context, owner Actor, project string) (AutoDispatchPolicy, error) {
	if err := ownerOnly(owner); err != nil {
		return AutoDispatchPolicy{}, err
	}
	if err := projectAccess(owner, project); err != nil {
		return AutoDispatchPolicy{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (AutoDispatchPolicy, error) {
		if err := requireProject(ctx, tx, project); err != nil {
			return AutoDispatchPolicy{}, err
		}
		return sqlite.ReadAutomaticRunnerPolicy(ctx, tx, project)
	})
}

func (s *Store) PutAutoDispatchPolicy(ctx context.Context, owner Actor, in AutoDispatchPolicy) (AutoDispatchPolicy, error) {
	if err := validateAutoDispatchPolicy(owner, in); err != nil {
		return AutoDispatchPolicy{}, err
	}
	return runKeyedReceiptCommand(ctx, s, owner, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (AutoDispatchPolicy, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return AutoDispatchPolicy{}, err
		}
		return in.Record(ctx, receipts, func(in AutoDispatchPolicy) (AutoDispatchPolicy, error) {
			now := s.now().UnixMilli()
			if !in.Enabled {
				previous, err := sqlite.ReadAutomaticRunnerPolicy(ctx, tx, in.Project)
				if err != nil || !previous.Enabled {
					return previous, err
				}
				if err := sqlite.DisableAutomaticRunnerPolicy(ctx, tx, in.Project); err != nil {
					return previous, err
				}
				previous.Enabled = false
				return previous, event(ctx, tx, in.Project, "", owner.ID, "dispatch_auto_disabled", "", now)
			}
			version, err := sqlite.ReadEligibleAutomaticBindingVersion(ctx, tx, in, now)
			if errors.Is(err, sql.ErrNoRows) {
				return in, fault("FORBIDDEN", "An enabled binding and an active write Agent in this project are required.")
			}
			if err != nil {
				return in, err
			}
			in.BindingVersion = version
			if err := sqlite.EnableAutomaticRunnerPolicy(ctx, tx, in); err != nil {
				return in, err
			}
			return in, event(ctx, tx, in.Project, "", owner.ID, "dispatch_auto_enabled", "", now)
		})
	})
}

func validateAutoDispatchPolicy(owner Actor, in AutoDispatchPolicy) error {
	if err := ownerOnly(owner); err != nil {
		return err
	}
	if err := projectAccess(owner, in.Project); err != nil {
		return err
	}
	if in.BindingVersion != 0 || (in.Enabled && (!validID(in.BindingID) || !validID(in.AgentID))) {
		return fault("VALIDATION", "Enabling automatic dispatch requires a binding ID and an Agent ID.")
	}
	return validateOptionalCommandRequestID(in.RequestID)
}
