// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RunnerDispatches = (*Schema)(nil)

func (s *Schema) RunnerDispatches() storage.RunnerDispatches { return s }

func (s *Schema) PutRunnerBinding(ctx context.Context, key storage.ProjectKey, credential string, in storage.DispatchBinding) (storage.DispatchBinding, error) {
	return s.putRunnerBindingOn(ctx, s.pool, key, credential, in)
}

func (s *Schema) putRunnerBindingOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, credential string, in storage.DispatchBinding) (storage.DispatchBinding, error) {
	if in.RequestID != "" && in.Project != key.Project {
		return storage.DispatchBinding{}, claimFault("VALIDATION", "Supply the project for this Runner binding.")
	}
	var out storage.DispatchBinding
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, key, credential, true)
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx, key.Tenant}, func(in storage.DispatchBinding) (storage.DispatchBinding, error) {
			err := tx.QueryRow(ctx, `INSERT INTO mantis.runner_bindings AS current
				(tenant_id,project_id,id,base_url,platform_project,workflow_id,runner_id,enabled) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
				ON CONFLICT(tenant_id,project_id,base_url,platform_project,workflow_id) DO UPDATE SET
				runner_id=EXCLUDED.runner_id,enabled=EXCLUDED.enabled,version=current.version+
				CASE WHEN current.runner_id<>EXCLUDED.runner_id OR current.enabled<>EXCLUDED.enabled THEN 1 ELSE 0 END
				RETURNING id,version`, key.Tenant, key.Project, generateTaskToken("b_"), in.BaseURL, in.PlatformProject, in.WorkflowID, in.RunnerID, in.Enabled).
				Scan(&in.ID, &in.Version)
			if err != nil {
				return in, err
			}
			_, err = appendTaskEvent(ctx, tx, key, "", actor.id, "dispatch_binding_updated", "", now)
			return in, err
		})
		return err
	})
	return recoverProjectOwnerCommand(ctx, s, key, credential, in.RequestID, out, err, func(tx pgx.Tx) (storage.DispatchBinding, error) {
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, func(storage.DispatchBinding) (storage.DispatchBinding, error) {
			return storage.DispatchBinding{}, errUnknownTaskCommit
		})
	})
}

type runtimeRunnerDispatch struct {
	storage.Dispatch
	agent, credential, fingerprint string
	generation                     int64
	autoPolicyVersion              int64
	sqliteCutover                  bool
	resultEvidenceDigest           []byte
}

func loadRunnerDispatch(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef) (runtimeRunnerDispatch, error) {
	var d runtimeRunnerDispatch
	var target []byte
	err := tx.QueryRow(ctx, `SELECT d.task_id,d.attempt,t.title,d.lease_generation,d.agent_id,d.credential_digest,d.fingerprint,
		COALESCE(d.dispatch_key,''),d.target,d.execution_input,d.input_digest,d.run_id,d.status,d.release_pending,d.cancel_requested,d.automatic,d.auto_policy_version,d.sqlite_cutover,d.result_evidence_sha256
		FROM mantis.runner_dispatches d JOIN mantis.tasks t ON (t.tenant_id,t.project_id,t.id)=(d.tenant_id,d.project_id,d.task_id)
		WHERE d.tenant_id=$1 AND d.project_id=$2 AND d.request_id=$3`, ref.Tenant, ref.Project, ref.RequestID).
		Scan(&d.TaskID, &d.Attempt, &d.Title, &d.generation, &d.agent, &d.credential, &d.fingerprint,
			&d.Key, &target, &d.Input, &d.InputDigest, &d.RunID, &d.Status, &d.ReleasePending, &d.CancelRequested, &d.Automatic, &d.autoPolicyVersion, &d.sqliteCutover, &d.resultEvidenceDigest)
	if err != nil {
		return d, err
	}
	if original, ok := strings.CutPrefix(d.Input, storage.RunnerDispatchInput(ref, d.TaskID, d.Attempt, "")); ok {
		d.Title = original
	}
	err = json.Unmarshal(target, &d.Target)
	return d, err
}

func (s *Schema) ReserveRunnerDispatch(ctx context.Context, in storage.RunnerDispatchReservation) (*storage.Dispatch, error) {
	return s.reserveRunnerDispatchOn(ctx, s.pool, in)
}

func (s *Schema) reserveRunnerDispatchOn(ctx context.Context, writer transactionStarter, in storage.RunnerDispatchReservation) (*storage.Dispatch, error) {
	if err := normalizeTaskClaim(&in.TaskClaimCommand); err != nil {
		return nil, err
	}
	if !identifier.MatchString(in.RequestID) || !identifier.MatchString(in.WorkflowID) || !identifier.MatchString(in.PlatformProject) {
		return nil, claimFault("VALIDATION", "A dispatch request ID, platform project and workflow are required.")
	}
	fingerprint, err := storage.RunnerReservationFingerprint(in)
	if err != nil {
		return nil, err
	}
	credential := credentialDigest(in.Credential)
	ref := storage.RunnerDispatchRef{ProjectKey: in.ProjectKey, RequestID: in.RequestID}
	var out *storage.Dispatch
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		agent, policy, now, err := lockAuthorizedTaskProject(ctx, tx, in.ProjectKey, credential)
		if err != nil {
			return err
		}
		prior, err := readRunnerReservation(ctx, tx, ref, in, agent, credential, fingerprint)
		if err == nil {
			out = prior
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		target, err := loadRunnerBinding(ctx, tx, in)
		if err != nil {
			return err
		}
		lease, err := selectClaim(ctx, tx, in.TaskClaimCommand, agent, policy, now)
		if err != nil {
			return err
		}
		if lease == nil {
			emptyReceipt, err := in.EmptyReceipt(agent, credential)
			if err != nil {
				return err
			}
			return emptyReceipt.Save(ctx, commandReceipts{tx: tx, tenant: ref.Tenant})
		}
		out, err = createRunnerDispatch(ctx, tx, ref, *lease, target, fingerprint, credential, 0)
		return err
	})
	if err != nil && !errors.Is(err, errUnknownTaskCommit) {
		return nil, err
	}
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (*storage.Dispatch, error) {
		agent, expires, err := lockClaimActor(ctx, tx, in.ProjectKey, credential)
		if err != nil {
			return nil, err
		}
		if err := checkTaskReceiptCredential(ctx, tx, expires); err != nil {
			return nil, err
		}
		return readRunnerReservation(ctx, tx, ref, in, agent, credential, fingerprint)
	})
}

func readRunnerReservation(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, in storage.RunnerDispatchReservation,
	agent, credential, fingerprint string,
) (*storage.Dispatch, error) {
	prior, err := loadRunnerDispatch(ctx, tx, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		emptyReceipt, err := in.EmptyReceipt(agent, credential)
		if err != nil {
			return nil, err
		}
		if found, err := emptyReceipt.Read(ctx, commandReceipts{tx: tx, tenant: ref.Tenant}); err != nil || found {
			return nil, err
		}
		return nil, pgx.ErrNoRows
	}
	if err != nil {
		return nil, err
	}
	sameRequest := prior.credential == credential && prior.fingerprint == fingerprint
	if prior.sqliteCutover {
		sameRequest = prior.fingerprint == in.SQLiteRequestFingerprint
	}
	if prior.Automatic || prior.agent != agent || !sameRequest {
		return nil, claimFault("CONFLICT", "This dispatch request is associated with another Agent or target.")
	}
	return &prior.Dispatch, nil
}

func loadRunnerBinding(ctx context.Context, tx pgx.Tx, in storage.RunnerDispatchReservation) (storage.DispatchBinding, error) {
	target := storage.DispatchBinding{Project: in.Project, BaseURL: in.BaseURL, PlatformProject: in.PlatformProject, WorkflowID: in.WorkflowID, Enabled: true}
	err := tx.QueryRow(ctx, `SELECT id,runner_id,version FROM mantis.runner_bindings WHERE tenant_id=$1 AND project_id=$2
		AND base_url=$3 AND platform_project=$4 AND workflow_id=$5 AND enabled`, in.Tenant, in.Project, in.BaseURL, in.PlatformProject, in.WorkflowID).
		Scan(&target.ID, &target.RunnerID, &target.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return target, claimFault("FORBIDDEN", "No enabled binding for the requested execution target.")
	}
	if err == nil && in.BindingID != "" && (in.BindingID != target.ID || in.BindingVersion != target.Version) {
		return target, claimFault("CONFLICT", "The dispatch binding was updated. Reload it before submitting.")
	}
	return target, err
}

func createRunnerDispatch(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, lease storage.TaskLease, target storage.DispatchBinding,
	fingerprint, credential string, autoPolicyVersion int64,
) (*storage.Dispatch, error) {
	d := &storage.Dispatch{TaskID: lease.TaskID, Attempt: int(lease.Attempt), Status: "submitting", Start: true,
		Key: storage.NewRunnerDispatchKey(), Target: &target, Automatic: autoPolicyVersion > 0}
	if err := tx.QueryRow(ctx, `SELECT title FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		ref.Tenant, ref.Project, lease.TaskID).Scan(&d.Title); err != nil {
		return nil, err
	}
	d.Input = storage.RunnerDispatchInput(ref, d.TaskID, d.Attempt, d.Title)
	d.InputDigest = credentialDigest(d.Input)
	pinned, err := json.Marshal(target)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.runner_dispatches
		(tenant_id,project_id,request_id,task_id,attempt,lease_generation,agent_id,credential_digest,fingerprint,dispatch_key,target,execution_input,input_digest,automatic,auto_policy_version)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`, ref.Tenant, ref.Project, ref.RequestID, lease.TaskID, lease.Attempt,
		lease.LeaseGeneration, lease.AgentID, credential, fingerprint, d.Key, pinned, d.Input, d.InputDigest, d.Automatic, autoPolicyVersion); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.task_dispatch_occupancy(tenant_id,project_id,task_id,attempt) VALUES($1,$2,$3,$4)`,
		ref.Tenant, ref.Project, lease.TaskID, lease.Attempt); err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.runner_dispatch_outbox(tenant_id,project_id,request_id,platform_url) VALUES($1,$2,$3,$4)`,
		ref.Tenant, ref.Project, ref.RequestID, target.BaseURL)
	return d, err
}
