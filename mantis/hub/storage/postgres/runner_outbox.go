// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

const (
	runnerOutboxLease = 15 * time.Second // Longer than one managed Runner call cycle.
	runnerOutboxPage  = 64               // Bound work enumerated by a worker scan.
	maxRunnerEvidence = 16 * 1024        // Reserve space for the summarized platform response and context.
)

func (s *Schema) PendingRunnerDispatches(ctx context.Context, tenant, platform string) ([]storage.RunnerDispatchRef, error) {
	rows, err := s.pool.Query(ctx, `SELECT project_id,request_id FROM mantis.runner_dispatch_outbox
		WHERE tenant_id=$1 AND platform_url=$2 AND claim_until<=clock_timestamp()
		ORDER BY claim_until,project_id,request_id LIMIT $3`, tenant, platform, runnerOutboxPage)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.RunnerDispatchRef, error) {
		ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: tenant}}
		err := row.Scan(&ref.Project, &ref.RequestID)
		return ref, err
	})
}

func lockRunnerDispatch(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef) (runtimeRunnerDispatch, time.Time, bool, error) {
	d, err := loadRunnerDispatch(ctx, tx, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, time.Time{}, false, claimFault("NOT_FOUND", "Runner dispatch not found in this project.")
	}
	if err != nil {
		return d, time.Time{}, false, err
	}
	if d.Terminal() {
		// A settled dispatch cannot be advanced or acquire another outbox
		// claim. Its acknowledgement is independent of the project's next write.
		return d, time.Time{}, false, nil
	}
	// Follow the same credential-before-project lock order as normal claims.
	// The credential digest is immutable, but run state must be read again under the project lock.
	agent, expires, err := lockRunnerCredential(ctx, tx, ref.ProjectKey, d)
	if err != nil {
		return d, time.Time{}, false, err
	}
	_, now, err := lockTaskProject(ctx, tx, ref.ProjectKey)
	if err != nil {
		return d, now, false, err
	}
	d, err = loadRunnerDispatch(ctx, tx, ref)
	return d, now, agent == d.agent && expires.After(now), err
}

// A worker can still reconcile a known run after the dispatch Agent loses
// authority. Only the permission to advance the run is taken away.
func lockRunnerCredential(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, d runtimeRunnerDispatch) (string, time.Time, error) {
	authority := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	agent, expires, err := lockClaimActor(authority, tx, key, d.credential)
	var known *storage.TaskClaimError
	if errors.As(err, &known) && (known.Code == "UNAUTHORIZED" || known.Code == "FORBIDDEN") {
		return "", time.Time{}, nil
	}
	return agent, expires, err
}

func runnerTaskAuthority(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, d runtimeRunnerDispatch, at time.Time) (current, live bool, err error) {
	err = tx.QueryRow(ctx, `SELECT status='doing' AND attempt=$4 AND COALESCE(holder_id,'')=$5,
		COALESCE(lease_until>$6,false) AND lease_generation=$7 FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		key.Tenant, key.Project, d.TaskID, d.Attempt, d.agent, at, d.generation).Scan(&current, &live)
	return current, live, err
}

func (s *Schema) ClaimRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef) (storage.RunnerDispatchWork, error) {
	return s.claimRunnerDispatch(ctx, s.pool, platform, ref)
}

// claimRunnerDispatch uses a single credential to prove a claim after losing the commit reply.
func (s *Schema) claimRunnerDispatch(ctx context.Context, writer transactionStarter, platform string, ref storage.RunnerDispatchRef) (storage.RunnerDispatchWork, error) {
	claim := generateTaskToken("outbox_")
	var out storage.RunnerDispatchWork
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		d, now, authorized, err := lockRunnerDispatch(ctx, tx, ref)
		out = storage.RunnerDispatchWork{Dispatch: d.Dispatch}
		if err != nil {
			return err
		}
		if d.Terminal() || d.Target == nil || d.Target.BaseURL != platform {
			return nil
		}
		current, live, err := runnerTaskAuthority(ctx, tx, ref.ProjectKey, d, now)
		if err != nil {
			return err
		}
		out.CanAdvance = authorized && current && live && !d.CancelRequested
		leased, err := tx.Exec(ctx, `UPDATE mantis.runner_dispatch_outbox SET claim_id=$5,claim_until=$6
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND platform_url=$4 AND claim_until<=$7`,
			ref.Tenant, ref.Project, ref.RequestID, platform, claim, now.Add(runnerOutboxLease), now)
		if err != nil {
			return err
		}
		if leased.RowsAffected() == 1 {
			out.ClaimID = claim
		} else {
			out.Dispatch.Reconciling = true
		}
		return nil
	})
	if !errors.Is(err, errUnknownTaskCommit) {
		return out, err
	}
	uncertain := keyedCommandError(ref.RequestID, errUnknownTaskCommit)
	if ctx.Err() == nil {
		if recovered, err := s.recoverRunnerClaim(ctx, platform, ref, claim); err == nil {
			return recovered, nil
		}
	}
	// The request may also be cancelled while the snapshot waits for authority.
	if ctx.Err() != nil {
		return storage.RunnerDispatchWork{}, storage.ReleaseAbandonedRunnerClaim(ctx, uncertain, func(cleanup context.Context) error {
			return s.ReleaseRunnerDispatch(cleanup, ref, claim)
		})
	}
	return storage.RunnerDispatchWork{}, uncertain
}

// Recover only the exact claim from a fresh snapshot. Keep the credential
// fence without taking the project writer lock. MayStart checks live authority again.
func (s *Schema) recoverRunnerClaim(ctx context.Context, platform string, ref storage.RunnerDispatchRef, claim string) (storage.RunnerDispatchWork, error) {
	var out storage.RunnerDispatchWork
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		d, err := loadRunnerDispatch(ctx, tx, ref)
		if err != nil {
			return err
		}
		if d.Terminal() || d.Target == nil || d.Target.BaseURL != platform {
			return errUnknownTaskCommit
		}
		agent, expires, err := lockRunnerCredential(ctx, tx, ref.ProjectKey, d)
		if err != nil {
			return err
		}
		var now time.Time
		err = tx.QueryRow(ctx, `SELECT clock_timestamp() FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND platform_url=$4 AND claim_id=$5 AND claim_until>clock_timestamp()`,
			ref.Tenant, ref.Project, ref.RequestID, platform, claim).Scan(&now)
		if err != nil {
			return err
		}
		current, live, err := runnerTaskAuthority(ctx, tx, ref.ProjectKey, d, now)
		if err != nil {
			return err
		}
		out = storage.RunnerDispatchWork{Dispatch: d.Dispatch, ClaimID: claim,
			CanAdvance: agent == d.agent && expires.After(now) && current && live && !d.CancelRequested}
		return nil
	})
	return out, err
}

func (s *Schema) ReleaseRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string) error {
	return s.releaseRunnerDispatch(ctx, s.pool.Exec, ref, claim)
}

// releaseRunnerDispatch confirms an ambiguous reply by checking whether the exact old claim remains.
func (s *Schema) releaseRunnerDispatch(ctx context.Context, exec func(context.Context, string, ...any) (pgconn.CommandTag, error),
	ref storage.RunnerDispatchRef, claim string,
) error {
	_, err := exec(ctx, `UPDATE mantis.runner_dispatch_outbox SET claim_id=NULL,claim_until=clock_timestamp()
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND claim_id=$4`, ref.Tenant, ref.Project, ref.RequestID, claim)
	var database *pgconn.PgError
	if err == nil || pgconn.SafeToRetry(err) || errors.As(err, &database) {
		return err
	}
	if ctx.Err() == nil {
		var stillHeld bool
		readErr := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND claim_id=$4)`,
			ref.Tenant, ref.Project, ref.RequestID, claim).Scan(&stillHeld)
		if readErr == nil && !stillHeld {
			return nil
		}
	}
	return keyedCommandError(ref.RequestID, errUnknownTaskCommit)
}

// MayStartRunnerDispatch rechecks current authority immediately before an
// upstream create. The durable key remains the creation idempotency fence.
func (s *Schema) MayStartRunnerDispatch(ctx context.Context, platform string, ref storage.RunnerDispatchRef, claim string) (bool, error) {
	var allowed bool
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		allowed = false
		d, now, authorized, err := lockRunnerDispatch(ctx, tx, ref)
		if err != nil || !authorized || d.CancelRequested || d.Terminal() || d.RunID != "" || d.Target == nil || d.Target.BaseURL != platform {
			return err
		}
		current, live, err := runnerTaskAuthority(ctx, tx, ref.ProjectKey, d, now)
		if err != nil || !current || !live {
			return err
		}
		if d.Automatic {
			permitted, err := runnerAutoPolicyCurrent(ctx, tx, ref.ProjectKey, d.agent, d.autoPolicyVersion, *d.Target)
			if err != nil || !permitted {
				return err
			}
		} else {
			permitted, err := runnerBindingCurrent(ctx, tx, ref.ProjectKey, *d.Target)
			if err != nil || !permitted {
				return err
			}
		}
		return tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND platform_url=$4 AND claim_id=$5 AND claim_until>clock_timestamp())`,
			ref.Tenant, ref.Project, ref.RequestID, platform, claim).Scan(&allowed)
	})
	return allowed, err
}

func runnerBindingCurrent(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, target storage.DispatchBinding) (bool, error) {
	var allowed bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_bindings
		WHERE tenant_id=$1 AND project_id=$2 AND enabled
		AND (id,version,base_url,platform_project,workflow_id,runner_id)=($3,$4,$5,$6,$7,$8))`,
		key.Tenant, key.Project, target.ID, target.Version, target.BaseURL, target.PlatformProject, target.WorkflowID, target.RunnerID).Scan(&allowed)
	return allowed, err
}

func (s *Schema) ObserveRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, claim string, in storage.RunnerObservation) (storage.Dispatch, error) {
	return s.observeRunnerDispatch(ctx, s.pool, ref, claim, in)
}

// observeRunnerDispatch reconciles an uncertain commit by its terminal evidence
// digest or the marker for this individual progress observation.
func (s *Schema) observeRunnerDispatch(ctx context.Context, writer transactionStarter, ref storage.RunnerDispatchRef,
	claim string, in storage.RunnerObservation,
) (storage.Dispatch, error) {
	if len(in.Evidence) > maxRunnerEvidence || !validTaskText(in.Evidence) {
		return storage.Dispatch{}, claimFault("VALIDATION", "Invalid Runner evidence.")
	}
	var digest, progressMarker []byte
	if (storage.Dispatch{Status: in.Status}).Terminal() {
		value := sha256.Sum256([]byte(in.Evidence))
		digest = value[:]
	} else {
		value := sha256.Sum256([]byte(rand.Text()))
		progressMarker = value[:]
	}
	var out storage.Dispatch
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		d, now, authorized, err := lockRunnerDispatch(ctx, tx, ref)
		out = d.Dispatch
		if err != nil {
			return err
		}
		if d.Terminal() {
			out, err = readRunnerTerminalResult(ctx, tx, ref, d, in, digest)
			return err
		}
		var held string
		err = tx.QueryRow(ctx, `SELECT claim_id FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND claim_id=$4 AND claim_until>clock_timestamp() FOR UPDATE`,
			ref.Tenant, ref.Project, ref.RequestID, claim).Scan(&held)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("LEASE_LOST", "Another worker owns the Runner outbox entry.")
		}
		if err != nil {
			return err
		}
		out, err = persistRunnerObservation(ctx, tx, ref, d, in, digest, authorized, now)
		if err == nil && progressMarker != nil && out.Status == in.Status && out.RunID == in.RunID {
			_, err = tx.Exec(ctx, `UPDATE mantis.runner_dispatch_outbox SET progress_observation_id=$4
				WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND claim_id=$5`,
				ref.Tenant, ref.Project, ref.RequestID, progressMarker, held)
		}
		return err
	})
	if errors.Is(err, errUnknownTaskCommit) {
		if ctx.Err() == nil {
			if digest != nil {
				return s.reconcileRunnerTerminalEvidence(ctx, ref, in, digest)
			}
			return s.reconcileRunnerProgress(ctx, ref, in, progressMarker)
		}
		return storage.Dispatch{}, keyedCommandError(ref.RequestID, err)
	}
	return out, keyedCommandError(ref.RequestID, err)
}

func (s *Schema) reconcileRunnerProgress(ctx context.Context, ref storage.RunnerDispatchRef, in storage.RunnerObservation,
	marker []byte,
) (storage.Dispatch, error) {
	var result storage.Dispatch
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, s.pool, options, func(tx pgx.Tx) error {
		var published []byte
		if err := tx.QueryRow(ctx, `SELECT progress_observation_id FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID).Scan(&published); err != nil {
			return err
		}
		if !bytes.Equal(published, marker) {
			return errUnknownTaskCommit
		}
		d, err := loadRunnerDispatch(ctx, tx, ref)
		if err != nil {
			return err
		}
		if d.Terminal() || d.Status != in.Status || d.RunID != in.RunID {
			return errUnknownTaskCommit
		}
		result = d.Dispatch
		return nil
	})
	if err != nil {
		return storage.Dispatch{}, keyedCommandError(ref.RequestID, errUnknownTaskCommit)
	}
	return result, nil
}

// matchRunnerTerminalEvidence preserves status-only replay for historical terminal rows.
func matchRunnerTerminalEvidence(d runtimeRunnerDispatch, in storage.RunnerObservation, digest []byte) error {
	if d.Status != in.Status || d.RunID != in.RunID ||
		(d.resultEvidenceDigest != nil && !bytes.Equal(d.resultEvidenceDigest, digest)) {
		return claimFault("CONFLICT", "This Runner dispatch is closed with a different result.")
	}
	return nil
}

func readRunnerTerminalResult(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, d runtimeRunnerDispatch,
	in storage.RunnerObservation, digest []byte,
) (storage.Dispatch, error) {
	if err := matchRunnerTerminalEvidence(d, in, digest); err != nil {
		return storage.Dispatch{}, err
	}
	if d.resultEvidenceDigest == nil {
		return d.Dispatch, nil
	}
	key := storage.RunnerTerminalReceiptKey(ref.Project, ref.RequestID)
	prior, found, err := (commandReceipts{tx: tx, tenant: ref.Tenant}).Find(ctx, key)
	if err != nil {
		return storage.Dispatch{}, err
	}
	if !found {
		return d.Dispatch, nil
	}
	if prior.Fingerprint != hex.EncodeToString(d.resultEvidenceDigest) {
		return storage.Dispatch{}, errors.New("Runner terminal receipt disagrees with the stored evidence digest")
	}
	return storage.RestoreRunnerTerminalReceipt(d.Dispatch, prior)
}

// reconcileRunnerTerminalEvidence reads only an independently published terminal row with a digest.
func (s *Schema) reconcileRunnerTerminalEvidence(ctx context.Context, ref storage.RunnerDispatchRef,
	in storage.RunnerObservation, digest []byte,
) (storage.Dispatch, error) {
	var out storage.Dispatch
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, s.pool, options, func(tx pgx.Tx) error {
		d, err := loadRunnerDispatch(ctx, tx, ref)
		if err != nil || !d.Terminal() || d.resultEvidenceDigest == nil {
			return errUnknownTaskCommit
		}
		out, err = readRunnerTerminalResult(ctx, tx, ref, d, in, digest)
		return err
	})
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return storage.Dispatch{}, err
		}
		return storage.Dispatch{}, keyedCommandError(ref.RequestID, errUnknownTaskCommit)
	}
	return out, nil
}

func persistRunnerObservation(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, d runtimeRunnerDispatch,
	in storage.RunnerObservation, digest []byte, authorized bool, now time.Time,
) (storage.Dispatch, error) {
	if in.Status == "unresolved" && in.RunID == "" && d.RunID != "" {
		return d.Dispatch, nil
	}
	sealed := d.CancelRequested && in.Status == "cancelled" && d.RunID == "" && in.RunID == ""
	if (in.Status == "unresolved" && in.RunID != "") || (in.Status != "unresolved" && !sealed && !identifier.MatchString(in.RunID)) ||
		(d.RunID != "" && d.RunID != in.RunID) {
		return d.Dispatch, claimFault("CONFLICT", "The observed run does not match this dispatch.")
	}
	d.Status, d.RunID = in.Status, in.RunID
	if !d.Terminal() && d.Status != "running" && d.Status != "unresolved" {
		return d.Dispatch, claimFault("VALIDATION", "Unrecognized Runner status.")
	}
	current, leaseActive, err := runnerTaskAuthority(ctx, tx, ref.ProjectKey, d, now)
	if err != nil {
		return d.Dispatch, err
	}
	active := current && leaseActive && authorized
	if d.Terminal() {
		d.ReleasePending = current && !active
		if err := finishRunnerObservation(ctx, tx, ref, d, in.Evidence, active, now); err != nil {
			return d.Dispatch, err
		}
	} else if active && d.Status == "running" && !d.CancelRequested {
		if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET lease_until=GREATEST(lease_until,$4) WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
			ref.Tenant, ref.Project, d.TaskID, now.Add(storage.DefaultTaskLease)); err != nil {
			return d.Dispatch, err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE mantis.runner_dispatches SET status=$4,run_id=$5,release_pending=$6,result_evidence_sha256=$7
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID, d.Status, d.RunID, d.ReleasePending, digest)
	if err != nil || digest == nil {
		return d.Dispatch, err
	}
	body, err := json.Marshal(d.Dispatch)
	if err != nil {
		return d.Dispatch, err
	}
	key := storage.RunnerTerminalReceiptKey(ref.Project, ref.RequestID)
	err = (commandReceipts{tx: tx, tenant: ref.Tenant}).Save(ctx, key, storage.Receipt{
		Fingerprint: hex.EncodeToString(digest), Body: body,
	})
	return d.Dispatch, err
}

func finishRunnerObservation(ctx context.Context, tx pgx.Tx, ref storage.RunnerDispatchRef, d runtimeRunnerDispatch, evidence string, active bool, now time.Time) error {
	kind, note, status := "dispatch_stale_result", "runner_result_stale", d.Status
	if active {
		kind, note, status = "task_handoff", "runner_result", "blocked"
		if d.Status == "succeeded" {
			status = "review"
		}
		var revision int64
		if err := tx.QueryRow(ctx, `UPDATE mantis.tasks SET status=$4,
			submitted_by=CASE WHEN $4='review' THEN $5 ELSE submitted_by END,holder_id=NULL,claim_digest=NULL,
			lease_until=NULL,version=version+1,submission_revision=submission_revision+CASE WHEN $4='review' THEN 1 ELSE 0 END
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3 RETURNING submission_revision`,
			ref.Tenant, ref.Project, d.TaskID, status, d.agent).Scan(&revision); err != nil {
			return err
		}
		if status == "review" {
			access := storage.TaskAccess{ProjectKey: ref.ProjectKey, TaskID: d.TaskID}
			if err := saveMongoReturnSubmissionCredential(ctx, tx, access, d.agent, d.credential, revision); err != nil {
				return err
			}
		}
	}
	cursor, err := appendTaskEvent(ctx, tx, ref.ProjectKey, d.TaskID, d.agent, kind, status, now)
	if err != nil {
		return err
	}
	if err := insertLifecycleNote(ctx, tx, storage.TaskAccess{ProjectKey: ref.ProjectKey, TaskID: d.TaskID}, d.agent, note, evidence, cursor, now); err != nil {
		return err
	}
	if !d.ReleasePending {
		if _, err := tx.Exec(ctx, `DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND attempt=$4`,
			ref.Tenant, ref.Project, d.TaskID, d.Attempt); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `DELETE FROM mantis.runner_dispatch_outbox WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`,
		ref.Tenant, ref.Project, ref.RequestID)
	return err
}
