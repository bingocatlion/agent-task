// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"math"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimeRecovery struct {
	Digest, Agent          string
	Generation, GrantEpoch int64
	ExpiresAt              time.Time
	Result                 *storage.TaskLease
}

func recoveryKey(project, task string) string { return "recovery/" + project + "/" + task }

// PrepareResume issues a ticket without a retry identifier.
func (s *TenantStore) PrepareResume(ctx context.Context, in storage.TaskAccess, generation int64) (storage.TaskRecoveryTicket, error) {
	return s.PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{TaskAccess: in, LeaseGeneration: generation})
}

// PrepareResumeWithReceipt publishes the digest, sealed receipt and event at one tenant root.
func (s *TenantStore) PrepareResumeWithReceipt(ctx context.Context, in storage.TaskRecoveryPreparation) (storage.TaskRecoveryTicket, error) {
	if !validTaskAccess(in.TaskAccess) || in.LeaseGeneration <= 0 {
		return storage.TaskRecoveryTicket{}, runtimeFault("VALIDATION", "Supply a task and the current lease generation.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	bearer := storage.TaskRecoveryPrefix + rand.Text()
	out, err := runRuntimeReceiptCommand(ctx, s, in.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.TaskRecoveryTicket, error) {
		actor, expiry, err := worker(ctx, tx.snapshot, in.Project, in.Credential)
		if err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
		return in.Record(ctx, receipts, actor.ID, contentRef([]byte(in.Credential)), storage.ClaimReceiptKey(in.Credential),
			func(prior storage.TaskRecoveryTicket) (bool, error) {
				held, ticket, err := readRuntimeRecovery(ctx, tx.snapshot, in.TaskAccess, prior.Token)
				var domain *storage.TaskClaimError
				if errors.As(err, &domain) && (domain.Code == "LEASE_LOST" || domain.Code == "NOT_FOUND") {
					return false, nil
				}
				return ticket.Result == nil && ticket.Generation == in.LeaseGeneration && held.row.Generation == in.LeaseGeneration, err
			}, func() (storage.TaskRecoveryTicket, error) {
				held, err := observeAuthorizedHeldTask(ctx, tx.snapshot, in.TaskAccess, actor, expiry)
				if err != nil {
					return storage.TaskRecoveryTicket{}, err
				}
				return tx.issueRecoveryTicket(ctx, in, held, bearer)
			})
	})
	return out, reconcileRequestMutation(in.RequestID, err, "The recovery ticket could not be confirmed. Request a new ticket.")
}

// issueRecoveryTicket replaces the digest under the established lease clock fence.
func (tx *runtimeMutation) issueRecoveryTicket(ctx context.Context, in storage.TaskRecoveryPreparation, held heldTask, bearer string) (storage.TaskRecoveryTicket, error) {
	if !recoverableTask(held) || held.row.Generation != in.LeaseGeneration {
		return storage.TaskRecoveryTicket{}, leaseLost()
	}
	epoch, err := recoveryGrantEpoch(ctx, tx.snapshot, in.TaskAccess)
	if err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	expires := earlierTime(held.at.Add(storage.TaskRecoveryLifetime), earlierTime(*held.row.LeaseUntil, held.expiry))
	tx.fenceHeldTask(held, expires)
	ticket := runtimeRecovery{Digest: contentRef([]byte(bearer)), Agent: held.actor.ID, Generation: in.LeaseGeneration, GrantEpoch: epoch, ExpiresAt: expires}
	if err := tx.put(recoveryKey(in.Project, in.TaskID), ticket); err != nil {
		return storage.TaskRecoveryTicket{}, err
	}
	if in.RequestID != "" {
		if err := tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: in.TaskID, Actor: held.actor.ID,
			Kind: storage.TaskRecoveryPreparedEvent, Status: held.row.Status, At: held.at}); err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
		if err := tx.put("project/"+in.Project, held.project); err != nil {
			return storage.TaskRecoveryTicket{}, err
		}
	}
	return storage.TaskRecoveryTicket{Token: bearer, ExpiresAt: expires}, nil
}

func recoverableTask(held heldTask) bool {
	return held.row.RunnerRequest == "" && held.row.Status == "doing" && held.row.Holder == held.actor.ID && held.row.Generation > 0 &&
		held.row.LeaseUntil != nil && held.row.LeaseUntil.After(held.at.Add(leaseClockMargin))
}

func recoveryGrantEpoch(ctx context.Context, snap Snapshot, in storage.TaskAccess) (int64, error) {
	credential, found, err := record[runtimeCredential](ctx, snap, credentialKey(in.Credential))
	if err != nil {
		return 0, err
	}
	if !found || credential.GrantEpoch <= 0 {
		return 0, ErrNodeIntegrity
	}
	return credential.GrantEpoch, nil
}

// Resume replaces the claim secret and advances the lease generation exactly once.
func (s *TenantStore) Resume(ctx context.Context, in storage.TaskAccess, bearer string) (*storage.TaskLease, error) {
	if !validTaskAccess(in) || !strings.HasPrefix(bearer, storage.TaskRecoveryPrefix) || len(bearer) < 32 ||
		len(bearer) > 512 || strings.ContainsAny(bearer, " \r\n\t") {
		return nil, runtimeFault("VALIDATION", "Supply a task and a valid recovery credential.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	token := storage.ResumeTaskToken(bearer)
	lease, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (*storage.TaskLease, error) {
		held, ticket, err := readRuntimeRecovery(ctx, tx.snapshot, in, bearer)
		if err != nil {
			return nil, err
		}
		if ticket.Result != nil {
			return recoverReceipt(ctx, tx.snapshot, held, ticket, token)
		}
		if held.row.Generation != ticket.Generation || held.row.Generation == math.MaxInt64 || held.row.Version == math.MaxInt64 {
			return nil, leaseLost()
		}
		tx.fenceHeldTask(held, ticket.ExpiresAt)
		renewTask(&held.row, held.at)
		held.row.Generation++
		held.row.Version++
		out := currentLease(held.row, token)
		durable := *out
		durable.Token = ""
		ticket.Result = &durable
		if err := tx.put(recoveryKey(in.Project, in.TaskID), ticket); err != nil {
			return nil, err
		}
		if err := tx.put(leaseKey(in.Project, in.TaskID), contentRef([]byte(token))); err != nil {
			return nil, err
		}
		if err := tx.putLeasedTask(held.row); err != nil {
			return nil, err
		}
		if err := tx.observePresence(ctx, held.actor.ID, "", "", held.at); err != nil {
			return nil, err
		}
		if err := tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: in.TaskID, Actor: held.actor.ID,
			Kind: "task_resumed", Status: held.row.Status, At: held.at}); err != nil {
			return nil, err
		}
		return out, tx.put("project/"+in.Project, held.project)
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return lease, err
	}
	return s.reconcileResume(ctx, in, bearer, token)
}

func readRuntimeRecovery(ctx context.Context, snap Snapshot, in storage.TaskAccess, bearer string) (heldTask, runtimeRecovery, error) {
	held, err := observeHeldTask(ctx, snap, in)
	if err != nil {
		return heldTask{}, runtimeRecovery{}, err
	}
	if !recoverableTask(held) {
		return heldTask{}, runtimeRecovery{}, leaseLost()
	}
	ticket, found, err := record[runtimeRecovery](ctx, snap, recoveryKey(in.Project, in.TaskID))
	if err != nil {
		return heldTask{}, runtimeRecovery{}, err
	}
	if !found || ticket.Agent != held.actor.ID || !ticket.ExpiresAt.After(held.at.Add(leaseClockMargin)) ||
		subtle.ConstantTimeCompare([]byte(ticket.Digest), []byte(contentRef([]byte(bearer)))) != 1 {
		return heldTask{}, runtimeRecovery{}, leaseLost()
	}
	epoch, err := recoveryGrantEpoch(ctx, snap, in)
	if err != nil {
		return heldTask{}, runtimeRecovery{}, err
	}
	if epoch != ticket.GrantEpoch {
		return heldTask{}, runtimeRecovery{}, leaseLost()
	}
	return held, ticket, nil
}

func recoverReceipt(ctx context.Context, snap Snapshot, held heldTask, ticket runtimeRecovery, token string) (*storage.TaskLease, error) {
	out := *ticket.Result
	if ticket.Generation == math.MaxInt64 || out.TaskID != held.row.ID || out.AgentID != held.actor.ID ||
		out.LeaseGeneration != ticket.Generation+1 || out.Attempt != held.row.Attempt || out.Token != "" {
		return nil, ErrNodeIntegrity
	}
	if err := activeRuntimeLease(ctx, snap, held.row, held.actor.ID, token, out.LeaseGeneration, held.at); err != nil {
		return nil, err
	}
	out.Token = token
	return &out, nil
}

func (s *TenantStore) reconcileResume(ctx context.Context, in storage.TaskAccess, bearer, token string) (_ *storage.TaskLease, resultErr error) {
	unknown := runtimeFault("COMMIT_UNKNOWN", "Replay the same recovery ticket to reconcile the result.")
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return nil, unknown
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	held, ticket, err := readRuntimeRecovery(ctx, snap, in, bearer)
	if err != nil {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return nil, err
		}
		return nil, unknown
	}
	if ticket.Result == nil {
		return nil, unknown
	}
	lease, err := recoverReceipt(ctx, snap, held, ticket, token)
	var fault *storage.TaskClaimError
	if err != nil && !errors.As(err, &fault) {
		return nil, unknown
	}
	return lease, err
}

// ReadRuntimeTaskResume provides bounded context and reports whether the caller can recover the task.
func (s *TenantStore) ReadRuntimeTaskResume(ctx context.Context, in storage.TaskAccess) (_ storage.RuntimeTask, _ bool, resultErr error) {
	if !validTaskAccess(in) {
		return storage.RuntimeTask{}, false, runtimeFault("VALIDATION", "Supply a valid project and task ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return storage.RuntimeTask{}, false, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	actor, expiry, err := runtimeActor(ctx, snap, in.Project, in.Credential)
	if err != nil {
		return storage.RuntimeTask{}, false, err
	}
	project, err := projectRecord(ctx, snap, in.Project)
	if err != nil {
		return storage.RuntimeTask{}, false, err
	}
	row, err := readTaskWithDependencies(ctx, snap, project, in.TaskID)
	if err != nil {
		return storage.RuntimeTask{}, false, err
	}
	row.Notes = row.Notes[max(0, len(row.Notes)-storage.ResumeContextNoteLimit-1):]
	if actor.Owner || actor.Reviewer || (actor.Scope != "write" && actor.Scope != "admin") || row.Holder != actor.ID {
		return row, false, nil
	}
	at, err := leaseTime(ctx, snap)
	if err != nil {
		return storage.RuntimeTask{}, false, err
	}
	return row, expiry.After(at.Add(leaseClockMargin)) && recoverableTask(heldTask{row: row, actor: actor, at: at}), nil
}
