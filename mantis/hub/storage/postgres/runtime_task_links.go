// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeTaskLinks = (*Schema)(nil)

type runtimeTaskLinkPeer struct {
	project, policy string
	expires         time.Time
}

func lockRuntimeTaskLinkPeer(ctx context.Context, tx pgx.Tx, tenant, principal, anchor, digest string) (runtimeTaskLinkPeer, error) {
	if len(digest) != 64 {
		return runtimeTaskLinkPeer{}, nil
	}
	id, project, policy, expires, err := lockAgentCredential(ctx, tx, tenant, digest, true)
	if err != nil {
		var rejected *storage.TaskClaimError
		if errors.As(err, &rejected) && (rejected.Code == "UNAUTHORIZED" || rejected.Code == "FORBIDDEN") {
			return runtimeTaskLinkPeer{}, nil
		}
		return runtimeTaskLinkPeer{}, err
	}
	// The token only indicates the intended project. Require its separate
	// live grant and the same durable Agent identity as the primary caller.
	if id != principal || project == "" || project == anchor {
		return runtimeTaskLinkPeer{}, nil
	}
	var active bool
	err = tx.QueryRow(ctx, `SELECT true FROM mantis.project_grants
		WHERE (tenant_id,project_id,agent_id)=($1,$2,$3) AND enabled AND NOT is_owner FOR SHARE`,
		tenant, project, id).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtimeTaskLinkPeer{}, nil
	}
	return runtimeTaskLinkPeer{project, policy, expires}, err
}

func runtimeTaskLinkClock(ctx context.Context, tx pgx.Tx, primaryExpiry time.Time) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return time.Time{}, err
	}
	if !primaryExpiry.After(now) {
		return time.Time{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return now, nil
}

func requireRuntimeTaskLinkPeer(peer runtimeTaskLinkPeer, now time.Time, owner bool) error {
	if !owner && !peer.expires.After(now) {
		return claimFault("FORBIDDEN", "A current credential for the same identity must allow reading the other task.")
	}
	return nil
}

func requireRuntimeTaskLinkTask(ctx context.Context, tx pgx.Tx, tenant string, ref storage.TaskLinkRef, lock bool) error {
	query := `SELECT t.id FROM mantis.tasks t WHERE ` + taskPointPredicate
	if lock {
		query += ` FOR KEY SHARE OF t`
	}
	var found string
	err := tx.QueryRow(ctx, query, tenant, ref.Project, ref.TaskID).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("NOT_FOUND", "Task not found.")
	}
	return err
}

func (s *Schema) CreateRuntimeTaskLink(ctx context.Context, in storage.RuntimeTaskLinkWrite) (storage.TaskLinkReceipt, error) {
	return s.writeRuntimeTaskLink(ctx, in, storage.CreateTaskLinkCommand, func(tx pgx.Tx, actor string, now time.Time) (storage.TaskLinkReceipt, error) {
		var out storage.TaskLinkReceipt
		err := tx.QueryRow(ctx, `INSERT INTO mantis.task_links
			(tenant_id,id,source_project_id,source_task_id,target_project_id,target_task_id,relation,created_by,created_at)
			VALUES($1,$2,$3,$4,$5,$6,'related',$7,$8)
			ON CONFLICT (tenant_id,first_project,first_task,second_project,second_task,relation) WHERE deleted_at IS NULL
			DO NOTHING RETURNING id,revision`, in.Tenant, in.LinkID, in.Project, in.TaskID, in.Target.Project,
			in.Target.TaskID, actor, now.UTC().Truncate(time.Millisecond)).Scan(&out.LinkID, &out.Revision)
		if !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
		first, second := orderedRuntimeTaskLink(in)
		err = tx.QueryRow(ctx, `SELECT id,revision FROM mantis.task_links
			WHERE (tenant_id,first_project,first_task,second_project,second_task,relation)=($1,$2,$3,$4,$5,'related')
				AND deleted_at IS NULL FOR SHARE`,
			in.Tenant, first.Project, first.TaskID, second.Project, second.TaskID).Scan(&out.LinkID, &out.Revision)
		if errors.Is(err, pgx.ErrNoRows) {
			err = claimFault("VERSION_CONFLICT", "The task link changed while creating it. Retry using the same request ID.")
		}
		return out, err
	})
}

func (s *Schema) DeleteRuntimeTaskLink(ctx context.Context, in storage.RuntimeTaskLinkWrite) (storage.TaskLinkReceipt, error) {
	if in.ExpectedRevision < 1 {
		return storage.TaskLinkReceipt{}, claimFault("VALIDATION", "Supply the inspected link revision.")
	}
	return s.writeRuntimeTaskLink(ctx, in, storage.DeleteTaskLinkCommand, func(tx pgx.Tx, actor string, now time.Time) (storage.TaskLinkReceipt, error) {
		const exactLink = ` WHERE (tenant_id,id,source_project_id,source_task_id,target_project_id,target_task_id)=($1,$2,$3,$4,$5,$6)`
		args := []any{in.Tenant, in.LinkID, in.Project, in.TaskID, in.Target.Project, in.Target.TaskID}
		out := storage.TaskLinkReceipt{LinkID: in.LinkID}
		err := tx.QueryRow(ctx, `UPDATE mantis.task_links SET deleted_at=$7,deleted_by=$8,revision=revision+1`+
			exactLink+` AND revision=$9 AND deleted_at IS NULL RETURNING revision`,
			append(args, now, actor, in.ExpectedRevision)...).Scan(&out.Revision)
		if !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
		err = tx.QueryRow(ctx, `SELECT revision FROM mantis.task_links`+exactLink, args...).Scan(&out.Revision)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return storage.TaskLinkReceipt{}, claimFault("NOT_FOUND", "Task link not found.")
		case err == nil:
			return storage.TaskLinkReceipt{}, claimFault("VERSION_CONFLICT", "The task link changed or was already deleted.")
		default:
			return storage.TaskLinkReceipt{}, err
		}
	})
}

// Consistent endpoint order protects the two original identities from deletion
// and keeps reversed links on the same unique pair.
func orderedRuntimeTaskLink(in storage.RuntimeTaskLinkWrite) (storage.TaskLinkRef, storage.TaskLinkRef) {
	source := storage.TaskLinkRef{Project: in.Project, TaskID: in.TaskID}
	if in.Project < in.Target.Project {
		return source, in.Target
	}
	return in.Target, source
}

func (s *Schema) writeRuntimeTaskLink(ctx context.Context, in storage.RuntimeTaskLinkWrite, kind string,
	apply func(pgx.Tx, string, time.Time) (storage.TaskLinkReceipt, error),
) (storage.TaskLinkReceipt, error) {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return storage.TaskLinkReceipt{}, err
	}
	if !identifier.MatchString(in.Target.Project) || !identifier.MatchString(in.Target.TaskID) || in.Project == in.Target.Project ||
		!identifier.MatchString(in.LinkID) || !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 {
		return storage.TaskLinkReceipt{}, claimFault("VALIDATION", "Supply two task addresses in different projects and a stable request ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskLink)
	primary := runtimeTaskWrite{TaskAccess: in.TaskAccess}
	return runProjectReceiptCommand(ctx, s.pool, s.pool, in.RequestID, func(tx pgx.Tx, replayOnly bool) (storage.TaskLinkReceipt, error) {
		actor, expires, err := primary.authorize(ctx, tx)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		var peer runtimeTaskLinkPeer
		if !actor.Owner {
			peer, err = lockRuntimeTaskLinkPeer(ctx, tx, in.Tenant, actor.ID, in.Project, in.PeerCredentialDigest)
			if err != nil {
				return storage.TaskLinkReceipt{}, err
			}
			check := storage.WithTaskCredentialOperation(ctx, in.Target.Project, in.Target.TaskID, storage.CredentialTaskRead)
			if peer.project != in.Target.Project || !storage.AllowsCredentialOperation(check, peer.policy, peer.project) {
				return storage.TaskLinkReceipt{}, claimFault("FORBIDDEN", "A current credential for the same identity must allow reading the other task.")
			}
		}
		if !replayOnly {
			if _, _, err := lockTaskProject(ctx, tx, in.ProjectKey); err != nil {
				return storage.TaskLinkReceipt{}, err
			}
		}
		first, second := orderedRuntimeTaskLink(in)
		var taskErr error
		for _, ref := range []storage.TaskLinkRef{first, second} {
			taskErr = requireRuntimeTaskLinkTask(ctx, tx, in.Tenant, ref, true)
			if taskErr != nil {
				break
			}
		}
		now, err := runtimeTaskLinkClock(ctx, tx, expires)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		if err := requireRuntimeTaskLinkPeer(peer, now, actor.Owner); err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		if taskErr != nil {
			return storage.TaskLinkReceipt{}, taskErr
		}
		key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: kind, RequestID: in.RequestID}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		prior, found, err := findJSONCommandReceipt[storage.TaskLinkReceipt](ctx, receipts, key, in.InputSHA256)
		if replayOnly {
			return requireTaskCommandReceipt(prior, found, err)
		}
		if err != nil || found {
			return prior, err
		}
		out, err := apply(tx, actor.ID, now)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		// Pair uniqueness or a delete can wait on another transaction. Roll
		// back the tentative mutation if either credential expired meanwhile.
		now, err = runtimeTaskLinkClock(ctx, tx, expires)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		if err := requireRuntimeTaskLinkPeer(peer, now, actor.Owner); err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return storage.TaskLinkReceipt{}, err
		}
		return out, receipts.Save(ctx, key, storage.Receipt{Fingerprint: in.InputSHA256, Body: body})
	})
}
