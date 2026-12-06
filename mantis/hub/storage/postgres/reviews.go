// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.TaskReviews = (*taskStore)(nil)

func (s *Schema) TaskReviews() storage.TaskReviews {
	return &taskStore{pool: s.pool}
}

type reviewActor struct {
	id    string
	owner bool
}

func (p *taskStore) ReviewBatch(ctx context.Context, in storage.TaskReviewBatch) ([]storage.TaskReviewItemResult, error) {
	if !validProjectKey(in.ProjectKey) || len(in.Items) == 0 || len(in.Items) > storage.MaxReviewBatchSize {
		return nil, claimFault("VALIDATION", "Supply a valid project and between 1 and 100 review items.")
	}
	if err := taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		_, _, err := lockReviewActor(ctx, tx, in.ProjectKey, in.Credential, false)
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]storage.TaskReviewItemResult, 0, len(in.Items))
	for _, item := range in.Items {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		result := storage.TaskReviewItemResult{TaskID: item.TaskID}
		if item.Revision <= 0 {
			result.Error = &storage.TaskClaimError{Code: "VALIDATION", Message: "A submission revision is required for each batch item."}
		} else {
			decision, err := p.Review(ctx, storage.TaskReview{
				TaskAccess: storage.TaskAccess{ProjectKey: in.ProjectKey, TaskID: item.TaskID, Credential: in.Credential},
				Verdict:    item.Verdict, Note: item.Note, Revision: item.Revision, RequestID: item.RequestID,
			})
			if err == nil {
				result.Decision = &decision
			} else if !errors.As(err, &result.Error) {
				if ctx.Err() != nil {
					return out, ctx.Err()
				}
				result.Error = &storage.TaskClaimError{Code: "INTERNAL", Message: "Could not complete this review."}
			}
		}
		out = append(out, result)
	}
	return out, nil
}

func lockReviewActor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, credential string, ownerRequired bool) (reviewActor, time.Time, error) {
	actor, expiry, err := lockReviewAuthority(ctx, tx, key, credential, ownerRequired)
	if err != nil {
		return actor, time.Time{}, err
	}
	_, now, err := lockTaskProject(ctx, tx, key)
	if err == nil && !expiry.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return actor, now, err
}

func lockReviewAuthority(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, credential string, ownerRequired bool) (reviewActor, time.Time, error) {
	var actor reviewActor
	id, project, _, expiry, err := lockAgentCredential(ctx, tx, key.Tenant, credentialDigest(credential), false)
	if err != nil {
		return actor, time.Time{}, err
	}
	if project != "" && project != key.Project {
		return actor, time.Time{}, claimFault("FORBIDDEN", "This credential is bound to another project.")
	}
	var reviewer bool
	err = tx.QueryRow(ctx, `SELECT is_owner,reviewer FROM mantis.project_grants WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3
		AND enabled FOR SHARE`, key.Tenant, key.Project, id).Scan(&actor.owner, &reviewer)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return actor, time.Time{}, err
	}
	if !actor.owner && (project != key.Project || ownerRequired || !reviewer) {
		message := "A separately authorized Owner or Reviewer is required."
		if ownerRequired {
			message = "Owner permission is required."
		}
		return actor, time.Time{}, claimFault("FORBIDDEN", message)
	}
	actor.id = id
	return actor, expiry, nil
}

func (p *taskStore) Review(ctx context.Context, in storage.TaskReview) (storage.TaskReviewResult, error) {
	return p.reviewOn(ctx, p.pool, in)
}

func (p *taskStore) reviewOn(ctx context.Context, writer transactionStarter, in storage.TaskReview) (storage.TaskReviewResult, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskReview)
	var result storage.TaskReviewResult
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return result, err
	}
	if (in.Verdict != "approve" && in.Verdict != "reject") || (in.Verdict == "reject" && strings.TrimSpace(in.Note) == "") ||
		len(in.Note) > 16*1024 || !validTaskText(in.Note) {
		return result, claimFault("VALIDATION", "Use approve or reject. Rejection requires feedback.")
	}
	if in.Revision < 0 || (in.Revision == 0 && in.RequestID != "") || (in.Revision > 0 && !identifier.MatchString(in.RequestID)) {
		return result, claimFault("VALIDATION", "Supply both a positive submission revision and a valid review request ID.")
	}
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return result, err
	}
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, in.ProjectKey, in.Credential, false)
		if err != nil {
			return err
		}
		if in.RequestID == "" {
			if !actor.owner {
				return claimFault("VALIDATION", "A Reviewer must provide an inspected submission revision and request ID.")
			}
			result, err = recordTaskReview(ctx, tx, in, actor, now)
			return err
		}
		result, err = reviewWithReceipt(ctx, tx, in, actor, fingerprint, now)
		return err
	})
	if err != nil {
		if in.RequestID != "" && errors.Is(err, errUnknownTaskCommit) && ctx.Err() == nil {
			return p.reconcileReview(ctx, in, fingerprint)
		}
		return storage.TaskReviewResult{}, keyedCommandError(in.RequestID, err)
	}
	return result, nil
}

func reviewWithReceipt(ctx context.Context, tx pgx.Tx, in storage.TaskReview, actor reviewActor, fingerprint string, now time.Time) (storage.TaskReviewResult, error) {
	key := reviewReceiptKey(in, actor)
	receipts := commandReceipts{tx: tx, tenant: in.Tenant}
	result, found, err := readTaskReviewReceipt(ctx, tx, in, actor, fingerprint)
	if err != nil || found {
		return result, err
	}
	result, err = recordTaskReview(ctx, tx, in, actor, now)
	if err != nil {
		return result, err
	}
	body, err := json.Marshal(result)
	if err != nil {
		return result, err
	}
	return result, receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body})
}

func reviewReceiptKey(in storage.TaskReview, actor reviewActor) storage.CommandKey {
	return storage.CommandKey{Project: in.Project, Principal: actor.id, Kind: "review-task", RequestID: in.RequestID}
}

func readTaskReviewReceipt(ctx context.Context, tx pgx.Tx, in storage.TaskReview, actor reviewActor, fingerprint string) (storage.TaskReviewResult, bool, error) {
	var result storage.TaskReviewResult
	receipts := commandReceipts{tx: tx, tenant: in.Tenant}
	saved, found, err := receipts.Find(ctx, reviewReceiptKey(in, actor))
	if err != nil {
		return result, false, err
	}
	if !found {
		return findCutoverReview(ctx, tx, in, actor)
	}
	if saved.Fingerprint != fingerprint {
		return result, true, claimFault("CONFLICT", "Request ID was used for a different review.")
	}
	err = json.Unmarshal(saved.Body, &result)
	return result, true, err
}

// reconcileReview reads the original decision without applying it again.
func (p *taskStore) reconcileReview(ctx context.Context, in storage.TaskReview, fingerprint string) (storage.TaskReviewResult, error) {
	var out storage.TaskReviewResult
	err := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, expires, err := lockReviewAuthority(ctx, tx, in.ProjectKey, in.Credential, false)
		if err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT $1::timestamptz > clock_timestamp()`, expires).Scan(&active); err != nil {
			return err
		}
		if !active {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		var found bool
		out, found, err = readTaskReviewReceipt(ctx, tx, in, actor, fingerprint)
		if err == nil && !found {
			return errUnknownTaskCommit
		}
		return err
	})
	if err == nil {
		return out, nil
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
			return storage.TaskReviewResult{}, err
		}
	}
	return storage.TaskReviewResult{}, keyedCommandError(in.RequestID, errUnknownTaskCommit)
}

func recordTaskReview(ctx context.Context, tx pgx.Tx, in storage.TaskReview, actor reviewActor, now time.Time) (storage.TaskReviewResult, error) {
	out := storage.TaskReviewResult{TaskID: in.TaskID}
	var source, specKey, submitted string
	err := tx.QueryRow(ctx, `SELECT status,source,spec_key,COALESCE(submitted_by,''),submission_revision FROM mantis.tasks
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		in.Tenant, in.Project, in.TaskID).Scan(&out.Status, &source, &specKey, &submitted, &out.Revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return out, err
	}
	if out.Status != "review" || (in.Revision != 0 && in.Revision != out.Revision) {
		return out, claimFault("CONFLICT", "This submission is no longer awaiting review at the inspected version.")
	}
	if submitted == actor.id {
		return out, claimFault("FORBIDDEN", "The submitter cannot review this task.")
	}
	if in.Revision == 0 {
		var prior bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.task_note_timeline WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3
			AND kind IN ('review_approve','review_reject'))`, in.Tenant, in.Project, in.TaskID).Scan(&prior)
		if err != nil {
			return out, err
		}
		if prior {
			return out, claimFault("CONFLICT", "A resubmission requires its current submission revision.")
		}
	}
	if in.Verdict == "approve" {
		err = approveTaskReview(ctx, tx, in.TaskAccess, source, &out)
	} else {
		err = rejectTaskReview(ctx, tx, in.TaskAccess, actor.id, specKey, now, &out)
	}
	if err != nil {
		return out, err
	}
	kind := "review_" + in.Verdict
	note := in.Note
	if note == "" {
		note = "Reviewer verdict: " + in.Verdict
		if actor.owner {
			note = "Owner verdict: " + in.Verdict
		}
	}
	if err := publishLifecycleNote(ctx, tx, in.TaskAccess, actor.id, kind, out.Status, kind, note, now); err != nil {
		return out, err
	}
	detail, err := readTaskInTx(ctx, tx, in.TaskAccess)
	if err == nil {
		out.Task = &detail
	}
	return out, err
}

func approveTaskReview(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, source string, result *storage.TaskReviewResult) error {
	err := tx.QueryRow(ctx, `UPDATE mantis.tasks SET status='done',spec_synced=false,spec_sync_conflict=false,version=version+1
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3 RETURNING status,version`,
		in.Tenant, in.Project, in.TaskID).Scan(&result.Status, &result.Version)
	if err != nil || source != "openspec" {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.writeback_outbox(tenant_id,project_id,task_id,submission_revision) VALUES($1,$2,$3,$4)`,
		in.Tenant, in.Project, in.TaskID, result.Revision)
	return err
}

func rejectTaskReview(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, actor, specKey string, now time.Time, result *storage.TaskReviewResult) error {
	err := tx.QueryRow(ctx, `WITH rejected AS (
		UPDATE mantis.tasks SET status='todo',preferred_agent_id=submitted_by,
			preferred_until=CASE WHEN submitted_by IS NULL THEN NULL ELSE $4::timestamptz END,version=version+1
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3
		RETURNING tenant_id,project_id,id,submission_revision,submitted_by,preferred_until,status,version
	), provenance AS (
		INSERT INTO mantis.scylla_task_credential_provenance
			(tenant_id,project_id,task_id,submission_revision,kind,token_id,valid_until)
		SELECT r.tenant_id,r.project_id,r.id,r.submission_revision,'rework',p.token_id,r.preferred_until
		FROM rejected r JOIN mantis.scylla_task_credential_provenance p
			ON (p.tenant_id,p.project_id,p.task_id,p.submission_revision)=(r.tenant_id,r.project_id,r.id,r.submission_revision)
		JOIN mantis.agent_tokens t ON (t.tenant_id,t.token_id,t.agent_id)=(p.tenant_id,p.token_id,r.submitted_by)
		WHERE p.kind='submission' AND r.preferred_until IS NOT NULL
		ON CONFLICT (tenant_id,project_id,task_id,submission_revision,kind) DO NOTHING
	) SELECT status,version FROM rejected`,
		in.Tenant, in.Project, in.TaskID, now.Add(storage.DefaultTaskPreference)).Scan(&result.Status, &result.Version)
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT t.id,t.status FROM mantis.task_dependencies d
		JOIN mantis.tasks t ON t.tenant_id=d.tenant_id AND t.project_id=d.project_id AND t.id=d.task_id
		WHERE d.tenant_id=$1 AND d.project_id=$2 AND d.prerequisite_id=$3 AND d.enabled AND t.status IN ('doing','review')
		ORDER BY t.id`, in.Tenant, in.Project, in.TaskID)
	if err != nil {
		return err
	}
	type affectedTask struct{ ID, Status string }
	affected, err := pgx.CollectRows(rows, pgx.RowToStructByPos[affectedTask])
	if err != nil {
		return err
	}
	for _, dependent := range affected {
		cursor, err := appendTaskEvent(ctx, tx, in.ProjectKey, dependent.ID, actor, "dependency_reopened", dependent.Status, now)
		if err != nil {
			return err
		}
		child := storage.TaskAccess{ProjectKey: in.ProjectKey, TaskID: dependent.ID}
		if err := insertLifecycleNote(ctx, tx, child, "system", "dependency_reopened",
			"Dependency returned for review: "+specKey, cursor, now); err != nil {
			return err
		}
	}
	return nil
}
