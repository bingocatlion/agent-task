// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ReportRuntimeIdentity(ctx context.Context, tenant, credential string, presence storage.RuntimePresence) (storage.RuntimeIdentityReport, error) {
	if !validTaskText(presence.Machine, presence.Model) || len(presence.Machine) > 128 || len(presence.Model) > 128 {
		return storage.RuntimeIdentityReport{}, claimFault("VALIDATION", "Machine and model must be valid text of at most 128 bytes.")
	}
	hasMetadata := presence != (storage.RuntimePresence{})
	isolation := pgx.RepeatableRead
	if hasMetadata {
		isolation = pgx.ReadCommitted
	}
	var out storage.RuntimeIdentityReport
	run := func(observe bool) error {
		return taskCommandWithIsolation(ctx, s.pool, isolation, func(tx pgx.Tx) error {
			actor, expires, err := lookupRuntimeActor(ctx, tx, tenant, credential)
			if err != nil {
				return err
			}
			out = storage.RuntimeIdentityReport{Actor: actor}
			if actor.Owner {
				return nil
			}
			key := storage.ProjectKey{Tenant: tenant, Project: actor.Project}
			var now time.Time
			if hasMetadata {
				_, now, err = lockRuntimeReadProject(ctx, tx, key, expires)
			} else {
				// Identity and active claims can share a snapshot without blocking
				// a committed presence receipt on the project's next writer.
				now, err = projectReceiptCommandClock(ctx, tx, key, expires, true)
			}
			if err != nil {
				return err
			}
			// Send the remaining statements together after checking the grant
			// and expiry. They still execute in order in the same transaction.
			var batch pgx.Batch
			if observe {
				batch.Queue(observeRuntimeCredentialSQL, tenant, credentialDigest(credential), now,
					now.Add(-storage.AgentCredentialObservationInterval))
			}
			if actor.CredentialPolicy == "" {
				if hasMetadata {
					batch.Queue(setRuntimePresenceMetadataSQL, tenant, actor.ID, presence.Machine, presence.Model)
				}
				batch.Queue(runtimeLegacyRuleReferencesSQL, key.Tenant, key.Project).Query(func(rows pgx.Rows) error {
					var err error
					out.RuleVersions, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuleVersionReference])
					return err
				})
				if actor.Scope != "read" && !actor.Reviewer {
					batch.Queue(runtimeLeaseReferencesSQL, key.Tenant, key.Project, actor.ID, now).Query(func(rows pgx.Rows) error {
						var err error
						out.ActiveClaims, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeLeaseReference])
						return err
					})
				}
			}
			if batch.Len() == 0 {
				return nil
			}
			return tx.SendBatch(ctx, &batch).Close()
		})
	}
	err := run(true)
	if !hasMetadata && returnIsFrozen(err) {
		err = run(false)
	}
	return out, err
}

const observeRuntimeCredentialSQL = `INSERT INTO mantis.agent_token_activity AS old (tenant_id,token_id,last_used_at)
	SELECT tenant_id,token_id,$3 FROM mantis.agent_tokens WHERE tenant_id=$1 AND token_hash=$2
	ON CONFLICT(tenant_id,token_id) DO UPDATE SET last_used_at=EXCLUDED.last_used_at
	WHERE old.last_used_at <= $4`

// Identity metadata can be reported before any heartbeat has taken place.
const setRuntimePresenceMetadataSQL = `INSERT INTO mantis.agent_presence AS p(tenant_id,agent_id,last_heartbeat_at,machine,model)
	VALUES($1,$2,to_timestamp(0),$3,$4) ON CONFLICT(tenant_id,agent_id) DO UPDATE SET
	machine=COALESCE(NULLIF(excluded.machine,''),p.machine),model=COALESCE(NULLIF(excluded.model,''),p.model)`

func setRuntimePresenceMetadata(ctx context.Context, tx pgx.Tx, tenant, agent string, in storage.RuntimePresence) error {
	_, err := tx.Exec(ctx, setRuntimePresenceMetadataSQL, tenant, agent, in.Machine, in.Model)
	return err
}

const runtimeLeaseReferencesSQL = `SELECT t.id,t.attempt,t.lease_generation,t.lease_until,COALESCE(
	(SELECT n.body FROM mantis.task_note_timeline n WHERE n.tenant_id=t.tenant_id AND n.project_id=t.project_id
		AND n.task_id=t.id AND n.kind='review_reject' ORDER BY n.note_id DESC LIMIT 1),'')
	FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.project_id=$2
		AND t.status='doing' AND t.holder_id=$3 AND t.lease_until>$4 AND ` + noOccupation + `
	ORDER BY t.lease_until,t.id`

func (s *Schema) ReadRuntimeTaskResume(ctx context.Context, in storage.TaskAccess) (storage.RuntimeTask, bool, error) {
	var task storage.RuntimeTask
	var held bool
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		held = false
		actor, _, err := runtimeProjectReader(ctx, tx, in.ProjectKey, in.Credential)
		if err != nil {
			return err
		}
		task, err = runtimeTaskInTx(ctx, tx, in)
		if err != nil {
			return err
		}
		task.Checkpoint, err = readLatestCheckpointVersion(ctx, tx, in)
		if err != nil {
			return err
		}
		task.Notes, err = runtimeTaskNotes(ctx, tx, in, storage.ResumeContextNoteLimit+1)
		if err != nil || actor.Owner || actor.Reviewer || actor.Scope == "read" || task.Holder != actor.ID {
			return err
		}
		return tx.QueryRow(ctx, `SELECT t.status='doing' AND t.lease_until>clock_timestamp() AND `+noOccupation+`
			FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3`, in.Tenant, in.Project, in.TaskID).Scan(&held)
	})
	return task, held, err
}
