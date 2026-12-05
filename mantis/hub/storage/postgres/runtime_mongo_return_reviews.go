// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnSubmission struct {
	proof storage.RuntimeArchiveSubmission
	until *time.Time
}

func readMongoReturnReviews(ctx context.Context, tx pgx.Tx, tenant string) (storage.MongoReturnReviews, error) {
	var reviews storage.MongoReturnReviews
	rows, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT t.project_id,t.id,t.submitted_by,t.submission_revision,
		a.token_hash,r.valid_until FROM mantis.tasks t
		JOIN mantis.scylla_task_credential_provenance p
			ON (p.tenant_id,p.project_id,p.task_id,p.submission_revision)=(t.tenant_id,t.project_id,t.id,t.submission_revision)
			AND p.kind='submission'
		JOIN mantis.agent_tokens a ON (a.tenant_id,a.token_id,a.agent_id)=(p.tenant_id,p.token_id,t.submitted_by)
		LEFT JOIN mantis.scylla_task_credential_provenance r
			ON (r.tenant_id,r.project_id,r.task_id,r.submission_revision,r.token_id)=(p.tenant_id,p.project_id,p.task_id,p.submission_revision,p.token_id)
			AND r.kind='rework' AND r.valid_until=t.preferred_until AND t.preferred_agent_id=t.submitted_by
			AND t.status IN ('todo','blocked')
		WHERE t.tenant_id=$1 ORDER BY t.project_id COLLATE "C",t.id COLLATE "C"`, decodeMongoReturnSubmission)
	if err != nil {
		return reviews, err
	}
	appendMongoReturnSubmissions(&reviews, rows)
	reviews.StoredProvenanceRows = int64(len(rows) + len(reviews.Preferences))
	recovered, err := readLegacyMongoReturnRunnerSubmissions(ctx, tx, tenant)
	if err != nil {
		return reviews, err
	}
	reviews.RunnerRecovered = int64(len(recovered))
	appendMongoReturnSubmissions(&reviews, recovered)
	reviews.Writebacks, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT t.project_id,t.change_key,t.id,t.spec_key,
		q.submission_revision,t.fingerprint
		FROM mantis.writeback_outbox q JOIN mantis.tasks t
			ON (q.tenant_id,q.project_id,q.task_id,q.submission_revision)=(t.tenant_id,t.project_id,t.id,t.submission_revision)
		WHERE q.tenant_id=$1 AND t.status='done' AND t.source='openspec' AND NOT t.spec_synced
		ORDER BY t.project_id COLLATE "C",t.change_key COLLATE "C",t.position,t.id COLLATE "C"`,
		pgx.RowToStructByPos[storage.RuntimeArchiveWritebackIntent])
	return reviews, err
}

func decodeMongoReturnSubmission(row pgx.CollectableRow) (mongoReturnSubmission, error) {
	var out mongoReturnSubmission
	p := &out.proof
	err := row.Scan(&p.Project, &p.TaskID, &p.Author, &p.Revision, &p.CredentialDigest, &out.until)
	return out, err
}

func appendMongoReturnSubmissions(reviews *storage.MongoReturnReviews, rows []mongoReturnSubmission) {
	for _, row := range rows {
		p := row.proof
		reviews.Submissions = append(reviews.Submissions, p)
		if row.until != nil {
			reviews.Preferences = append(reviews.Preferences, storage.RuntimeArchivePreference{Project: p.Project, TaskID: p.TaskID,
				AgentID: p.Author, CredentialDigest: p.CredentialDigest, Until: row.until.UTC()})
		}
	}
}

// Older PostgreSQL writers did not record a credential row when a Runner submitted a result.
// The complete claim and review event sequences identify the dispatch that made the current submission.
func readLegacyMongoReturnRunnerSubmissions(ctx context.Context, tx pgx.Tx, tenant string) ([]mongoReturnSubmission, error) {
	return collectMongoReturnRows(ctx, tx, tenant, `WITH missing AS (
		SELECT t.* FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.submission_revision>0 AND t.submitted_by IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM mantis.scylla_task_credential_provenance p
			WHERE (p.tenant_id,p.project_id,p.task_id,p.submission_revision)=(t.tenant_id,t.project_id,t.id,t.submission_revision)
			AND p.kind='submission')
	)
	SELECT t.project_id,t.id,t.submitted_by,t.submission_revision,a.token_hash,
		CASE WHEN t.preferred_agent_id=t.submitted_by AND t.status IN ('todo','blocked') AND EXISTS (
			SELECT 1 FROM mantis.project_events rejected WHERE
			(rejected.tenant_id,rejected.project_id,rejected.task_id)=(t.tenant_id,t.project_id,t.id)
			AND rejected.cursor>handoff.cursor AND rejected.kind='review_reject' AND rejected.status='todo'
		) THEN t.preferred_until END
	FROM missing t
	JOIN LATERAL (
		SELECT e.cursor,e.actor,count(*) OVER () AS revisions
		FROM mantis.project_events e WHERE (e.tenant_id,e.project_id,e.task_id)=(t.tenant_id,t.project_id,t.id)
			AND e.kind='task_handoff' AND e.status='review'
		ORDER BY e.cursor DESC LIMIT 1
	) handoff ON handoff.revisions=t.submission_revision AND handoff.actor=t.submitted_by
	JOIN mantis.task_notes note ON
		(note.tenant_id,note.project_id,note.task_id,note.event_cursor)=(t.tenant_id,t.project_id,t.id,handoff.cursor)
		AND note.kind='runner_result' AND note.author=t.submitted_by
	JOIN LATERAL (
		SELECT count(*) AS total_attempts,
			count(*) FILTER (WHERE e.cursor<handoff.cursor) AS submission_attempt,
			max(e.cursor) FILTER (WHERE e.cursor<handoff.cursor) AS submission_claim
		FROM mantis.project_events e WHERE (e.tenant_id,e.project_id,e.task_id)=(t.tenant_id,t.project_id,t.id)
			AND e.kind='task_claimed' AND e.status='doing'
	) claims ON claims.total_attempts=t.attempt
	JOIN mantis.project_events claim ON (claim.tenant_id,claim.project_id,claim.task_id,claim.cursor)=
		(t.tenant_id,t.project_id,t.id,claims.submission_claim) AND claim.actor=t.submitted_by
	JOIN mantis.runner_dispatches d ON (d.tenant_id,d.project_id,d.task_id,d.attempt,d.agent_id)=
		(t.tenant_id,t.project_id,t.id,claims.submission_attempt,t.submitted_by)
		AND d.status='succeeded' AND d.run_id<>'' AND NOT d.release_pending
	JOIN mantis.agent_tokens a ON (a.tenant_id,a.agent_id,a.token_hash)=(d.tenant_id,d.agent_id,d.credential_digest)
	ORDER BY t.project_id COLLATE "C",t.id COLLATE "C"`, decodeMongoReturnSubmission)
}
