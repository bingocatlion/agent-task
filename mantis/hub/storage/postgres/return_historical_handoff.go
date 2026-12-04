// SPDX-License-Identifier: GPL-3.0-only
package postgres

const returnHandoffHasNativeContinuation = `EXISTS (
	SELECT 1 FROM mantis.command_receipts c
	WHERE (c.tenant_id,c.project_id,c.principal_id,c.request_id)=(h.tenant_id,h.project_id,h.principal_id,h.request_id)
	AND c.kind='handoff-next')`

var returnHistoricalHandoffs = returnProjection{
	"handoff_requests", "agent request_id fingerprint response wants_next next_resolved",
	`SELECT h.principal_id,h.request_id,h.fingerprint,
		CASE
			WHEN jsonb_path_exists(h.body, '$.**.claim_token') THEN NULL
			WHEN h.next_state='sealed' AND NOT EXISTS (
				SELECT 1 FROM mantis.cutover_claim_receipts c
				WHERE (c.tenant_id,c.project_id,c.principal_id,c.request_id)=(h.tenant_id,h.project_id,h.principal_id,h.request_id)
				AND c.kind='handoff-next') THEN NULL
			WHEN h.next_state='lost' THEN (h.body || '{"next_lease_lost":true}'::jsonb)::text
			ELSE h.body::text
		END,
		h.next_state<>'none',(h.next_state<>'pending' OR ` + returnHandoffHasNativeContinuation + `)
	FROM mantis.cutover_handoff_receipts h WHERE h.tenant_id=$1
	ORDER BY h.principal_id,h.request_id`,
}
