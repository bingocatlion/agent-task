// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type cutoverProjection struct {
	target, columns, query string
}

const settledCutoverDispatch = `status IN ('succeeded','failed','cancelled') AND release_pending=0`
const cutoverTaskReceiptKinds = `'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note','save-checkpoint','heartbeat-task'`
const cutoverClaimReceiptKinds = `'claim-task','claim-next','handoff-next'`
const cutoverMemoryReceiptKinds = `'memory-delete','memory-file-sync','memory-file-resolve','` + storage.MemoryFilePinKind + `','` + storage.MemoryFileRetentionKind + `','` + storage.KnowledgeRetentionKind + `','` + storage.MemorySearchRebuildKind + `','` + storage.MemoryWriteKind + `'`
const cutoverDocumentReceiptKinds = "'" + storage.DocumentWriteKind + "'"
const cutoverRepositoryReceiptKinds = "'" + storage.BranchInventoryKind + "'"
const cutoverRepositoryLinkReceiptKinds = "'" + storage.RepositoryLinkKind + "'"
const cutoverRefPolicyReceiptKinds = "'" + storage.RefPolicyKind + "'"
const cutoverGraphPublicationReceiptKinds = "'" + storage.GraphPublicationKind + "'"
const cutoverRuleReceiptKinds = `'report_rule_sync'`
const cutoverRegistrationReceiptKinds = "'" + storage.RegistrationDecisionKind + "','" + storage.RegistrationSubmissionKind + "'"
const cutoverRegistrationClaimKinds = "'" + storage.RegistrationClaimKind + "','" + storage.DirectEnrollmentKind + "'"

const cutoverCredentialRenewalKinds = "'" + storage.CredentialRenewalKind + "'"
const cutoverCredentialRevocationKinds = "'" + storage.CredentialRevocationKind + "'"
const cutoverProjectGrantReceiptKinds = "'" + storage.ProjectGrantKind + "'"
const cutoverCredentialRotationKinds = "'" + storage.CredentialRotationKind + "'"
const cutoverCredentialIssuanceKinds = "'" + storage.CredentialIssuanceKind + "'"
const cutoverAgentCreationKinds = "'" + storage.AgentCreationKind + "'"
const cutoverAgentDeactivationKinds = "'" + storage.AgentDeactivationKind + "'"
const cutoverChecklistReceiptPredicate = "kind='" + storage.ChecklistImportKind + "' OR kind LIKE '" + storage.ChecklistImportPartPrefix + "%'"
const cutoverProvisioningReceiptKinds = "'" + storage.ProjectCreationKind + "','" + storage.EnrollmentIssuanceKind + "'"
const cutoverRuleProjectEditKinds = "'" + storage.RuleBindingWriteKind + "','" + storage.RuleVariablesWriteKind +
	"','" + storage.RuleGrantWriteKind + "','" + storage.RuleOverrideWriteKind + "','" + storage.LegacyRuleBindingKind + "'"

const cutoverRecoveryPreparationKind = "'" + storage.TaskRecoveryPreparationKind + "'"

const cutoverIdentityPresenceKind = "'" + storage.IdentityPresenceReceiptKind + "'"

const cutoverPlanControlKinds = "'" + storage.PlanStageStartKind + "','" + storage.PlanConflictReviewKind + "','" + storage.PlanInlinePreviewKind + "'"

const cutoverGraphBuildKinds = "'" + storage.GraphPrepareKind + "','" + storage.GraphFailureKind + "'"

const cutoverRunnerSettingsKinds = "'" + storage.RunnerBindingWriteKind + "','" + storage.RunnerAutoPolicyWriteKind + "','" + storage.RunnerSettledControlKind + "','" + storage.RunnerEmptyReservationKind + "'"

var cutoverProjections = []cutoverProjection{
	{"projects", "id deps_unblock_on event_cursor rule_display_name rule_variables rule_variables_revision", `SELECT p.id,p.unblock_on,
		COALESCE((SELECT MAX(e.cursor) FROM events e WHERE e.project=p.id),0),CAST(p.rule_name AS BLOB),p.rule_vars,p.rule_vars_revision
		FROM projects p ORDER BY p.id`},
	{"agents", "id name disabled_at home_project", `SELECT id,name,revoked,project FROM agents
		WHERE NOT (id='owner' AND token_hash='return-anchor:owner') ORDER BY id`},
	{"project_grants", "project_id agent_id scope reviewer enabled version", `SELECT project,agent_id,scope,reviewer,enabled,version
		FROM agent_project_access WHERE agent_id NOT IN (SELECT id FROM agents WHERE id='owner' AND token_hash='return-anchor:owner')
		ORDER BY primary_grant DESC,project,agent_id`},
	{"agent_tokens", "token_id agent_id token_hash generation expires_at revoked_at independent label channel project_id permission_policy",
		`SELECT c.token_id,c.agent_id,c.token_hash,c.generation,c.expires,c.revoked,c.independent,c.label,c.channel,
			COALESCE(c.project,a.project),c.permission_policy FROM agent_credentials c JOIN agents a ON a.id=c.agent_id
			ORDER BY c.agent_id,c.generation`},
	{"agent_token_activity", "token_id last_used_at", `SELECT c.token_id,MAX(COALESCE(c.last_used,0),
		CASE WHEN a.token_hash=c.token_hash THEN COALESCE(a.last_used,0) ELSE 0 END)
		FROM agent_credentials c JOIN agents a ON a.id=c.agent_id
		WHERE c.last_used IS NOT NULL OR (a.token_hash=c.token_hash AND a.last_used IS NOT NULL) ORDER BY c.token_id`},
	{"agent_presence", "agent_id last_heartbeat_at machine model", `SELECT id,COALESCE(last_heartbeat,0),machine,model FROM agents
		WHERE last_heartbeat IS NOT NULL OR machine<>'' OR model<>'' ORDER BY id`},
	{"agent_enrollments", "project_id code_hash scope approval_required expires_at used_at",
		`SELECT project,code_hash,scope,approval_required,expires,used FROM enrollments ORDER BY project,code_hash`},
	{"agent_registrations", "project_id registration_id name scope proof_hash state created_at expires_at updated_at",
		`SELECT project,id,name,scope,proof_hash,state,created,expires,updated FROM agent_registrations ORDER BY project,id`},
	{"repository_bindings", "project_id id remote openspec_root", `SELECT project,id,remote,openspec_root FROM repository_bindings ORDER BY project,id`},
	{"repository_branch_inventories", "project_id repository_id version default_branch branches observed_at",
		`SELECT b.project,i.repository_id,i.version,i.default_branch,i.refs_json,i.observed_at
		FROM repository_branch_inventories i JOIN repository_bindings b ON b.id=i.repository_id ORDER BY b.project,i.repository_id`},
	{"repository_ref_policies", "project_id repository_id version mode",
		`SELECT b.project,p.repository_id,p.version,p.mode FROM repository_ref_policies p JOIN repository_bindings b ON b.id=p.repository_id
		ORDER BY b.project,p.repository_id`},
	{"repository_ref_grants", "project_id repository_id agent_id branch",
		`SELECT b.project,g.repository_id,g.agent_id,g.branch FROM repository_ref_grants g JOIN repository_bindings b ON b.id=g.repository_id
		ORDER BY b.project,g.repository_id,g.agent_id,g.branch`},
	{"plans", "project_id change_key goal updated_at", `SELECT project,change_key,goal,updated FROM plans ORDER BY project,change_key`},
	{"plan_sources", "project_id change_key repository_id source_sha256", `SELECT project,change_key,repository_id,source_sha256
		FROM plans WHERE repository_id IS NOT NULL ORDER BY project,change_key`},
	{"tasks", "project_id id change_key spec_key title fingerprint source position priority human_only status version attempt lease_generation submitted_by preferred_agent_id preferred_until labels submission_revision spec_synced spec_sync_conflict description",
		`SELECT project,id,change_key,spec_key,title,fingerprint,source,position,priority,human_only,status,version,attempt,lease_generation,submitted_by,
			preferred_agent,preferred_until,labels,COALESCE(return_submission_revision,CASE WHEN status IN ('review','done') THEN attempt ELSE 0 END),spec_synced,spec_sync_conflict,description FROM tasks ORDER BY project,id`},
	{"task_dependencies", "project_id task_id prerequisite_id enabled source", `SELECT t.project,d.task_id,d.prerequisite,d.enabled,d.source
		FROM task_deps d JOIN tasks t ON t.id=d.task_id ORDER BY t.project,d.task_id,d.prerequisite`},
	{"task_lease_recoveries", "project_id task_id lease_generation recovery_digest expires_at consumed",
		`SELECT t.project,r.task_id,r.generation,r.recovery_hash,r.expires,r.consumed
		 FROM task_lease_recoveries r JOIN tasks t ON t.id=r.task_id ORDER BY t.project,r.task_id`},
	{"project_events", "project_id cursor task_id actor kind status created_at", `SELECT project,cursor,task_id,actor,kind,status,created
		FROM events ORDER BY project,cursor`},
	{"writeback_outbox", "project_id task_id submission_revision", `SELECT t.project,w.task_id,w.submission_revision FROM writeback_outbox w
		JOIN tasks t ON t.id=w.task_id ORDER BY t.project,w.task_id`},
	{"imported_task_notes", "project_id note_id task_id author kind body created_at", `SELECT t.project,n.seq,n.task_id,n.author,n.kind,n.body,n.created
		FROM task_notes n JOIN tasks t ON t.id=n.task_id ORDER BY t.project,n.seq`},
	{"task_checkpoint_versions", "project_id task_id version author_id payload saved_at", `SELECT t.project,s.task_id,s.version,s.author,s.payload,s.updated
		FROM task_snapshot_versions s JOIN tasks t ON t.id=s.task_id ORDER BY t.project,s.task_id,s.version`},
	{"task_checkpoints", "project_id task_id author_id payload saved_at", `SELECT t.project,s.task_id,s.author,s.payload,s.updated
		FROM snapshots s JOIN tasks t ON t.id=s.task_id ORDER BY t.project,s.task_id`},
	{"cutover_review_receipts", "project_id principal_id request_id fingerprint body",
		`SELECT project,principal,request_id,fingerprint,CAST(body AS TEXT) FROM command_receipts WHERE kind='review-task'
		UNION ALL SELECT project,actor,request_id,fingerprint,response FROM review_requests old WHERE NOT EXISTS (
			SELECT 1 FROM command_receipts r WHERE r.project=old.project AND r.principal=old.actor AND r.kind='review-task' AND r.request_id=old.request_id)
		ORDER BY 1,2,3`},
	{"cutover_task_receipts", "project_id principal_id kind request_id fingerprint body",
		`SELECT project,principal,kind,request_id,fingerprint,CAST(body AS TEXT) FROM command_receipts
		WHERE kind IN (` + cutoverTaskReceiptKinds + `)
		UNION ALL SELECT project,actor,'create-tasks',request_id,fingerprint,response FROM task_create_receipts old WHERE NOT EXISTS (
			SELECT 1 FROM command_receipts r WHERE r.project=old.project AND r.principal=old.actor AND r.kind='create-tasks' AND r.request_id=old.request_id)
		UNION ALL SELECT project,actor,'release-task',request_id,fingerprint,response FROM task_release_receipts old WHERE NOT EXISTS (
			SELECT 1 FROM command_receipts r WHERE r.project=old.project AND r.principal=old.actor AND r.kind='release-task' AND r.request_id=old.request_id)
		ORDER BY 1,2,3,4`},
	{"cutover_claim_receipts", "project_id principal_id kind request_id fingerprint credential_fingerprint body",
		`SELECT project,principal,kind,request_id,fingerprint,credential_fingerprint,body FROM command_receipts
		WHERE kind IN (` + cutoverClaimReceiptKinds + `) ORDER BY project,principal,kind,request_id`},
	{"cutover_handoff_receipts", "project_id principal_id request_id fingerprint body next_state",
		`SELECT t.project,h.agent,h.request_id,h.fingerprint,json_remove(h.response,'$.next','$.next_lease_lost'),
		CASE WHEN h.wants_next=0 THEN 'none'
			 WHEN json_type(h.response,'$.next')='object' OR json_extract(h.response,'$.next_lease_lost')=1 THEN 'lost'
			 WHEN EXISTS (SELECT 1 FROM command_receipts r WHERE r.project=t.project AND r.principal=h.agent
				AND r.kind='handoff-next' AND r.request_id=h.request_id) THEN 'sealed'
			 WHEN h.next_resolved=0 THEN 'pending'
			 ELSE 'empty' END
		FROM handoff_requests h LEFT JOIN tasks t ON t.id=json_extract(h.response,'$.task.id')
		ORDER BY t.project,h.agent,h.request_id`},
	{"runner_bindings", "project_id id base_url platform_project workflow_id runner_id enabled version",
		`SELECT project,id,base_url,platform_project,workflow_id,runner_id,enabled,version FROM dispatch_bindings ORDER BY project,id`},
	{"runner_auto_policies", "project_id binding_id binding_version agent_id enabled version",
		`SELECT project,binding_id,binding_version,agent_id,enabled,1 FROM auto_dispatch_policies ORDER BY project`},
	{"runner_dispatches", "project_id request_id task_id attempt lease_generation agent_id credential_digest fingerprint dispatch_key target execution_input input_digest run_id status cancel_requested automatic sqlite_cutover",
		`SELECT project,request_id,task_id,attempt,0,agent_id,COALESCE(credential_hash,''),fingerprint,
			NULLIF(dispatch_key,''),COALESCE(NULLIF(target_snapshot,''),'null'),execution_input,input_digest,run_id,status,cancel_requested,automatic,1
			FROM dispatches WHERE ` + settledCutoverDispatch + ` ORDER BY project,request_id`},
}

// ProjectCutoverImage exposes the normalized rows of an audited immutable
// SQLite image and counts additional source tables that still need mapping.
func ProjectCutoverImage(ctx context.Context, db *sql.DB, tenant, sourceKeyFile, graphDir string) (storage.CutoverImage, error) {
	var version int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := requireManagedConsoleCutoverSupport(ctx, db, version); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := requireTaskHierarchyCutoverSupport(ctx, db, version); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := requireTaskLinkCutoverSupport(ctx, db, version); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := requireTaskQuestionCutoverSupport(ctx, db, version); err != nil {
		return storage.CutoverImage{}, err
	}
	if version >= 62 {
		var staged bool
		if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM mvp_stages)").Scan(&staged); err != nil {
			return storage.CutoverImage{}, err
		}
		if staged {
			return storage.CutoverImage{}, errors.New("target does not yet support MVP stages")
		}
	}
	if version >= 61 {
		var instances bool
		if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM session_instances)").Scan(&instances); err != nil {
			return storage.CutoverImage{}, err
		}
		if instances {
			return storage.CutoverImage{}, errors.New("target does not yet support SQLite session instance history")
		}
	}
	projections := cutoverProjections
	if version < cutoverReturnStageVersion || version >= 47 {
		projections = append([]cutoverProjection(nil), projections...)
		for i, projection := range projections {
			if version < cutoverReturnStageVersion && projection.target == "tasks" {
				projections[i].query = strings.Replace(projection.query, "COALESCE(return_submission_revision,CASE WHEN status IN ('review','done') THEN attempt ELSE 0 END)",
					"CASE WHEN status IN ('review','done') THEN attempt ELSE 0 END", 1)
			}
			if version >= 47 {
				projections[i] = preciseRunnerProjection(projections[i])
			}
			if version >= 51 && projection.target == "cutover_handoff_receipts" {
				projections[i].query = strings.Replace(projection.query, "WHEN h.next_resolved=0 THEN 'pending'", `WHEN h.next_resolved=0 OR EXISTS (
					SELECT 1 FROM return_postgres_claim_receipts r WHERE r.project=t.project AND r.principal=h.agent
					AND r.kind='handoff-next' AND r.request_id=h.request_id) THEN 'pending'`, 1)
			}
		}
	}
	if version >= 47 {
		var foreignTenant bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM dispatches WHERE return_postgres_tenant<>'' AND return_postgres_tenant<>?)`, tenant).
			Scan(&foreignTenant); err != nil {
			return storage.CutoverImage{}, err
		}
		if foreignTenant {
			return storage.CutoverImage{}, errors.New("native Runner receipt fingerprints require the original PostgreSQL tenant")
		}
	}
	owner := cutoverTables(db, tenant, []cutoverProjection{
		{"cutover_owner", "id name", `SELECT 'owner','Owner'`},
	})
	owner[0].Relation = "agents"
	runnerReceipts, hasRunnerTerminal, err := runnerTerminalCutoverReceiptTable(ctx, db, tenant)
	if err != nil {
		return storage.CutoverImage{}, err
	}
	if hasRunnerTerminal {
		projections = runnerTerminalCutoverProjection(projections)
	}
	image := storage.CutoverImage{Tables: append(owner, cutoverTables(db, tenant, projections)...),
		GraphLinks: cutoverTables(db, tenant, cutoverGraphLinks)}
	if hasRunnerTerminal {
		image.Tables = append(image.Tables, runnerReceipts)
	}
	image.Tables = append(image.Tables,
		cutoverCommandReceipts(db, tenant, "memory_command_receipts", cutoverMemoryReceiptKinds),
		cutoverCommandReceipts(db, tenant, "document_command_receipts", cutoverDocumentReceiptKinds),
		cutoverCommandReceipts(db, tenant, "repository_command_receipts", cutoverRepositoryReceiptKinds),
		cutoverCommandReceipts(db, tenant, "repository_link_receipts", cutoverRepositoryLinkReceiptKinds),
		cutoverCommandReceipts(db, tenant, "repository_ref_policy_receipts", cutoverRefPolicyReceiptKinds),
		cutoverCommandReceipts(db, tenant, "graph_publication_receipts", cutoverGraphPublicationReceiptKinds),
		cutoverCommandReceipts(db, tenant, "registration_command_receipts", cutoverRegistrationReceiptKinds),
		cutoverCommandReceipts(db, tenant, "registration_claim_receipts", cutoverRegistrationClaimKinds),
		cutoverCommandReceipts(db, tenant, "credential_renewal_receipts", cutoverCredentialRenewalKinds),
		cutoverCommandReceipts(db, tenant, "credential_revocation_receipts", cutoverCredentialRevocationKinds),
		cutoverCommandReceipts(db, tenant, "project_grant_receipts", cutoverProjectGrantReceiptKinds),
		cutoverCommandReceipts(db, tenant, "credential_rotation_receipts", cutoverCredentialRotationKinds),
		cutoverCommandReceipts(db, tenant, "credential_issuance_receipts", cutoverCredentialIssuanceKinds),
		cutoverCommandReceipts(db, tenant, "agent_creation_receipts", cutoverAgentCreationKinds),
		cutoverCommandReceipts(db, tenant, "agent_deactivation_receipts", cutoverAgentDeactivationKinds),
		cutoverFilteredCommandReceipts(db, tenant, "checklist_import_receipts", cutoverChecklistReceiptPredicate),
		cutoverCommandReceipts(db, tenant, "provisioning_receipts", cutoverProvisioningReceiptKinds),
		cutoverCommandReceipts(db, tenant, "rule_project_edit_receipts", cutoverRuleProjectEditKinds))
	var hasIdentityPresenceReceipts bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind IN (`+cutoverIdentityPresenceKind+`))`).Scan(&hasIdentityPresenceReceipts); err != nil {
		return storage.CutoverImage{}, err
	}
	if hasIdentityPresenceReceipts {
		image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "identity_presence_receipts", cutoverIdentityPresenceKind))
	}
	var hasRunnerSettingsReceipts bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind IN (`+cutoverRunnerSettingsKinds+`))`).Scan(&hasRunnerSettingsReceipts); err != nil {
		return storage.CutoverImage{}, err
	}
	if hasRunnerSettingsReceipts {
		image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "runner_settings_receipts", cutoverRunnerSettingsKinds))
	}
	var hasGraphBuildReceipts bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind IN (`+cutoverGraphBuildKinds+`))`).Scan(&hasGraphBuildReceipts); err != nil {
		return storage.CutoverImage{}, err
	}
	if hasGraphBuildReceipts {
		image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "graph_build_receipts", cutoverGraphBuildKinds))
	}
	var hasPlanControlReceipts bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind IN (`+cutoverPlanControlKinds+`))`).Scan(&hasPlanControlReceipts); err != nil {
		return storage.CutoverImage{}, err
	}
	if hasPlanControlReceipts {
		image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "plan_control_receipts", cutoverPlanControlKinds))
	}
	var hasRecoveryReceipts bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM command_receipts WHERE kind=`+cutoverRecoveryPreparationKind+`)`).Scan(&hasRecoveryReceipts); err != nil {
		return storage.CutoverImage{}, err
	}
	if hasRecoveryReceipts {
		image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "task_recovery_preparation_receipts", cutoverRecoveryPreparationKind))
	}
	image.Deferred, err = deferredCutoverTables(ctx, db)
	if err != nil {
		return storage.CutoverImage{}, err
	}
	content, err := auditCutoverSourceContent(ctx, db, sourceKeyFile, graphDir)
	if err != nil {
		return storage.CutoverImage{}, err
	}
	// The target records its own key tags as it reseals content.
	delete(image.Deferred, "hub_content_identity")
	delete(image.Deferred, "hub_content_keys")
	if image.Deferred["documents"] > 0 {
		image.OpenDocuments = func(ctx context.Context) (storage.CutoverDocuments, error) {
			return openCutoverDocuments(ctx, db, content)
		}
		delete(image.Deferred, "documents")
	}
	if image.Deferred["repository_graph_snapshots"] > 0 {
		image.OpenGraphs = func(ctx context.Context) (storage.CutoverGraphs, error) {
			return openCutoverGraphs(ctx, db, content, graphDir)
		}
		delete(image.Deferred, "repository_graph_snapshots")
	}
	if err := projectCutoverPlans(ctx, db, tenant, content, &image, version); err != nil {
		return storage.CutoverImage{}, err
	}
	projectCutoverMemory(db, tenant, content, &image)
	projectCutoverWriteback(db, tenant, &image)
	projectCutoverRules(db, tenant, &image, version)
	if err := projectCutoverPostgresReceipts(ctx, db, tenant, &image, version); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := projectCutoverPostgresClaims(ctx, db, tenant, &image); err != nil {
		return storage.CutoverImage{}, err
	}
	if err := projectCutoverPostgresHandoffs(ctx, db, tenant, &image); err != nil {
		return storage.CutoverImage{}, err
	}
	return image, nil
}

func preciseRunnerProjection(projection cutoverProjection) cutoverProjection {
	switch projection.target {
	case "runner_auto_policies":
		projection.query = strings.Replace(projection.query, "agent_id,enabled,1", "agent_id,enabled,version", 1)
	case "runner_dispatches":
		projection.columns += " auto_policy_version"
		projection.query = strings.Replace(projection.query, "attempt,0,agent_id", "attempt,return_lease_generation,agent_id", 1)
		projection.query = strings.Replace(projection.query, "cancel_requested,automatic,1", "cancel_requested,automatic,(return_postgres_tenant=''),return_auto_policy_version", 1)
	}
	return projection
}

func cutoverCommandReceipts(db *sql.DB, tenant, batch, kinds string) storage.CutoverTable {
	return cutoverFilteredCommandReceipts(db, tenant, batch, "kind IN ("+kinds+")")
}

func cutoverFilteredCommandReceipts(db *sql.DB, tenant, batch, predicate string) storage.CutoverTable {
	table := cutoverTables(db, tenant, []cutoverProjection{{batch,
		"project_id principal_id kind request_id fingerprint credential_fingerprint body",
		`SELECT project,principal,kind,request_id,fingerprint,credential_fingerprint,body FROM command_receipts
		WHERE ` + predicate + ` ORDER BY project,principal,kind,request_id`}})[0]
	table.Relation = "command_receipts"
	return table
}

func cutoverTables(db *sql.DB, tenant string, projections []cutoverProjection) []storage.CutoverTable {
	tables := make([]storage.CutoverTable, 0, len(projections))
	for _, projection := range projections {
		columns := strings.Fields(projection.columns)
		tables = append(tables, storage.CutoverTable{Name: projection.target, Relation: projection.target, Columns: append([]string{"tenant_id"}, columns...),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				rows, err := db.QueryContext(ctx, projection.query)
				if err != nil {
					return nil, err
				}
				return &cutoverRows{Rows: rows, tenant: tenant, columns: columns}, nil
			}})
	}
	return tables
}

func deferredCutoverTables(ctx context.Context, db *sql.DB) (map[string]int64, error) {
	objects, err := schemaObjects(ctx, db)
	if err != nil {
		return nil, err
	}
	copied := map[string]bool{"projects": true, "agents": true, "agent_project_grants": true, "agent_credentials": true,
		"enrollments": true, "agent_registrations": true, "task_lease_recoveries": true,
		"repository_bindings": true, "plans": true, "tasks": true, "task_deps": true, "events": true, "writeback_outbox": true,
		"schema_migrations": true, "storage_cutover": true, "storage_cutover_seal": true, "storage_return_stage": true, "storage_return_activation": true,
		"return_event_origins": true, "task_notes": true, "task_snapshot_versions": true,
		"snapshots": true, "review_requests": true, "dispatch_bindings": true, "auto_dispatch_policies": true,
		"task_create_receipts": true, "task_release_receipts": true, "handoff_requests": true,
		"repository_branch_inventories": true, "repository_ref_policies": true, "repository_ref_grants": true,
		"repository_graph_builds": true, "repository_graph_targets": true}
	deferred := map[string]int64{}
	for _, object := range objects {
		if object.kind != "table" || copied[object.name] {
			continue
		}
		var count int64
		query := `SELECT count(*) FROM ` + quoteCutoverName(object.name)
		if object.name == "command_receipts" {
			query += ` WHERE kind NOT IN ('review-task',` + cutoverTaskReceiptKinds + `,` + cutoverClaimReceiptKinds + `,` +
				cutoverMemoryReceiptKinds + `,` + cutoverDocumentReceiptKinds + `,` + cutoverRepositoryReceiptKinds + `,` + cutoverRepositoryLinkReceiptKinds + `,` +
				cutoverRefPolicyReceiptKinds + `,` + cutoverGraphPublicationReceiptKinds + `,` + cutoverRuleReceiptKinds + `,` + cutoverRegistrationReceiptKinds + `,` +
				cutoverRegistrationClaimKinds + `,` + cutoverCredentialRenewalKinds + `,` + cutoverCredentialRevocationKinds + `,` +
				cutoverProjectGrantReceiptKinds + `,` + cutoverCredentialRotationKinds + `,` + cutoverCredentialIssuanceKinds + `,` + cutoverAgentCreationKinds + `,` +
				cutoverAgentDeactivationKinds + `,` + cutoverIdentityPresenceKind + `,` + cutoverProvisioningReceiptKinds + `,` + cutoverRuleProjectEditKinds + `,` + cutoverRunnerSettingsKinds + `,` + cutoverGraphBuildKinds + `,` + cutoverPlanControlKinds + `,` + cutoverRecoveryPreparationKind + `)` +
				` AND NOT (` + cutoverChecklistReceiptPredicate + `) AND kind<>` + cutoverRunnerTerminalKind
		}
		if object.name == "dispatches" {
			query += " WHERE NOT (" + settledCutoverDispatch + ")"
		}
		if object.name == "repository_graph_objects" {
			query += ` WHERE legacy_cleanup_required=1 OR NOT EXISTS(SELECT 1 FROM repository_graph_snapshots s
				WHERE s.repository_id=repository_graph_objects.repository_id AND s.content_sha256=repository_graph_objects.content_sha256)`
		}
		if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil {
			return nil, fmt.Errorf("count source relation %q: %w", object.name, err)
		}
		if count > 0 {
			deferred[object.name] = count
		}
	}
	return deferred, nil
}

type cutoverRows struct {
	*sql.Rows
	tenant  string
	columns []string
}

func (r *cutoverRows) Values() ([]any, error) {
	values := make([]any, len(r.columns)+1)
	values[0] = r.tenant
	targets := make([]any, len(r.columns))
	for i := range targets {
		targets[i] = &values[i+1]
	}
	if err := r.Scan(targets...); err != nil {
		return nil, err
	}
	for i, column := range r.columns {
		var err error
		values[i+1], err = normalizeCutoverValue(column, values[i+1])
		if err != nil {
			return nil, err
		}
	}
	return values, nil
}

func normalizeCutoverValue(column string, value any) (any, error) {
	if column == "rule_display_name" || column == "notes" {
		if raw, ok := value.([]byte); ok {
			return append([]byte{}, raw...), nil
		}
		if value == nil {
			return []byte{}, nil
		}
	}
	if value == nil {
		return nil, nil
	}
	switch column {
	case "disabled_at", "expires_at", "revoked_at", "last_used_at", "last_heartbeat_at", "updated_at", "created_at", "preferred_until", "saved_at", "observed_at",
		"last_seen", "reviewed_at", "deleted_at", "resolved_at", "synced_at", "used_at":
		if ms, ok := value.(int64); ok {
			return time.UnixMilli(ms).UTC(), nil
		}
	case "reviewer", "enabled", "independent", "human_only", "spec_synced", "spec_sync_conflict", "cancel_requested", "automatic",
		"sqlite_cutover", "is_global", "approval_required", "consumed":
		switch v := value.(type) {
		case bool:
			return v, nil
		case int64:
			if v == 0 || v == 1 {
				return v == 1, nil
			}
		}
	case "labels":
		if raw, ok := value.(string); ok {
			labels := []string{}
			if err := json.Unmarshal([]byte(raw), &labels); err == nil && labels != nil {
				return labels, nil
			}
		}
	default:
		return value, nil
	}
	return nil, errors.New("invalid source value for cutover field " + column)
}
