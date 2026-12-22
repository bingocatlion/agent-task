// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnRegistrationReceiptPredicate = "kind IN ('" + storage.RegistrationDecisionKind + "','" + storage.RegistrationSubmissionKind + "')"
const returnRegistrationClaimReceiptPredicate = "kind IN ('" + storage.RegistrationClaimKind + "','" + storage.DirectEnrollmentKind + "')"
const returnCredentialRenewalReceiptPredicate = "kind='" + storage.CredentialRenewalKind + "'"
const returnCredentialRevocationReceiptPredicate = "kind='" + storage.CredentialRevocationKind + "'"
const returnProjectGrantReceiptPredicate = "kind='" + storage.ProjectGrantKind + "'"
const returnCredentialRotationReceiptPredicate = "kind='" + storage.CredentialRotationKind + "'"
const returnCredentialIssuanceReceiptPredicate = "kind='" + storage.CredentialIssuanceKind + "'"
const returnAgentCreationReceiptPredicate = "kind='" + storage.AgentCreationKind + "'"
const returnIdentityPresenceReceiptPredicate = "kind='" + storage.IdentityPresenceReceiptKind + "'"
const returnAgentDeactivationReceiptPredicate = "kind='" + storage.AgentDeactivationKind + "'"
const returnChecklistImportReceiptPredicate = "(kind='" + storage.ChecklistImportKind + "' OR kind LIKE '" + storage.ChecklistImportPartPrefix + "%')"
const returnProvisioningReceiptPredicate = "kind IN ('" + storage.ProjectCreationKind + "','" + storage.EnrollmentIssuanceKind + "')"
const returnRunnerSettingsReceiptPredicate = "kind IN ('" + storage.RunnerBindingWriteKind + "','" + storage.RunnerAutoPolicyWriteKind + "','" + storage.RunnerSettledControlKind + "','" + storage.RunnerEmptyReservationKind + "')"
const returnRuleProjectEditReceiptPredicate = "kind IN ('" + storage.RuleBindingWriteKind + "','" + storage.RuleVariablesWriteKind +
	"','" + storage.RuleGrantWriteKind + "','" + storage.RuleOverrideWriteKind + "','" + storage.LegacyRuleBindingKind + "')"
const returnDocumentReceiptPredicate = "kind='" + storage.DocumentWriteKind + "'"
const returnRepositoryReceiptPredicate = "kind='" + storage.BranchInventoryKind + "'"
const returnRepositoryLinkReceiptPredicate = "kind='" + storage.RepositoryLinkKind + "'"
const returnRefPolicyReceiptPredicate = "kind='" + storage.RefPolicyKind + "'"
const returnRecoveryPreparationPredicate = "kind='" + storage.TaskRecoveryPreparationKind + "'"

const returnPlanControlReceiptPredicate = "kind IN ('" + storage.PlanStageStartKind + "','" + storage.PlanConflictReviewKind + "','" + storage.PlanInlinePreviewKind + "')"
const returnGraphBuildReceiptPredicate = "kind IN ('" + storage.GraphPrepareKind + "','" + storage.GraphFailureKind + "')"
const returnGraphPublicationReceiptPredicate = "kind='" + storage.GraphPublicationKind + "'"

type returnProjection struct {
	table, columns, query string
}

const returnAgents = `WITH source_agents AS (
	SELECT a.*,COALESCE(a.home_project,(SELECT min(g.project_id) FROM mantis.project_grants g
		WHERE g.tenant_id=a.tenant_id AND g.agent_id=a.id AND NOT g.is_owner),
		(SELECT min(p.id) FROM mantis.projects p WHERE p.tenant_id=a.tenant_id)) AS home
	FROM mantis.agents a WHERE a.tenant_id=$1
)`

var returnProjections = []returnProjection{
	{"projects", "id unblock_on rule_name rule_vars rule_vars_revision", `SELECT id,deps_unblock_on,rule_display_name,rule_variables::text,rule_variables_revision
		FROM mantis.projects WHERE tenant_id=$1 ORDER BY id`},
	{"agents", "id project name token_hash expires revoked scope last_used machine model last_heartbeat reviewer home_grant_version home_grant_enabled", returnAgents + `
		SELECT a.id,a.home,a.name,COALESCE(primary_token.token_hash,'return-anchor:'||a.id),COALESCE(primary_token.expires_at,to_timestamp(0)),
			CASE WHEN o.agent_id IS NOT NULL THEN to_timestamp(0) ELSE a.disabled_at END,COALESCE(g.scope,'read'),u.last_used_at,
			COALESCE(p.machine,''),COALESCE(p.model,''),p.last_heartbeat_at,COALESCE(g.reviewer,false),COALESCE(g.version,1),COALESCE(g.enabled,false)
		FROM source_agents a LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id)=(a.tenant_id,a.id)
		LEFT JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id,g.project_id)=(a.tenant_id,a.id,a.home) AND NOT g.is_owner
		LEFT JOIN LATERAL (SELECT t.token_id,t.token_hash,t.expires_at FROM mantis.agent_tokens t
			WHERE (t.tenant_id,t.agent_id)=(a.tenant_id,a.id) AND NOT t.independent AND o.agent_id IS NULL
			AND COALESCE(t.project_id,a.home_project) IS NOT NULL ORDER BY t.generation DESC LIMIT 1) primary_token ON true
		LEFT JOIN mantis.agent_presence p ON (p.tenant_id,p.agent_id)=(a.tenant_id,a.id)
		LEFT JOIN mantis.agent_token_activity u ON (u.tenant_id,u.token_id)=(a.tenant_id,primary_token.token_id)
		WHERE a.home IS NOT NULL ORDER BY a.id`},
	{"agent_project_grants", "agent_id project scope reviewer enabled version", returnAgents + `
		SELECT g.agent_id,g.project_id,g.scope,g.reviewer,g.enabled,g.version FROM mantis.project_grants g
		JOIN source_agents a ON (a.tenant_id,a.id)=(g.tenant_id,g.agent_id)
		WHERE NOT g.is_owner AND g.project_id<>a.home ORDER BY g.agent_id,g.project_id`},
	{"agent_credentials", "token_id agent_id token_hash generation expires revoked independent label last_used channel project permission_policy", `SELECT t.token_id,t.agent_id,t.token_hash,t.generation,t.expires_at,t.revoked_at,
		t.independent,t.label,u.last_used_at,t.channel,COALESCE(t.project_id,a.home_project),t.permission_policy
		FROM mantis.agent_tokens t JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
		LEFT JOIN mantis.agent_token_activity u ON (u.tenant_id,u.token_id)=(t.tenant_id,t.token_id)
		LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id)=(t.tenant_id,t.agent_id)
		WHERE t.tenant_id=$1 AND o.agent_id IS NULL AND COALESCE(t.project_id,a.home_project) IS NOT NULL ORDER BY t.agent_id,t.generation`},
	{"enrollments", "project code_hash scope approval_required expires used", `SELECT project_id,code_hash,scope,approval_required,expires_at,used_at
		FROM mantis.agent_enrollments WHERE tenant_id=$1 ORDER BY code_hash`},
	{"agent_registrations", "project id name scope proof_hash state created expires updated", `SELECT project_id,registration_id,name,scope,proof_hash,state,created_at,expires_at,updated_at
		FROM mantis.agent_registrations WHERE tenant_id=$1 ORDER BY project_id,registration_id`},
	{"repository_bindings", "project id remote openspec_root", `SELECT project_id,id,remote,openspec_root FROM mantis.repository_bindings
		WHERE tenant_id=$1 ORDER BY project_id,id`},
	{"repository_branch_inventories", "repository_id version default_branch refs_json observed_at", `SELECT repository_id,version,default_branch,branches::text,observed_at
		FROM mantis.repository_branch_inventories WHERE tenant_id=$1 ORDER BY repository_id`},
	{"repository_ref_policies", "repository_id version mode", `SELECT repository_id,version,mode
		FROM mantis.repository_ref_policies WHERE tenant_id=$1 ORDER BY repository_id`},
	{"repository_ref_grants", "repository_id agent_id branch", `SELECT repository_id,agent_id,branch
		FROM mantis.repository_ref_grants WHERE tenant_id=$1 ORDER BY repository_id,agent_id,branch`},
	{"plans", "project change_key goal updated repository_id source_sha256 import_version", `SELECT p.project_id,p.change_key,p.goal,p.updated_at,s.repository_id,COALESCE(s.source_sha256,''),p.import_version
		FROM mantis.plans p LEFT JOIN mantis.plan_sources s USING(tenant_id,project_id,change_key)
		WHERE p.tenant_id=$1 ORDER BY p.project_id,p.change_key`},
	{"tasks", "project id change_key spec_key title fingerprint source position priority human_only status version attempt lease_generation submitted_by preferred_agent preferred_until labels return_submission_revision spec_synced spec_sync_conflict description", `SELECT project_id,id,change_key,spec_key,title,fingerprint,source,position,priority,human_only,status,version,attempt,
		lease_generation,submitted_by,preferred_agent_id,preferred_until,array_to_json(labels)::text,submission_revision,spec_synced,spec_sync_conflict,description
		FROM mantis.tasks WHERE tenant_id=$1 ORDER BY project_id,id`},
	{"task_deps", "task_id prerequisite enabled source", `SELECT task_id,prerequisite_id,enabled,source
		FROM mantis.task_dependencies WHERE tenant_id=$1 ORDER BY project_id,task_id,prerequisite_id`},
	{"task_lease_recoveries", "task_id generation recovery_hash expires consumed", `SELECT task_id,lease_generation,recovery_digest,expires_at,consumed
		FROM mantis.task_lease_recoveries WHERE tenant_id=$1 ORDER BY project_id,task_id`},
	{"events", "cursor project task_id actor kind status created", `SELECT row_number() OVER(ORDER BY project_id,cursor),project_id,task_id,actor,kind,status,created_at
		FROM mantis.project_events WHERE tenant_id=$1 ORDER BY project_id,cursor`},
	{"return_event_origins", "project source_cursor cursor", `SELECT project_id,cursor,row_number() OVER(ORDER BY project_id,cursor)
		FROM mantis.project_events WHERE tenant_id=$1 ORDER BY project_id,cursor`},
	{"task_notes", "seq task_id author kind body created", `SELECT row_number() OVER(ORDER BY project_id,note_id,task_id),task_id,author,kind,body,created_at
		FROM mantis.task_note_timeline WHERE tenant_id=$1 ORDER BY project_id,note_id,task_id`},
	{"snapshots", "task_id author payload updated", `SELECT task_id,author_id,payload::text,saved_at
		FROM mantis.task_checkpoints WHERE tenant_id=$1 ORDER BY project_id,task_id`},
	{"task_snapshot_versions", "task_id version author payload updated", `SELECT task_id,version,author_id,payload::text,saved_at
		FROM mantis.task_checkpoint_versions WHERE tenant_id=$1 ORDER BY project_id,task_id,version`},
	{"writeback_outbox", "task_id submission_revision", `SELECT task_id,submission_revision FROM mantis.writeback_outbox
		WHERE tenant_id=$1 ORDER BY project_id,task_id`},
	{"rules", "slug version body author created", `SELECT slug,version,body,author,created_at
		FROM mantis.rules WHERE tenant_id=$1 ORDER BY slug,version`},
	{"rule_bindings", "project slug version position", `SELECT project_id,slug,version,position
		FROM mantis.rule_bindings WHERE tenant_id=$1 ORDER BY project_id,position,slug`},
}

// ReadReturnImage accepts an original frozen database or its verified read-only native restore.
func (s *Schema) ReadReturnImage(ctx context.Context, tenant, sourceID, id string, epoch int64, consume func(storage.ReturnImage) error) error {
	if !identifier.MatchString(tenant) || !identifier.MatchString(id) || sourceID == "" || epoch < 3 {
		return errors.New("supply the PostgreSQL tenant, frozen return epoch, return id and original target ID")
	}
	err := s.withGraphMaintenanceConnection(ctx, false, func(conn *pgx.Conn) error {
		return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			return s.readReturnImage(ctx, tx, tenant, sourceID, id, epoch, consume)
		})
	})
	return cutoverDatabaseError(err)
}

func (s *Schema) readReturnImage(ctx context.Context, tx pgx.Tx, tenant, sourceID, id string, epoch int64, consume func(storage.ReturnImage) error) error {
	status, err := s.inspect(ctx, tx)
	if err != nil {
		return err
	}
	if status.Version != status.TargetVersion || status.Version < cutoverReturnVersion {
		return errors.New("apply the current PostgreSQL migrations to read a return image")
	}
	stage, err := readCutoverTarget(ctx, tx, status.Version)
	if err != nil {
		return err
	}
	if stage.MongoSource != nil {
		return errors.New("the SQLite return image requires a source staged from SQLite")
	}
	frozen := stage.PostgresReturn
	if frozen == nil || frozen.Phase != "frozen" || frozen.Tenant != tenant || frozen.TargetID != sourceID || frozen.CutoverID != id || frozen.Epoch != epoch {
		return errors.New("the PostgreSQL database does not match the frozen return source, tenant and epoch")
	}
	if err := requireTaskQuestionReturnSupport(ctx, tx, status.Version); err != nil {
		return err
	}
	if err := requireTaskLinkReturnSupport(ctx, tx, status.Version); err != nil {
		return err
	}
	if err := requireTaskHierarchyReturnSupport(ctx, tx, status.Version); err != nil {
		return err
	}
	if err := requireManagedConsoleReturnSupport(ctx, tx, status.Version); err != nil {
		return err
	}
	if err := requireCompletedKnowledgeRetention(ctx, tx); err != nil {
		return err
	}
	deferred, err := returnDeferred(ctx, tx, tenant)
	if err != nil {
		return err
	}
	image := storage.ReturnImage{Source: *frozen, Deferred: deferred}
	image.Tables = returnTables(tx, tenant, returnProjections)
	image.Tables = append(image.Tables, returnWritebackTable(tx, tenant))
	image.Tables = append(image.Tables, returnTaskReceipts(tx, tenant)...)
	image.Tables = append(image.Tables, returnJSONReceipts(tx, tenant, "registration_command_receipts", returnRegistrationReceiptPredicate),
		returnJSONReceipts(tx, tenant, "document_command_receipts", returnDocumentReceiptPredicate),
		returnJSONReceipts(tx, tenant, "repository_command_receipts", returnRepositoryReceiptPredicate),
		returnJSONReceipts(tx, tenant, "repository_link_receipts", returnRepositoryLinkReceiptPredicate),
		returnJSONReceipts(tx, tenant, "repository_ref_policy_receipts", returnRefPolicyReceiptPredicate),
		returnJSONReceipts(tx, tenant, "graph_publication_receipts", returnGraphPublicationReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "registration_claim_receipts", returnRegistrationClaimReceiptPredicate),
		returnJSONReceipts(tx, tenant, "credential_renewal_receipts", returnCredentialRenewalReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "credential_revocation_receipts", returnCredentialRevocationReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "project_grant_receipts", returnProjectGrantReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "credential_rotation_receipts", returnCredentialRotationReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "credential_issuance_receipts", returnCredentialIssuanceReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "agent_creation_receipts", returnAgentCreationReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "agent_deactivation_receipts", returnAgentDeactivationReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "checklist_import_receipts", returnChecklistImportReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "provisioning_receipts", returnProvisioningReceiptPredicate),
		returnRawCommandReceipts(tx, tenant, "rule_project_edit_receipts", returnRuleProjectEditReceiptPredicate))
	var hasIdentityPresenceReceipts bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnIdentityPresenceReceiptPredicate+`)`, tenant).Scan(&hasIdentityPresenceReceipts); err != nil {
		return err
	}
	if hasIdentityPresenceReceipts {
		image.Tables = append(image.Tables, returnRawCommandReceipts(tx, tenant, "identity_presence_receipts", returnIdentityPresenceReceiptPredicate))
	}
	var hasRunnerSettingsReceipts bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnRunnerSettingsReceiptPredicate+`)`, tenant).Scan(&hasRunnerSettingsReceipts); err != nil {
		return err
	}
	if hasRunnerSettingsReceipts {
		image.Tables = append(image.Tables, returnRawCommandReceipts(tx, tenant, "runner_settings_receipts", returnRunnerSettingsReceiptPredicate))
	}
	var hasGraphBuildReceipts bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnGraphBuildReceiptPredicate+`)`, tenant).Scan(&hasGraphBuildReceipts); err != nil {
		return err
	}
	if hasGraphBuildReceipts {
		image.Tables = append(image.Tables, returnRawCommandReceipts(tx, tenant, "graph_build_receipts", returnGraphBuildReceiptPredicate))
	}
	var hasPlanControlReceipts bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnPlanControlReceiptPredicate+`)`, tenant).Scan(&hasPlanControlReceipts); err != nil {
		return err
	}
	if hasPlanControlReceipts {
		image.Tables = append(image.Tables, returnRawCommandReceipts(tx, tenant, "plan_control_receipts", returnPlanControlReceiptPredicate))
	}
	var hasRecoveryPreparations bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnRecoveryPreparationPredicate+`)`, tenant).Scan(&hasRecoveryPreparations); err != nil {
		return err
	}
	if hasRecoveryPreparations {
		image.Tables = append(image.Tables, returnRawCommandReceipts(tx, tenant, "task_recovery_preparation_receipts", returnRecoveryPreparationPredicate))
	}
	image.Tables = append(image.Tables, returnPostgresCommandReceipts(tx, tenant, "return_postgres_review_receipts", "review-task"),
		returnPostgresCommandReceipts(tx, tenant, "return_postgres_creation_receipts", "create-task"))
	image.Tables = append(image.Tables, returnClaimReceipts(tx, tenant)...)
	image.Tables = append(image.Tables, returnTables(tx, tenant, []returnProjection{returnHistoricalHandoffs})...)
	image.Tables = append(image.Tables, returnNativeHandoffs(tx, tenant))
	keys, err := s.loadReturnContentKeys(ctx, tx, tenant)
	if err != nil {
		return err
	}
	image.Authority, err = returnAuthority(ctx, tx, *frozen)
	if err != nil {
		return err
	}
	image.Tables = append(image.Tables, returnProtectedTables(tx, tenant, keys, protectedReturnProjections)...)
	image.Tables = append(image.Tables, returnMemoryTables(tx, tenant, keys)...)
	image.Tables = append(image.Tables, returnRuleTables(tx, tenant)...)
	hasCatalogReceipts, err := hasRuleCatalogReceipts(ctx, tx, tenant)
	if err != nil {
		return err
	}
	if hasCatalogReceipts {
		image.Tables = append(image.Tables, returnTables(tx, tenant, []returnProjection{returnRuleCatalogReceipts})...)
	}
	var hasLegacyRuleReceipts bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.legacy_rule_publish_receipts WHERE tenant_id=$1)`, tenant).Scan(&hasLegacyRuleReceipts); err != nil {
		return err
	}
	if hasLegacyRuleReceipts {
		image.Tables = append(image.Tables, returnTables(tx, tenant, []returnProjection{returnLegacyRuleReceipts})...)
	}
	image.Tables = append(image.Tables, returnTables(tx, tenant, returnRunnerProjections)...)
	runnerReceipts, hasRunnerEvidence, err := returnRunnerTerminalReceipts(ctx, tx, tenant)
	if err != nil {
		return err
	}
	if hasRunnerEvidence {
		image.Tables = append(image.Tables, runnerReceipts)
	}
	image.OpenGraphs = func(ctx context.Context) (storage.CutoverGraphs, error) {
		return s.openReturnGraphs(ctx, tx, tenant, keys)
	}
	image.GraphLinks = returnTables(tx, tenant, returnGraphLinks)
	return consume(image)
}

func returnTables(tx pgx.Tx, tenant string, projections []returnProjection) []storage.CutoverTable {
	tables := make([]storage.CutoverTable, 0, len(projections))
	for _, projection := range projections {
		tables = append(tables, storage.CutoverTable{Name: projection.table, Relation: projection.table,
			Columns: strings.Fields(projection.columns), Open: func(ctx context.Context) (storage.CutoverRows, error) {
				rows, err := tx.Query(ctx, projection.query, tenant)
				if err != nil {
					return nil, cutoverDatabaseError(err)
				}
				return returnRows{rows}, nil
			}})
	}
	return tables
}

func returnJSONReceipts(tx pgx.Tx, tenant, name, predicate string) storage.CutoverTable {
	projections := []returnProjection{{name, "project principal kind request_id fingerprint credential_fingerprint body",
		`SELECT project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,
		CASE WHEN jsonb_typeof(convert_from(body,'UTF8')::jsonb)='object' THEN body END FROM mantis.command_receipts
		WHERE tenant_id=$1 AND (` + predicate + `) ORDER BY project_id,principal_id,kind,request_id`}}
	table := returnTables(tx, tenant, projections)[0]
	table.Relation = "command_receipts"
	return table
}

func returnRawCommandReceipts(tx pgx.Tx, tenant, name, predicate string) storage.CutoverTable {
	table := returnTables(tx, tenant, []returnProjection{{
		name, "project principal kind request_id fingerprint credential_fingerprint body",
		`SELECT project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body FROM mantis.command_receipts
		WHERE tenant_id=$1 AND ` + predicate + ` ORDER BY project_id,principal_id,kind,request_id`,
	}})[0]
	table.Relation = "command_receipts"
	return table
}

type returnRows struct{ pgx.Rows }

func (r returnRows) Err() error { return cutoverDatabaseError(r.Rows.Err()) }

func (r returnRows) Close() error {
	r.Rows.Close()
	return r.Err()
}

func returnDeferred(ctx context.Context, tx pgx.Tx, tenant string) (map[string]int64, error) {
	mapped := map[string]bool{"tenants": true, "project_events": true, "agent_tokens": true, "agent_presence": true,
		"runtime_owners": true, "plan_content_keys": true,
		"agent_token_activity": true, "project_grants": true, "agent_enrollments": true,
		"plan_sources": true, "task_dependencies": true, "imported_task_notes": true,
		"repository_branch_inventories": true, "cutover_review_receipts": true, "cutover_task_receipts": true, "cutover_claim_receipts": true,
		"cutover_handoff_receipts": true,
		"task_checkpoints":         true, "task_checkpoint_versions": true,
		"repository_graph_snapshots": true, "memory_file_pins": true, "memory_tombstones": true,
		"memory_search_outbox": true, "memory_search_projection": true, "rule_grants": true, "rule_catalog_receipts": true, "legacy_rule_publish_receipts": true,
		"runner_bindings": true, "runner_auto_policies": true, "runner_dispatches": true}
	for _, projection := range returnProjections {
		mapped[projection.table] = true
	}
	for _, projection := range protectedReturnProjections {
		mapped[projection.source] = true
	}
	for _, projection := range returnProtectedMemory {
		mapped[projection.source] = true
	}
	for _, projection := range returnGraphLinks {
		mapped[projection.table] = true
	}
	for _, projection := range returnRuleProjections {
		mapped[projection.table] = true
	}
	for _, projection := range returnRulePayloads {
		mapped[projection.source] = true
	}
	names, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return nil, err
	}
	deferred := make(map[string]int64)
	for _, name := range names {
		if mapped[name] {
			continue
		}
		var count int64
		query := "SELECT count(*) FROM " + pgx.Identifier{"mantis", name}.Sanitize()
		if name == "command_receipts" {
			query += " WHERE NOT (" + returnWritebackPredicate + " OR " + returnMemoryReceiptPredicate + " OR " + returnDocumentReceiptPredicate + " OR " + returnRepositoryReceiptPredicate + " OR " +
				returnRepositoryLinkReceiptPredicate + " OR " + returnRefPolicyReceiptPredicate + " OR " + returnGraphPublicationReceiptPredicate + " OR " + returnGraphBuildReceiptPredicate + " OR " + returnPlanControlReceiptPredicate + " OR " + returnRecoveryPreparationPredicate + " OR " + returnRuleReceiptPredicate + " OR " +
				returnTaskDetailPredicate + " OR " + returnRegistrationReceiptPredicate + " OR " + returnRegistrationClaimReceiptPredicate + " OR " +
				returnCredentialRenewalReceiptPredicate + " OR " + returnCredentialRevocationReceiptPredicate + " OR " + returnProjectGrantReceiptPredicate + " OR " +
				returnCredentialRotationReceiptPredicate + " OR " + returnCredentialIssuanceReceiptPredicate + " OR " + returnAgentCreationReceiptPredicate + " OR " +
				returnAgentDeactivationReceiptPredicate + " OR " + returnIdentityPresenceReceiptPredicate + " OR " + returnChecklistImportReceiptPredicate + " OR " + returnProvisioningReceiptPredicate + " OR " +
				returnRuleProjectEditReceiptPredicate + " OR " + returnRunnerSettingsReceiptPredicate + " OR " + returnRunnerTerminalPredicate + " OR " +
				returnPostgresCommandPredicate + " OR " + returnPostgresClaimPredicate + " OR " + returnPostgresHandoffPredicate + ")"
		}
		if err := tx.QueryRow(ctx, query).Scan(&count); err != nil {
			return nil, fmt.Errorf("count PostgreSQL return relation %s: %w", name, err)
		}
		if count != 0 {
			deferred[name] = count
		}
	}
	var unscoped int64
	err = tx.QueryRow(ctx, `SELECT count(*) FROM mantis.agent_tokens t JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
		WHERE t.tenant_id=$1 AND COALESCE(t.project_id,a.home_project) IS NULL
		AND NOT EXISTS(SELECT 1 FROM mantis.runtime_owners o WHERE (o.tenant_id,o.agent_id)=(t.tenant_id,t.agent_id))`, tenant).Scan(&unscoped)
	if unscoped > 0 {
		deferred["unscoped_agent_tokens"] = unscoped
	}
	if err != nil {
		return nil, err
	}
	return deferred, nil
}
