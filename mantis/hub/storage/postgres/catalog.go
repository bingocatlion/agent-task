// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type catalog interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *Schema) inspect(ctx context.Context, db catalog) (storage.MigrationStatus, error) {
	status := storage.MigrationStatus{TargetVersion: len(s.scripts), History: []storage.MigrationRecord{}}
	var ledger, existing bool
	if err := db.QueryRow(ctx, `SELECT to_regclass('mantis.schema_migrations') IS NOT NULL,
		EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='mantis')`).
		Scan(&ledger, &existing); err != nil {
		return status, err
	}
	if !ledger {
		if existing {
			return status, errors.New("PostgreSQL mantis schema contains objects without a migration ledger")
		}
		return status, nil
	}
	if err := s.readLedger(ctx, db, &status); err != nil {
		return status, err
	}
	if status.Version >= taskAuthorityVersion {
		if err := checkAuthorityTables(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= readyIndexVersion {
		if err := tasksReadyIndex.require(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskClaimsVersion {
		if err := checkClaimRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskLifecycleVersion {
		if err := checkLifecycleRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskReviewVersion {
		if err := checkReviewRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runtimeCatalogVersion {
		if err := checkRuntimeRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= planCatalogVersion {
		if err := checkPlanRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= planStagingVersion {
		if err := checkPlanStagingRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= planPublicationVersion {
		if err := checkPlanPublicationRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runnerDispatchVersion {
		if err := checkRunnerDispatchRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= repositoryBranchVersion {
		if err := checkRepositoryBranchRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= repositoryGraphVersion {
		if err := checkRepositoryGraphRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runnerControlVersion {
		if err := checkRunnerControlColumns(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runnerAutomaticVersion {
		if err := checkRunnerAutomaticRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskCheckpointHistoryVersion {
		if err := checkTaskCheckpointHistory(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= agentRegistrationsVersion {
		if err := checkAgentRegistrationRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= independentCredentialVersion {
		if err := checkIndependentCredentialRelations(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= credentialChannelsVersion {
		if err := checkCredentialChannels(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= agentProjectGrantsVersion {
		if err := checkAgentProjectGrants(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= credentialPermissionsVersion {
		if err := checkCredentialPermissions(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= documentScopesVersion {
		if err := checkDocumentScopes(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= memoryRecordsVersion {
		if err := checkMemoryRecords(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= memoryFileSyncVersion {
		if err := checkMemoryFileSync(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= memoryFileRetentionVersion {
		if err := checkMemoryFileRetention(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= memorySearchVersion {
		if err := checkMemorySearch(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= ruleSetReleaseVersion {
		if err := checkRuleSetReleases(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= ruleDelegationVersion {
		if err := checkRuleDelegation(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= ruleWorkspaceVersion {
		if err := checkRuleWorkspaceReceipts(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverTargetVersion {
		if err := checkCutoverTarget(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverHistoryVersion {
		if err := checkCutoverHistory(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverRunnerVersion {
		if err := checkCutoverRunner(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= scyllaCredentialProvenanceVersion {
		if err := checkScyllaCredentialProvenance(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= knowledgeRetentionBatchVersion {
		if err := checkKnowledgeRetentionBatches(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= mongoReturnSealVersion {
		if err := checkMongoReturnSealCatalog(ctx, db); err != nil {
			return status, err
		}
	} else if status.Version >= mongoReturnFreezeVersion {
		if err := checkMongoReturnFreezeCatalog(ctx, db); err != nil {
			return status, err
		}
	} else if status.Version >= mongoCutoverActivationVersion {
		if err := checkMongoCutoverActivation(ctx, db); err != nil {
			return status, err
		}
	} else if status.Version >= mongoCutoverTargetVersion {
		if err := checkMongoCutoverSource(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= mongoProjectClockVersion {
		if err := checkMongoProjectClockCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= mongoGrantEpochVersion {
		if err := checkMongoGrantEpochCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= mongoFilePinProvenanceVersion {
		if err := checkMongoFilePinProvenanceCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= planConflictProtectionVersion {
		if err := checkPlanConflictProtection(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= ruleCatalogReceiptVersion {
		if err := checkRuleCatalogReceipts(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= legacyRuleReceiptVersion {
		if err := checkLegacyRulePublishReceipts(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runnerTerminalEvidenceVersion {
		if err := checkRunnerTerminalEvidence(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= runnerProgressObservationVersion {
		if err := checkRunnerProgressObservation(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= expiryBatchVersion {
		if err := checkExpiryBatchCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskQuestionsSchemaVersion {
		if err := checkTaskQuestionCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskLinksSchemaVersion {
		if err := checkTaskLinkCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= managedConsoleSchemaVersion {
		if err := checkManagedConsoleCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskHierarchySchemaVersion {
		if err := checkTaskHierarchyCatalog(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= taskNoteCursorIndexVersion {
		if err := taskNotesCursorIndex.require(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= scyllaRecoveryTicketsVersion {
		if err := checkScyllaRecoveryTickets(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= scyllaCutoverTargetVersion {
		if err := checkCutoverScyllaSource(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverTaskReceiptsVersion {
		if err := checkCutoverTaskReceipts(ctx, db); err != nil {
			return status, err
		}
		if err := checkCutoverTaskReceiptKinds(ctx, db, status.Version); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverLeaseReceiptsVersion {
		if err := checkCutoverLeaseReceipts(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= legacyRulesVersion {
		if err := checkLegacyRules(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverIdentityVersion {
		if err := checkCutoverIdentity(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverActivationVersion {
		if err := checkCutoverActivation(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverReturnVersion {
		if err := checkCutoverReturn(ctx, db); err != nil {
			return status, err
		}
	}
	if status.Version >= cutoverReturnSealVersion {
		if err := checkCutoverReturnSeal(ctx, db); err != nil {
			return status, err
		}
	}
	return status, nil
}

func checkMemorySearch(ctx context.Context, db catalog) error {
	var identities, references, triggers, index bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='p' AND conrelid IN
			('mantis.memory_search_projection'::regclass,'mantis.memory_search_outbox'::regclass)
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key)'),
		(SELECT count(*)=2 FROM pg_constraint WHERE contype='f' AND convalidated AND confdeltype='c'
			AND confrelid='mantis.memory_entries'::regclass
			AND ((conrelid='mantis.memory_search_projection'::regclass AND conname='memory_search_projection_revision_fk')
				OR (conrelid='mantis.memory_search_outbox'::regclass AND conname='memory_search_outbox_revision_fk'))
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version) ON DELETE CASCADE'),
		(SELECT count(*)=2 FROM pg_trigger WHERE tgenabled IN ('O','A') AND NOT tgisinternal
			AND tgfoid=to_regprocedure('mantis.record_memory_search_change()')
			AND ((tgrelid='mantis.memory_entries'::regclass AND tgname='memory_search_entry_change' AND tgtype=5)
				OR (tgrelid='mantis.memory_tombstones'::regclass AND tgname='memory_search_delete_change' AND tgtype=21))),
		EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam
			WHERE i.indexrelid=to_regclass('mantis.memory_search_terms_idx')
			AND i.indrelid='mantis.memory_search_projection'::regclass AND i.indisvalid AND i.indisready AND i.indnkeyatts=1
			AND a.amname='gin' AND pg_get_indexdef(i.indexrelid,1,true)='terms'
			AND pg_get_expr(i.indpred,i.indrelid) IN ('complete','(complete)'))`).Scan(&identities, &references, &triggers, &index)
	if err == nil && (!identities || !references || !triggers || !index) {
		return errors.New("PostgreSQL schema is missing memory search revision keys, triggers or GIN index")
	}
	return err
}

func checkMemoryFileRetention(ctx context.Context, db catalog) error {
	var base, primary, reference, lookup bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='mantis.memory_file_conflicts'::regclass
			AND attname='bound_base_version' AND NOT attisdropped AND NOT attnotnull AND attgenerated='')
		AND EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_file_conflicts'::regclass
			AND contype='c' AND convalidated AND conname='memory_file_conflicts_bound_base_check'
			AND pg_get_constraintdef(oid) LIKE '%bound_base_version IS NULL%'),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_file_pins'::regclass AND contype='p'
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, memory_key, version)'),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_file_pins'::regclass AND contype='f' AND convalidated
			AND conname='memory_file_pins_version_fk' AND confrelid='mantis.memory_entries'::regclass
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version)'),
		EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.memory_file_conflicts_file_idx')
			AND indrelid='mantis.memory_file_conflicts'::regclass AND indisvalid AND indisready
			AND pg_get_indexdef(indexrelid) LIKE '%(tenant_id, project_id, memory_key)')`).Scan(&base, &primary, &reference, &lookup)
	if err == nil && (!base || !primary || !reference || !lookup) {
		return errors.New("PostgreSQL schema is missing optional conflict base binding, file pin references or retention index")
	}
	return err
}

func checkMemoryFileSync(ctx context.Context, db catalog) error {
	var scope, primary, revisions, decisions, pending bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE conrelid='mantis.memory_entries'::regclass AND contype='c' AND convalidated
			AND conname IN ('memory_entries_scope_check','memory_entries_body_size_check') AND pg_get_constraintdef(oid) LIKE '%file%'),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_file_conflicts'::regclass AND contype='p'
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, id)'),
		(SELECT count(*)=3 FROM pg_constraint WHERE conrelid='mantis.memory_file_conflicts'::regclass
			AND contype='f' AND convalidated AND confrelid='mantis.memory_entries'::regclass
			AND ((conname='memory_file_conflicts_base_fk' AND pg_get_constraintdef(oid) LIKE
				'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, bound_base_version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version)') OR
				(conname='memory_file_conflicts_observed_fk' AND pg_get_constraintdef(oid) LIKE
				'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, observed_version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version)') OR
				(conname='memory_file_conflicts_resolved_fk' AND pg_get_constraintdef(oid) LIKE
				'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, resolved_version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version)'))),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_file_conflicts'::regclass
			AND contype='c' AND convalidated AND conname='memory_file_conflicts_decision_check'),
		EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.memory_file_conflicts_pending_idx')
			AND indrelid='mantis.memory_file_conflicts'::regclass AND indisvalid AND indisready AND indpred IS NOT NULL)`).Scan(&scope, &primary, &revisions, &decisions, &pending)
	if err == nil && (!scope || !primary || !revisions || !decisions || !pending) {
		return errors.New("PostgreSQL schema is missing file scope, conflict revision references or pending index")
	}
	return err
}

func checkMemoryRecords(ctx context.Context, db catalog) error {
	var entries, tombstones, references bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_entries'::regclass AND contype='p'
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, version)'),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.memory_tombstones'::regclass AND contype='p'
			AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key)'),
		(SELECT count(*)=4 FROM pg_constraint WHERE contype='f' AND convalidated AND
			((conrelid='mantis.memory_entries'::regclass AND
				((conname='memory_entries_project_fk' AND confrelid='mantis.projects'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)') OR
				 (conname='memory_entries_task_fk' AND confrelid='mantis.tasks'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, bound_task_id) REFERENCES %tasks(tenant_id, project_id, id)') OR
				 (conname='memory_entries_owner_fk' AND confrelid='mantis.agents'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, bound_owner_id) REFERENCES %agents(tenant_id, id)'))) OR
			 (conrelid='mantis.memory_tombstones'::regclass AND conname='memory_tombstones_version_fk' AND confrelid='mantis.memory_entries'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, scope, task_id, owner_id, memory_key, through_version) REFERENCES %memory_entries(tenant_id, project_id, scope, task_id, owner_id, memory_key, version)')))`).Scan(&entries, &tombstones, &references)
	if err == nil && (!entries || !tombstones || !references) {
		return errors.New("PostgreSQL schema is missing memory identities or version references")
	}
	return err
}

// checkDocumentScopes verifies the exact revision key and scoped references.
func checkDocumentScopes(ctx context.Context, db catalog) error {
	var identity, references, domain bool
	err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.plan_documents'::regclass AND contype='p'
		AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, change_key, task_id, name, version)'),
		(SELECT count(*)=3 FROM pg_constraint WHERE conrelid='mantis.plan_documents'::regclass AND contype='f' AND convalidated AND
			((conname='documents_project_fk' AND confrelid='mantis.projects'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)') OR
			 (conname='documents_change_fk' AND confrelid='mantis.plans'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, plan_change_key) REFERENCES %plans(tenant_id, project_id, change_key)') OR
			 (conname='documents_task_fk' AND confrelid='mantis.tasks'::regclass AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, bound_task_id) REFERENCES %tasks(tenant_id, project_id, id)'))),
		EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='mantis.plan_documents'::regclass AND contype='c' AND convalidated
			AND conname='documents_content_domain_check' AND pg_get_constraintdef(oid) LIKE '%plan-document%')`).Scan(&identity, &references, &domain)
	if err == nil && (!identity || !references || !domain) {
		return errors.New("PostgreSQL schema is missing document identities, scope references or encryption domains")
	}
	return err
}

// checkCredentialPermissions verifies compatibility for legacy Tokens and the policy constraint.
func checkCredentialPermissions(ctx context.Context, db catalog) error {
	var compatible, constrained bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
		WHERE a.attrelid='mantis.agent_tokens'::regclass AND a.attname='permission_policy' AND a.atttypid='text'::regtype
			AND a.attnotnull AND NOT a.attisdropped AND pg_get_expr(d.adbin,d.adrelid)='''''::text'),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.agent_tokens'::regclass AND convalidated AND contype='c'
			AND conname='agent_tokens_permission_policy_check' AND pg_get_constraintdef(oid) LIKE '%independent%jsonb_array_length%')`).Scan(&compatible, &constrained)
	if err == nil && (!compatible || !constrained) {
		return errors.New("PostgreSQL schema is missing the credential permission default or constraint")
	}
	return err
}

func checkAgentProjectGrants(ctx context.Context, db catalog) error {
	var keys, trigger, enabled bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_constraint WHERE convalidated AND contype='f'
			AND confrelid='mantis.projects'::regclass AND
			((conrelid='mantis.agent_tokens'::regclass AND conname='agent_tokens_project_fk'
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)')
			OR (conrelid='mantis.agents'::regclass AND conname='agents_home_project_fk'
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, home_project) REFERENCES %projects(tenant_id, id)'))),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.project_grants'::regclass
			AND tgname='agent_home_project' AND tgfoid=to_regprocedure('mantis.record_agent_home_project()')
			AND tgtype=5 AND tgenabled IN ('O','A') AND NOT tgisinternal),
		EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
			WHERE a.attrelid='mantis.project_grants'::regclass AND a.attname='enabled' AND a.atttypid='bool'::regtype
			AND a.attnotnull AND NOT a.attisdropped AND pg_get_expr(d.adbin,d.adrelid)='true')`).Scan(&keys, &trigger, &enabled)
	if err == nil && (!keys || !trigger || !enabled) {
		return errors.New("PostgreSQL schema is missing tenant-scoped credential projects or project-grant state")
	}
	return err
}

func checkCredentialChannels(ctx context.Context, db catalog) error {
	var column, allowed bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute a JOIN pg_attrdef d
			ON d.adrelid=a.attrelid AND d.adnum=a.attnum
			WHERE a.attrelid='mantis.agent_tokens'::regclass AND a.attname='channel'
			AND a.atttypid='text'::regtype AND NOT a.attisdropped AND a.attnotnull
			AND pg_get_expr(d.adbin,d.adrelid)='''both''::text'),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.agent_tokens'::regclass
			AND conname='agent_tokens_channel_check' AND contype='c' AND convalidated
			AND pg_get_constraintdef(oid) LIKE '%channel = ANY (ARRAY[''both''::text, ''rest''::text, ''mcp''::text])%')`).
		Scan(&column, &allowed)
	if err == nil && (!column || !allowed) {
		return errors.New("PostgreSQL schema is missing the credential channel default or allowed values")
	}
	return err
}

func checkIndependentCredentialRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"agent_token_activity"}); err != nil {
		return err
	}
	var columns, generation, activity, activityKey bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_attribute WHERE attrelid='mantis.agent_tokens'::regclass
			AND NOT attisdropped AND attnotnull AND attname IN ('independent','label')),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.agent_tokens_agent_generation')
			AND indrelid='mantis.agent_tokens'::regclass AND indisunique AND indisvalid AND indisready
			AND pg_get_indexdef(indexrelid) LIKE '%(tenant_id, agent_id, generation)'),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.agent_token_activity'::regclass
			AND confrelid='mantis.agent_tokens'::regclass AND contype='f' AND convalidated
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, token_id) REFERENCES %agent_tokens(tenant_id, token_id) ON DELETE CASCADE'),
		EXISTS(SELECT 1 FROM pg_constraint c JOIN pg_index i ON i.indexrelid=c.conindid
			WHERE c.conrelid='mantis.agent_token_activity'::regclass AND c.contype='p' AND i.indisvalid AND i.indisready
			AND pg_get_constraintdef(c.oid)='PRIMARY KEY (tenant_id, token_id)')`).
		Scan(&columns, &generation, &activity, &activityKey)
	if err == nil && (!columns || !generation || !activity || !activityKey) {
		return errors.New("PostgreSQL schema is missing credential columns, the generation index or activity token keys")
	}
	return err
}

// checkAgentRegistrationRelations verifies the tenant keys and inbox and expiry indexes.
func checkAgentRegistrationRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"agent_enrollments", "agent_registrations"}); err != nil {
		return err
	}
	var keys, projects, indexes int
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM pg_constraint c JOIN pg_index i ON i.indexrelid=c.conindid
			WHERE c.contype='p' AND i.indisvalid AND i.indisready AND
			((c.conrelid='mantis.agent_enrollments'::regclass AND pg_get_constraintdef(c.oid)='PRIMARY KEY (tenant_id, code_hash)')
			OR (c.conrelid='mantis.agent_registrations'::regclass AND pg_get_constraintdef(c.oid)='PRIMARY KEY (tenant_id, registration_id)'))),
		(SELECT count(*) FROM pg_constraint WHERE contype='f' AND convalidated AND confrelid='mantis.projects'::regclass
			AND conrelid IN ('mantis.agent_enrollments'::regclass,'mantis.agent_registrations'::regclass)
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)'),
		(SELECT count(*) FROM pg_index WHERE indrelid='mantis.agent_registrations'::regclass AND indisvalid AND indisready
			AND indexrelid IN (to_regclass('mantis.registrations_project_created'),to_regclass('mantis.registrations_expiring')))`).Scan(&keys, &projects, &indexes)
	if err == nil && (keys != 2 || projects != 2 || indexes != 2) {
		return errors.New("PostgreSQL schema is missing enrollment tenant keys or registration indexes")
	}
	return err
}

func checkTaskCheckpointHistory(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"task_checkpoint_versions"}); err != nil {
		return err
	}
	var primary, trigger bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_constraint c JOIN pg_index i ON i.indexrelid=c.conindid
		WHERE c.conrelid='mantis.task_checkpoint_versions'::regclass AND c.contype='p' AND i.indisvalid AND i.indisready
		AND pg_get_constraintdef(c.oid)='PRIMARY KEY (tenant_id, project_id, task_id, version)'),
		EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='mantis.task_checkpoints'::regclass
		AND tgname='task_checkpoint_history' AND tgfoid=to_regprocedure('mantis.record_task_checkpoint_version()')
		AND tgtype=21 AND tgenabled IN ('O','A') AND NOT tgisinternal)`).Scan(&primary, &trigger)
	if err == nil && (!primary || !trigger) {
		return errors.New("PostgreSQL task checkpoint history key or trigger is missing or disabled")
	}
	return err
}

func checkRunnerAutomaticRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"runner_auto_policies"}); err != nil {
		return err
	}
	var columns, ready bool
	err := db.QueryRow(ctx, `SELECT (SELECT count(*)=2 FROM pg_attribute
		WHERE attrelid='mantis.runner_dispatches'::regclass AND attname IN ('automatic','auto_policy_version') AND attnotnull AND NOT attisdropped),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.runner_one_active_automatic')
		AND indrelid='mantis.runner_dispatches'::regclass AND indisunique AND indisvalid AND indisready)`).Scan(&columns, &ready)
	if err == nil && (!columns || !ready) {
		return errors.New("PostgreSQL Runner automatic columns or occupancy index are missing")
	}
	return err
}

func checkRunnerControlColumns(ctx context.Context, db catalog) error {
	var present bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute
		WHERE attrelid='mantis.runner_dispatches'::regclass AND attname='cancel_requested'
		AND atttypid='boolean'::regtype AND attnotnull AND NOT attisdropped)`).Scan(&present)
	if err == nil && !present {
		return errors.New("PostgreSQL Runner cancellation state is missing")
	}
	return err
}

func checkRepositoryGraphRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"repository_graph_snapshots", "repository_graph_builds", "repository_graph_targets"}); err != nil {
		return err
	}
	var ready bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.repository_graph_sources')
		AND indrelid='mantis.repository_graph_builds'::regclass AND indisvalid AND indisready)`).Scan(&ready)
	if err == nil && !ready {
		return errors.New("PostgreSQL graph source index is missing")
	}
	return err
}

func checkRepositoryBranchRelations(ctx context.Context, db catalog) error {
	return checkTables(ctx, db, []string{"repository_branch_inventories", "repository_ref_policies", "repository_ref_grants"})
}

func checkRunnerDispatchRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"runner_bindings", "runner_dispatches", "runner_dispatch_outbox"}); err != nil {
		return err
	}
	var ready bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.runner_dispatch_due')
		AND indrelid='mantis.runner_dispatch_outbox'::regclass AND indisvalid AND indisready)`).Scan(&ready)
	if err == nil && !ready {
		return errors.New("PostgreSQL Runner outbox index is missing")
	}
	return err
}

func checkPlanPublicationRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"plan_documents", "plan_import_conflicts"}); err != nil {
		return err
	}
	var columns, index bool
	err := db.QueryRow(ctx, `SELECT (SELECT count(*)=4 FROM pg_attribute WHERE attrelid='mantis.plan_previews'::regclass
		AND NOT attisdropped AND attname IN ('published_version','result','repository_id','source_commit')),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.plan_previews_published')
		AND indrelid='mantis.plan_previews'::regclass AND indisvalid AND indisready)`).Scan(&columns, &index)
	if err == nil && (!columns || !index) {
		return errors.New("PostgreSQL plan publication columns or index are missing")
	}
	return err
}

func checkPlanStagingRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"plan_content_keys", "plan_stages", "plan_stage_files", "plan_previews"}); err != nil {
		return err
	}
	var present bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='mantis.plans'::regclass
		AND attname='import_version' AND atttypid='bigint'::regtype AND attnotnull AND NOT attisdropped)`).Scan(&present)
	if err == nil && !present {
		return errors.New("PostgreSQL plan import versions are missing")
	}
	return err
}

func checkPlanRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"plans"}); err != nil {
		return err
	}
	var complete bool
	err := db.QueryRow(ctx, `SELECT count(*)=3 FROM pg_attribute WHERE attnotnull AND NOT attisdropped
		AND ((attrelid='mantis.plans'::regclass AND attname IN ('goal','updated_at'))
		OR (attrelid='mantis.task_dependencies'::regclass AND attname='source'))`).Scan(&complete)
	if err == nil && !complete {
		return errors.New("PostgreSQL schema is missing plan or dependency source columns")
	}
	return err
}

func checkRuntimeRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"runtime_owners"}); err != nil {
		return err
	}
	var description bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='mantis.tasks'::regclass
		AND attname='description' AND atttypid='text'::regtype AND attnotnull AND NOT attisdropped)`).Scan(&description)
	if err == nil && !description {
		return errors.New("PostgreSQL task descriptions are missing")
	}
	return err
}

func (s *Schema) readLedger(ctx context.Context, db catalog, status *storage.MigrationStatus) error {
	rows, err := db.Query(ctx, `SELECT version,filename,sha256,origin,state,
		COALESCE(applied_at,prepared_at), COALESCE(applied_by,prepared_by), COALESCE(applied_batch,prepared_batch)
		FROM mantis.schema_migrations ORDER BY version`)
	if err != nil {
		return fmt.Errorf("read PostgreSQL migration ledger: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var item storage.MigrationRecord
		var at time.Time
		if err := rows.Scan(&item.Version, &item.Filename, &item.SHA256, &item.Origin, &item.State, &at, &item.InstanceID, &item.BatchID); err != nil {
			return err
		}
		if item.Version != status.Version+1 || item.Version > status.TargetVersion {
			return fmt.Errorf("unsupported or noncontiguous PostgreSQL migration version %d", item.Version)
		}
		script := s.scripts[item.Version-1]
		if script.Filename != item.Filename || script.SHA256 != item.SHA256 {
			return fmt.Errorf("PostgreSQL migration checksum or filename mismatch at version %d", item.Version)
		}
		item.RecordedAt = at.UTC().Format(time.RFC3339Nano)
		expected := "transactional"
		if _, ok := concurrentMigrationIndex(item.Version); ok {
			expected = "out-of-transaction"
			if item.Origin == expected && item.State == "prepared" {
				status.Pending = append(status.Pending, item)
				continue
			}
		}
		if item.State != "applied" || item.Origin != expected {
			return fmt.Errorf("invalid PostgreSQL migration stage at version %d", item.Version)
		}
		status.Version = item.Version
		status.History = append(status.History, item)
	}
	return rows.Err()
}

func checkAuthorityTables(ctx context.Context, db catalog) error {
	return checkTables(ctx, db, []string{"tenants", "projects", "agents", "agent_tokens", "project_grants", "tasks",
		"task_dependencies", "command_receipts", "project_events"})
}

func checkTables(ctx context.Context, db catalog, relations []string) error {
	for _, relation := range relations {
		var ordinary bool
		err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='mantis' AND c.relname=$1 AND c.relkind='r')`, relation).Scan(&ordinary)
		if err != nil {
			return err
		}
		if !ordinary {
			return fmt.Errorf("PostgreSQL schema is missing table mantis.%s", relation)
		}
	}
	return nil
}

func checkClaimRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"agent_presence", "task_notes", "task_dispatch_occupancy"}); err != nil {
		return err
	}
	var columns, index bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=3 FROM pg_attribute WHERE attrelid='mantis.tasks'::regclass AND NOT attisdropped
			AND attname IN ('labels','preferred_agent_id','preferred_until')),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.tasks_expiring_leases')
			AND indrelid='mantis.tasks'::regclass AND indisvalid AND indisready)`).Scan(&columns, &index)
	if err == nil && (!columns || !index) {
		return errors.New("PostgreSQL tasks table is missing claim columns or the expiration index")
	}
	return err
}

func checkLifecycleRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"task_checkpoints", "task_lease_recoveries"}); err != nil {
		return err
	}
	var columns, index bool
	err := db.QueryRow(ctx, `SELECT (SELECT count(*)=3 FROM pg_attribute WHERE NOT attisdropped AND
		((attrelid='mantis.tasks'::regclass AND attname='submission_revision')
		OR (attrelid='mantis.agent_presence'::regclass AND attname IN ('machine','model')))),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.task_progress_history')
			AND indrelid='mantis.task_notes'::regclass AND indisvalid AND indisready)`).Scan(&columns, &index)
	if err == nil && (!columns || !index) {
		return errors.New("PostgreSQL schema is missing lifecycle columns or the progress history index")
	}
	return err
}

func checkReviewRelations(ctx context.Context, db catalog) error {
	if err := checkTables(ctx, db, []string{"repository_bindings", "plan_sources", "writeback_outbox"}); err != nil {
		return err
	}
	var columns, index bool
	err := db.QueryRow(ctx, `SELECT (SELECT count(*)=3 FROM pg_attribute WHERE NOT attisdropped AND
		((attrelid='mantis.project_grants'::regclass AND attname='is_owner')
		OR (attrelid='mantis.tasks'::regclass AND attname IN ('spec_synced','spec_sync_conflict')))),
		EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('mantis.active_task_dependents')
			AND indrelid='mantis.task_dependencies'::regclass AND indisvalid AND indisready)`).Scan(&columns, &index)
	if err == nil && (!columns || !index) {
		return errors.New("PostgreSQL schema is missing review columns or the active dependents index")
	}
	return err
}

type indexState struct {
	exists bool
	valid  bool
}

type migrationIndex struct {
	name       string
	definition string
}

var tasksReadyIndex = migrationIndex{
	name:       "tasks_ready_order",
	definition: "CREATE INDEX tasks_ready_order ON mantis.tasks USING btree (tenant_id, project_id, priority DESC, \"position\", id) WHERE ((status = 'todo'::text) AND (NOT human_only))",
}

var taskNotesCursorIndex = migrationIndex{
	name:       "task_notes_task_cursor",
	definition: "CREATE INDEX task_notes_task_cursor ON mantis.task_notes USING btree (tenant_id, project_id, task_id, event_cursor)",
}

func concurrentMigrationIndex(version int) (migrationIndex, bool) {
	switch version {
	case readyIndexVersion:
		return tasksReadyIndex, true
	case taskNoteCursorIndexVersion:
		return taskNotesCursorIndex, true
	default:
		return migrationIndex{}, false
	}
}

func (i migrationIndex) inspect(ctx context.Context, db catalog) (indexState, error) {
	var valid bool
	var definition string
	err := db.QueryRow(ctx, `SELECT i.indisvalid AND i.indisready, pg_get_indexdef(i.indexrelid)
		FROM pg_catalog.pg_index i WHERE i.indexrelid=to_regclass($1)`, "mantis."+i.name).Scan(&valid, &definition)
	if errors.Is(err, pgx.ErrNoRows) {
		return indexState{}, nil
	}
	if err != nil {
		return indexState{}, err
	}
	if definition != i.definition {
		return indexState{}, fmt.Errorf("PostgreSQL index mantis.%s has an unexpected definition", i.name)
	}
	return indexState{exists: true, valid: valid}, nil
}

func (i migrationIndex) require(ctx context.Context, db catalog) error {
	state, err := i.inspect(ctx, db)
	if err != nil {
		return err
	}
	if !state.valid {
		return fmt.Errorf("PostgreSQL index mantis.%s is missing or invalid", i.name)
	}
	return nil
}
