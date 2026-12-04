// SPDX-License-Identifier: GPL-3.0-only
package postgres

var returnRunnerProjections = []returnProjection{
	{"dispatch_bindings", "project id base_url platform_project workflow_id runner_id enabled version",
		`SELECT project_id,id,base_url,platform_project,workflow_id,runner_id,enabled,version
		FROM mantis.runner_bindings WHERE tenant_id=$1 ORDER BY project_id,id`},
	{"auto_dispatch_policies", "project binding_id binding_version agent_id enabled version",
		`SELECT project_id,binding_id,binding_version,agent_id,enabled,version
		FROM mantis.runner_auto_policies WHERE tenant_id=$1 ORDER BY project_id`},
	{"dispatches", "project request_id fingerprint task_id attempt agent_id status run_id dispatch_key target_snapshot execution_input input_digest cancel_requested release_pending automatic credential_hash return_postgres_tenant return_lease_generation return_auto_policy_version",
		`SELECT project_id,request_id,fingerprint,task_id,attempt,agent_id,status,run_id,COALESCE(dispatch_key,''),
		CASE WHEN target='null'::jsonb THEN '' ELSE target::text END,execution_input,input_digest,cancel_requested,release_pending,automatic,
		NULLIF(credential_digest,''),CASE WHEN sqlite_cutover THEN '' ELSE tenant_id END,lease_generation,auto_policy_version
		FROM mantis.runner_dispatches WHERE tenant_id=$1 ORDER BY project_id,request_id`},
}
