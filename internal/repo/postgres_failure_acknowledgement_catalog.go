// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func checkPostgresFailureAcknowledgementRuntime(ctx context.Context, tx *sql.Tx) error {
	var allowed bool
	err := tx.QueryRowContext(ctx, `SELECT
		has_table_privilege('mantis_execution.execution_run_failure_episodes', 'SELECT')
		AND NOT has_any_column_privilege('mantis_execution.execution_run_failure_episodes', 'INSERT,UPDATE,REFERENCES')
		AND NOT has_table_privilege('mantis_execution.execution_run_failure_episodes', 'DELETE,TRUNCATE,TRIGGER')
		AND has_table_privilege('mantis_execution.execution_run_failure_acknowledgements', 'SELECT')
		AND has_table_privilege('mantis_execution.execution_run_failure_acknowledgements', 'INSERT')
		AND NOT has_any_column_privilege('mantis_execution.execution_run_failure_acknowledgements', 'UPDATE,REFERENCES')
		AND NOT has_table_privilege('mantis_execution.execution_run_failure_acknowledgements', 'DELETE,TRUNCATE,TRIGGER')
		AND has_function_privilege('mantis_execution.execution_lock_run_failure_episode(text)', 'EXECUTE')
		AND NOT has_function_privilege('mantis_execution.execution_record_run_failure_episode()', 'EXECUTE')
		AND NOT has_function_privilege('mantis_execution.execution_record_failed_node_change()', 'EXECUTE')`).Scan(&allowed)
	if err != nil {
		return fmt.Errorf("audit execution PostgreSQL failure acknowledgement grants: %w", err)
	}
	if !allowed {
		return errors.New("execution PostgreSQL runtime requires read-only failure episodes and append-only failure acknowledgements")
	}
	return nil
}

func checkPostgresFailureAcknowledgementCatalog(ctx context.Context, tx *sql.Tx) error {
	tables := []struct {
		name, columns, primary, unique string
		checks                         int
	}{
		{
			"execution_run_failure_episodes",
			"run_id:text:required,failure_id:text:optional,execution_generation:int8:required",
			"run_id", "failure_id", 1,
		},
		{
			"execution_run_failure_acknowledgements",
			"project_id:text:required,run_id:text:required,failure_id:text:required,node_id:text:required," +
				"node_attempt:int8:required,rework_count:int8:required,actor_id:int8:required," +
				"execution_generation:int8:required,run_revision:int8:required,acknowledged_at:timestamptz:required",
			"project_id,run_id,failure_id,node_id,node_attempt,rework_count", "", 9,
		},
	}
	for _, want := range tables {
		var columns, primary, unique string
		var checks int
		err := tx.QueryRowContext(ctx, `SELECT
			(SELECT string_agg(a.attname || ':' || t.typname || ':' ||
				CASE WHEN a.attnotnull THEN 'required' ELSE 'optional' END, ',' ORDER BY a.attnum)
			 FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
			 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
			COALESCE((SELECT string_agg(pg_get_indexdef(i.indexrelid, n, true), ',' ORDER BY n)
			 FROM pg_catalog.pg_index i CROSS JOIN LATERAL generate_series(1,i.indnkeyatts) n
			 WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid AND i.indisready AND i.indislive), ''),
			COALESCE((SELECT string_agg(pg_get_indexdef(i.indexrelid, n, true), ',' ORDER BY i.indexrelid,n)
			 FROM pg_catalog.pg_index i CROSS JOIN LATERAL generate_series(1,i.indnkeyatts) n
			 WHERE i.indrelid = c.oid AND i.indisunique AND NOT i.indisprimary
			   AND i.indpred IS NULL AND i.indisvalid AND i.indisready AND i.indislive), ''),
			(SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid = c.oid AND contype = 'c' AND convalidated)
			FROM pg_catalog.pg_class c WHERE c.oid = to_regclass($1) AND c.relkind = 'r'`,
			"mantis_execution."+want.name).Scan(&columns, &primary, &unique, &checks)
		if err != nil {
			return fmt.Errorf("audit execution PostgreSQL failure table %s: %w", want.name, err)
		}
		if columns != want.columns || primary != want.primary || unique != want.unique || checks != want.checks {
			return fmt.Errorf("execution PostgreSQL failure table %s differs from the release catalog", want.name)
		}
	}
	functions := []struct{ name, result, language, digest string }{
		{"execution_record_run_failure_episode()", "trigger", "plpgsql", "c67637cff55149ffec5717a27d9b3bbc5536f29bae10e0a21a14d7ef4c0f36a0"},
		{"execution_record_failed_node_change()", "trigger", "plpgsql", "a68db1e64929efb9d2d02b037de3c1350c4d73e920f6dc405d5cd843c6994694"},
		{"execution_lock_run_failure_episode(text)", "record", "sql", "e85cdf96802216af289650f7bcaac8620264dc10bb0310c86875eb353790398a"},
	}
	for _, want := range functions {
		var ok bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_language l ON l.oid = p.prolang
			WHERE p.oid = to_regprocedure($1) AND p.prorettype = to_regtype($2) AND l.lanname = $3
			  AND p.prosecdef AND p.provolatile = 'v' AND p.prokind = 'f'
			  AND CASE WHEN l.lanname = 'sql' THEN p.proretset AND p.proargnames = ARRAY['p_run_id','id','generation']::text[]
				ELSE NOT p.proretset AND p.pronargs = 0 END
			  AND p.proconfig = ARRAY['search_path=pg_catalog, pg_temp']::text[]
			  AND encode(sha256(convert_to(p.prosrc, 'UTF8')), 'hex') = $4
			  AND NOT EXISTS (
				SELECT 1 FROM pg_catalog.aclexplode(COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner)))
				WHERE grantee = 0 AND privilege_type = 'EXECUTE'
			  )
			)`, "mantis_execution."+want.name, want.result, want.language, want.digest).Scan(&ok)
		if err != nil || !ok {
			return fmt.Errorf("execution PostgreSQL failure function %s differs from the release catalog: %v", want.name, err)
		}
	}
	for _, want := range []struct {
		table, name, function, fields string
		event                         int
		condition                     bool
	}{
		{"runs", "execution_failure_run_insert", "execution_record_run_failure_episode()", "", 5, true},
		{"runs", "execution_failure_run_update", "execution_record_run_failure_episode()", "status,execution_generation", 17, true},
		{"runs", "execution_failure_run_delete", "execution_record_run_failure_episode()", "", 9, false},
		{"run_nodes", "execution_failure_node_insert", "execution_record_failed_node_change()", "", 5, true},
		{"run_nodes", "execution_failure_node_update", "execution_record_failed_node_change()", "run_id,node_id,status,attempt,payload", 17, true},
		{"run_nodes", "execution_failure_node_delete", "execution_record_failed_node_change()", "", 9, true},
	} {
		var ok bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgrelid = to_regclass($1) AND g.tgname = $2
			AND g.tgfoid = to_regprocedure($3) AND g.tgtype = $4 AND (g.tgqual IS NOT NULL) = $5
			AND g.tgenabled IN ('O', 'A') AND NOT g.tgisinternal AND g.tgnargs = 0
			AND COALESCE((SELECT string_agg(a.attname, ',' ORDER BY k.n)
				FROM unnest(g.tgattr::smallint[]) WITH ORDINALITY AS k(attnum,n)
				JOIN pg_catalog.pg_attribute a ON a.attrelid = g.tgrelid AND a.attnum = k.attnum), '') = $6
			)`, "mantis_execution."+want.table, want.name, "mantis_execution."+want.function, want.event, want.condition, want.fields).Scan(&ok)
		if err != nil || !ok {
			return fmt.Errorf("execution PostgreSQL failure trigger %s differs from the release catalog: %v", want.name, err)
		}
	}
	return nil
}
