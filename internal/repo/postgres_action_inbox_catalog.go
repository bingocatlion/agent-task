// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

const postgresInboxTrimCharacters = `U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'`

func checkPostgresActionInboxCatalog(ctx context.Context, tx *sql.Tx) error {
	functions := []struct{ signature, result, body string }{
		{"execution_inbox_run_project(jsonb)", "text",
			`SELECT btrim(COALESCE(NULLIF(json_extract_path_text(ctx::json, 'projectId'), 'null'), ''), ` + postgresInboxTrimCharacters + `)`},
		{"execution_inbox_run_issue(jsonb)", "text", `SELECT NULLIF(json_extract_path_text(ctx::json, 'issueId'), 'null')`},
		{"execution_inbox_issue_project(text,jsonb)", "text",
			`SELECT btrim(COALESCE(NULLIF(project, ''), NULLIF(json_extract_path_text(issue::json, 'projectId'), 'null'), ''), ` + postgresInboxTrimCharacters + `)`},
		{"execution_inbox_run_candidate(text,text)", "boolean",
			`SELECT status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'`},
	}
	for _, want := range functions {
		var stable bool
		var body string
		err := tx.QueryRowContext(ctx, `SELECT p.prosrc, l.lanname = 'sql' AND p.prokind = 'f'
			AND p.prorettype = to_regtype($2) AND p.provolatile = 'i' AND p.proparallel = 's'
			AND NOT p.prosecdef AND NOT p.proisstrict AND NOT p.proretset AND NOT p.proleakproof
			AND p.proconfig = ARRAY['search_path=pg_catalog']::text[] AND has_function_privilege(p.oid,'EXECUTE')
			FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_language l ON l.oid = p.prolang
			WHERE p.oid = to_regprocedure($1)`, "mantis_execution."+want.signature, want.result).Scan(&body, &stable)
		if err != nil {
			return fmt.Errorf("audit execution PostgreSQL inbox function %s: %w", want.signature, err)
		}
		if !stable || strings.TrimSpace(body) != want.body {
			return fmt.Errorf("execution PostgreSQL inbox function %s differs from the release catalog", want.signature)
		}
	}
	for _, want := range postgresInboxIndexSpecs {
		if err := checkPostgresInboxIndex(ctx, tx, want); err != nil {
			return err
		}
	}
	return nil
}

type postgresInboxIndexSpec struct {
	name, relation, first, second, expression string
	predicates                                []string
	descending                                bool
}

var postgresInboxIndexSpecs = []postgresInboxIndexSpec{
	{name: "idx_execution_inbox_direct", relation: "runs", second: "id",
		expression: "execution_inbox_run_project(execution_context)", descending: true,
		predicates: []string{"execution_inbox_run_candidate(status, kind)"}},
	{name: "idx_execution_inbox_legacy", relation: "runs", second: "id",
		expression: "execution_inbox_run_issue(execution_context)", descending: true,
		predicates: []string{"execution_inbox_run_candidate(status, kind) AND execution_inbox_run_project(execution_context) = ''::text"}},
	{name: "idx_execution_inbox_issue_scope", relation: "issues", second: "id",
		expression: "execution_inbox_issue_project(project_id, payload)", predicates: []string{""}},
	{name: "idx_execution_inbox_approval_node", relation: "run_nodes", first: "run_id", second: "node_id",
		predicates: []string{"status = 'waiting_approval'::text AND attempt > 0", "status = 'waiting_approval'::text AND attempt > '0'::bigint",
			"status = 'waiting_approval'::text AND attempt > 0::bigint", "status = 'waiting_approval'::text AND attempt > (0)::bigint"}},
	{name: "idx_execution_inbox_failed_node", relation: "run_nodes", first: "run_id", second: "node_id",
		predicates: []string{"status = 'failed'::text"}},
}

func checkPostgresInboxIndex(ctx context.Context, tx *sql.Tx, want postgresInboxIndexSpec) error {
	var table, first, second, expression, predicate string
	var available bool
	var keyOrder int
	err := tx.QueryRowContext(ctx, `SELECT t.relname, COALESCE(a.attname,''), COALESCE(b.attname,''),
		COALESCE(pg_get_expr(k.indexprs,k.indrelid,true),''), COALESCE(pg_get_expr(k.indpred,k.indrelid,true),''),
		k.indoption[1], i.relkind = 'i' AND t.relkind = 'r' AND am.amname = 'btree'
		AND k.indisvalid AND k.indisready AND k.indislive AND NOT k.indisunique AND NOT k.indisprimary
		AND k.indnkeyatts = 2 AND k.indnatts = 2 AND k.indoption[0] = 0
		AND k.indcollation[0] = 'pg_catalog."C"'::regcollation AND k.indcollation[1] = 'pg_catalog."C"'::regcollation
		AND op1.opcname = 'text_ops' AND op2.opcname = 'text_ops'
		AND op1.opcnamespace = 'pg_catalog'::regnamespace AND op2.opcnamespace = 'pg_catalog'::regnamespace
		FROM pg_catalog.pg_index k JOIN pg_catalog.pg_class i ON i.oid = k.indexrelid
		JOIN pg_catalog.pg_class t ON t.oid = k.indrelid JOIN pg_catalog.pg_am am ON am.oid = i.relam
		JOIN pg_catalog.pg_opclass op1 ON op1.oid = k.indclass[0] JOIN pg_catalog.pg_opclass op2 ON op2.oid = k.indclass[1]
		LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.indkey[0] AND NOT a.attisdropped
		LEFT JOIN pg_catalog.pg_attribute b ON b.attrelid = t.oid AND b.attnum = k.indkey[1] AND NOT b.attisdropped
		WHERE i.oid = to_regclass($1) AND t.relnamespace = 'mantis_execution'::regnamespace`, "mantis_execution."+want.name).
		Scan(&table, &first, &second, &expression, &predicate, &keyOrder, &available)
	if err != nil {
		return fmt.Errorf("audit execution PostgreSQL inbox index %s: %w", want.name, err)
	}
	order := 0
	if want.descending {
		order = 3 // B-tree DESC and NULLS FIRST.
	}
	if !available || table != want.relation || first != want.first || second != want.second || keyOrder != order ||
		postgresInboxCatalogExpression(expression) != want.expression ||
		!slices.Contains(want.predicates, postgresInboxCatalogExpression(predicate)) {
		return fmt.Errorf("execution PostgreSQL inbox index %s differs from the required ordered seek", want.name)
	}
	return nil
}

func postgresInboxCatalogExpression(sqlText string) string {
	// pg_get_expr's pretty form qualifies helper names when the session
	// search path does not include the execution schema.
	sqlText = strings.ReplaceAll(sqlText, "mantis_execution.execution_inbox_", "execution_inbox_")
	return strings.Join(strings.Fields(sqlText), " ")
}
