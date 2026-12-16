// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"slices"
	"strings"
)

// These are the static global privileges in MySQL 8.4's grant table.
// Authentication columns and password metadata are outside the audit scope.
var scyllaOrdinaryGlobalPrivileges = []string{
	"alter_priv", "alter_routine_priv", "create_priv", "create_role_priv", "create_routine_priv",
	"create_tablespace_priv", "create_tmp_table_priv", "create_user_priv", "create_view_priv",
	"delete_priv", "drop_priv", "drop_role_priv", "event_priv", "execute_priv", "file_priv",
	"grant_priv", "index_priv", "insert_priv", "lock_tables_priv", "process_priv", "references_priv",
	"reload_priv", "repl_client_priv", "repl_slave_priv", "select_priv", "show_db_priv",
	"show_view_priv", "shutdown_priv", "super_priv", "trigger_priv", "update_priv",
}

var scyllaOrdinaryGrantUserColumns = map[string][]string{
	"db":            {"user"},
	"tables_priv":   {"user"},
	"columns_priv":  {"user"},
	"procs_priv":    {"user"},
	"global_grants": {"user"},
	"proxies_priv":  {"proxied_user", "user"},
	"role_edges":    {"from_user", "to_user"},
	"default_roles": {"default_role_user", "user"},
}

func scyllaOrdinaryReturnMetadataGrant(privileges, object string) bool {
	return scyllaReturnMetadataGrant(privileges, object, false)
}

func scyllaFirstWriteMetadataGrant(privileges, object string) bool {
	return scyllaReturnMetadataGrant(privileges, object, true)
}

func scyllaReturnMetadataGrant(privileges, object string, firstWrite bool) bool {
	table, scoped := strings.CutPrefix(object, "`mysql`.`")
	table, quoted := strings.CutSuffix(table, "`")
	if !scoped || !quoted || strings.ContainsRune(table, '`') || !strings.HasPrefix(privileges, "SELECT (") || !strings.HasSuffix(privileges, ")") {
		return false
	}
	want := scyllaOrdinaryGrantUserColumns[table]
	switch table {
	case "user":
		want = append([]string{"account_locked", "host", "user"}, scyllaOrdinaryGlobalPrivileges...)
		if firstWrite {
			want = append(want, "ssl_type")
		}
		slices.Sort(want)
	case "tables_priv":
		if firstWrite {
			want = []string{"column_priv", "db", "host", "table_name", "table_priv", "user"}
		}
	}
	columns := strings.Split(strings.TrimSuffix(strings.TrimPrefix(privileges, "SELECT ("), ")"), ", ")
	for n, column := range columns {
		column, leadingQuote := strings.CutPrefix(column, "`")
		column, trailingQuote := strings.CutSuffix(column, "`")
		if leadingQuote != trailingQuote || strings.ContainsRune(column, '`') {
			return false
		}
		columns[n] = strings.ToLower(column)
	}
	slices.Sort(columns)
	return len(want) != 0 && slices.Equal(columns, want)
}

// checkScyllaMySQLInertAccount reads only the locked account's grant metadata.
// At this stage neither ordinary principal may hold a direct, inherited or
// proxied grant, and its user name cannot match a second host entry.
func checkScyllaMySQLInertAccount(ctx context.Context, q mysqlReverseQueries, account string) error {
	return checkScyllaMySQLLockedGrantScope(ctx, q, account, false)
}

func checkScyllaMySQLLockedGrantScope(ctx context.Context, q mysqlReverseQueries, account string, firstWrite bool) error {
	user, host, _ := strings.Cut(account, "@")
	checks := []string{"CAST(Host AS BINARY) = ?", "account_locked = 'Y'"}
	if firstWrite {
		checks = append(checks, "ssl_type IN ('ANY','X509','SPECIFIED')")
	}
	for _, privilege := range scyllaOrdinaryGlobalPrivileges {
		checks = append(checks, quoteMySQLReverseName(privilege)+" = 'N'")
	}
	args := []any{host, user}
	query := "(SELECT COUNT(*) = 1 AND COALESCE(MAX(" + strings.Join(checks, " AND ") + "), 0)" +
		" FROM mysql.user WHERE CAST(User AS BINARY) = ?)"
	names := make([]string, 0, len(scyllaOrdinaryGrantUserColumns))
	for name := range scyllaOrdinaryGrantUserColumns {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if firstWrite && name == "tables_priv" {
			// The role audit checks every table grant separately.
			continue
		}
		var match []string
		for _, column := range scyllaOrdinaryGrantUserColumns[name] {
			match = append(match, "CAST("+quoteMySQLReverseName(column)+" AS BINARY) = ?")
			args = append(args, user)
		}
		query += " AND NOT EXISTS (SELECT 1 FROM mysql." + quoteMySQLReverseName(name) + " WHERE " + strings.Join(match, " OR ") + ")"
	}
	var inert bool
	if err := q.QueryRowContext(ctx, "SELECT "+query, args...).Scan(&inert); err != nil {
		return err
	}
	if !inert {
		if firstWrite {
			return errFirstWriteGrantRelease
		}
		return errOrdinaryReturn
	}
	return nil
}
