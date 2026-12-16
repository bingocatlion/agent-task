// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"maps"
	"slices"
	"strings"
)

func checkScyllaFirstWriteRoleGrants(ctx context.Context, q mysqlReverseQueries, database string, role ScyllaMySQLFirstWriteRoleGrants, authority bool) error {
	if err := checkScyllaMySQLLockedGrantScope(ctx, q, role.Account, true); err != nil {
		return err
	}
	user, host, _ := strings.Cut(role.Account, "@")
	rows, err := q.QueryContext(ctx, `SELECT Host, Db, Table_name, CAST(Table_priv AS CHAR), CAST(Column_priv AS CHAR)
		FROM mysql.tables_priv WHERE CAST(User AS BINARY)=?`, user)
	if err != nil {
		return err
	}
	defer rows.Close()
	actual := make(map[string][]string, len(role.Tables))
	for rows.Next() {
		var grantHost, grantDatabase, table, privileges, columns string
		if err := rows.Scan(&grantHost, &grantDatabase, &table, &privileges, &columns); err != nil {
			return err
		}
		if authority && grantDatabase == "performance_schema" && table == "persisted_variables" {
			table = scyllaMySQLRuntimePersistedFenceGrant
			grantDatabase = database
		}
		if grantHost != host || grantDatabase != database || columns != "" || actual[table] != nil {
			return errFirstWriteGrantRelease
		}
		parts := strings.Split(strings.ToUpper(privileges), ",")
		slices.Sort(parts)
		actual[table] = parts
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !exactScyllaFirstWriteTableGrants(role, actual) {
		return errFirstWriteGrantRelease
	}
	return nil
}

func exactScyllaFirstWriteTableGrants(role ScyllaMySQLFirstWriteRoleGrants, actual map[string][]string) bool {
	expected := make(map[string][]string, len(role.Tables))
	for _, grant := range role.Tables {
		expected[grant.Table] = grant.Privileges
	}
	return maps.EqualFunc(expected, actual, slices.Equal[[]string])
}
