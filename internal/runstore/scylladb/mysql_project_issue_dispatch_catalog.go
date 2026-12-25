// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// The import catalog and legacy project restore use separate v26 releases
// based on the same immutable v25 catalog.
const mysqlIssueDispatchCatalogFile = "026_execution_mysql_issue_dispatch_imports.cql"

//go:embed issue_import_migrations/026_execution_mysql_issue_dispatch_imports.cql
var mysqlIssueDispatchCatalogCQL string

func hasMySQLIssueDispatchCatalog(audit executionstorage.Audit) bool {
	return len(audit.History) >= catalogMySQLIssueDispatchVersion &&
		audit.History[catalogMySQLIssueDispatchVersion-1].Filename == mysqlIssueDispatchCatalogFile
}

func readMySQLIssueDispatchCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	statement, ok := strings.CutSuffix(strings.TrimSpace(mysqlIssueDispatchCatalogCQL), ";")
	if len(base)+1 != catalogMySQLIssueDispatchVersion || !ok || strings.Contains(statement, ";") ||
		!strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+mysqlIssueDispatchImportTable+" (") {
		return nil, errors.New("ScyllaDB Issue dispatch import requires its exact embedded catalog release")
	}
	columns := catalogClusteredColumns("issue_id", "text", "kind", "int", map[string]string{
		"project_id": "text",
		"payload":    "blob",
	})
	columns["entry_id"] = catalogColumn{"text", "clustering", "asc", 1}
	table := catalogTable{name: mysqlIssueDispatchImportTable, comment: "mantis-execution:mysql-issue-dispatch-imports:v26", columns: columns}
	step := catalogMigration{
		Migration: executionstorage.Migration{
			Version:  catalogMySQLIssueDispatchVersion,
			Filename: mysqlIssueDispatchCatalogFile,
			SHA256:   fmt.Sprintf("%x", sha256.Sum256([]byte(mysqlIssueDispatchCatalogCQL))),
		},
		tables:     []catalogTable{table},
		statements: []string{statement},
	}
	return append(base, step), nil
}

// optionalReleaseFilename selects an audit plan. The normal audit then verifies
// the full receipt and physical schema against that plan.
func (db catalogDB) optionalReleaseFilename(ctx context.Context, version int) (string, error) {
	var filename string
	err := db.session.QueryWithContext(ctx, "SELECT filename FROM "+db.historyTable()+" WHERE version = ?", version).
		Consistency(gocql.LocalQuorum).Scan(&filename)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", catalogFailure(ctx, "could not select the ScyllaDB optional catalog release")
	}
	return filename, nil
}
