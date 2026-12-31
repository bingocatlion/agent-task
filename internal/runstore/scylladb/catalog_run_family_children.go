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

const (
	runFamilyChildrenSuffix = "execution_run_family_children.cql"
	runFamilyChildrenTable  = "mantis_execution_run_family_children"
)

//go:embed business_domain_migrations/execution_run_family_children.cql
var runFamilyChildrenCQL string

func runFamilyChildrenFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, runFamilyChildrenSuffix)
}

func isRunFamilyChildrenRelease(release executionstorage.Migration) bool {
	return release.Filename == runFamilyChildrenFilename(release.Version)
}

func hasRunFamilyChildrenRelease(release executionstorage.Migration) bool {
	return isRunFamilyChildrenRelease(release) || hasRunFamilyHandoffRelease(release)
}

func extendRunFamilyChildrenPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isRunFamilyCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB child lookup catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(runFamilyChildrenCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+runFamilyChildrenTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB child lookup catalog release")
	}
	version := len(base) + 1
	columns := catalogColumns("child_id", "text", map[string]string{
		"root_id": "text", "project_id": "text", "parent_id": "text", "node_id": "text", "attempt": "int",
	})
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: runFamilyChildrenFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(runFamilyChildrenCQL)))},
		tables:     []catalogTable{{name: runFamilyChildrenTable, comment: "mantis-execution:run-family-children:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

// The preceding internal catalog never served production run families. Until
// there is an audited backfill, migrating populated experimental families
// would silently omit their child lookups and workflow references.
func (db catalogDB) requireEmptyRunFamilies(ctx context.Context) error {
	var root string
	err := db.session.Query("SELECT root_id FROM " + qualifiedTable(db.keyspace, runFamilyTable) + " LIMIT 1").
		WithContext(ctx).Consistency(gocql.LocalQuorum).Scan(&root)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("ScyllaDB upgrade requires an empty experimental run family catalog")
}
