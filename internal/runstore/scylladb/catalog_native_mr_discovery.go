// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	nativeMRDiscoveryCatalogSuffix = "execution_native_mr_discovery.cql"
	nativeMRCandidateTable         = "mantis_execution_native_mr_candidates"
)

//go:embed business_domain_migrations/execution_native_mr_discovery.cql
var nativeMRDiscoveryCatalogCQL string

func nativeMRDiscoveryCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, nativeMRDiscoveryCatalogSuffix)
}

func isNativeMRDiscoveryCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == nativeMRDiscoveryCatalogFilename(release.Version)
}

func hasNativeMRDiscoveryCatalogRelease(release executionstorage.Migration) bool {
	return isNativeMRDiscoveryCatalogRelease(release) || hasBusinessReportRunCatalogRelease(release)
}

func extendNativeMRDiscoveryCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isNativeMRObservationsCatalogRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB native MR discovery catalog predecessor")
	}
	statement, ok := strings.CutSuffix(strings.TrimSpace(nativeMRDiscoveryCatalogCQL), ";")
	if !ok || strings.Contains(statement, ";") || !strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS @keyspace@."+nativeMRCandidateTable+" (") {
		return nil, errors.New("invalid embedded ScyllaDB native MR discovery catalog release")
	}
	columns := catalogClusteredColumns("bucket", "int", "run_id", "text", map[string]string{
		"project_id": "text", "issue_id": "text", "request_key": "text",
	})
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: nativeMRDiscoveryCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(nativeMRDiscoveryCatalogCQL)))},
		tables:     []catalogTable{{name: nativeMRCandidateTable, comment: "mantis-execution:native-mr-candidates:v1", columns: columns}},
		statements: []string{statement},
	}), nil
}

func (db catalogDB) populateNativeMRDiscovery(ctx context.Context) error {
	if err := db.scanNativeMRDiscovery(ctx, true); err != nil {
		return err
	}
	return db.scanNativeMRDiscovery(ctx, false)
}

func (db catalogDB) scanNativeMRDiscovery(ctx context.Context, stage bool) error {
	index := newNativeMRCandidates(db.session, db.keyspace)
	runs := versionedRunsRepo(db.session, db.keyspace, catalogGitHTTPSVersion)
	source := qualifiedTable(db.keyspace, issueContentTable)
	query := "SELECT issue_id,kind,entry_id FROM " + source
	rows := db.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	defer rows.Close()
	var issue, key string
	var kind int
	for rows.Scan(&issue, &kind, &key) {
		if kind != issueDispatchReceiptKind {
			continue
		}
		var raw []byte
		var op gocql.UUID
		query := "SELECT payload,operation_id FROM " + source + " WHERE issue_id=? AND kind=? AND entry_id=?"
		if err := assignmentRead(db.session, ctx, query, issue, kind, key).Scan(&raw, &op); err != nil {
			return errors.Join(errNativeMRUnavailable, err)
		}
		receipt, err := decodeScyllaIssueDispatchReceipt(issue, key, raw, op)
		if err != nil {
			return errors.Join(errNativeMRUnavailable, err)
		}
		if receipt.State == issueDispatchDenied || receipt.ImportedGeneration != nil || receipt.Task.TriggerOrigin != "manual" {
			continue
		}
		var draft domain.Run
		if receipt.State == issueDispatchPublished {
			command, err := runs.readDispatchCommand(ctx, receipt.Intent.ProjectID, receipt.Intent.RunDispatchKey())
			if err != nil {
				return errors.Join(errNativeMRUnavailable, err)
			}
			if command.state == commandDeleted {
				continue
			}
			if command.state != commandActive || command.mySQLOrigin != nil || issueExecutionLinkFor(command) != receipt.link() {
				return errNativeMRUnavailable
			}
			draft = command.run
		} else {
			draft, err = receipt.draftRun()
			if err != nil {
				return errors.Join(errNativeMRUnavailable, err)
			}
		}
		run, eligible, err := candidateNativeMRRun(receipt, draft)
		if err != nil {
			return err
		}
		if !eligible {
			continue
		}
		if stage {
			if err := index.stage(ctx, run); err != nil {
				return err
			}
		} else if err := index.require(ctx, run); err != nil {
			return err
		}
	}
	return rows.Close()
}
