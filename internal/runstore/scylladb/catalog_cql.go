// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"

	"github.com/gocql/gocql"
)

var catalogKeyspaceName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

func validateKeyspace(keyspace string) error {
	if !catalogKeyspaceName.MatchString(keyspace) || strings.HasPrefix(keyspace, "system") {
		return errors.New("ScyllaDB execution requires a lowercase, dedicated application keyspace")
	}
	if keyspace == "mantis" || keyspace == "mantis_hub" {
		return errors.New("ScyllaDB execution cannot use a reserved Mantis Hub keyspace")
	}
	return nil
}

func qualifiedTable(keyspace, table string) string { return `"` + keyspace + `".` + table }

type catalogDB struct {
	session  *gocql.Session
	keyspace string
}

func (db catalogDB) checkKeyspace(ctx context.Context) error {
	if err := db.agree(ctx); err != nil {
		return err
	}
	const readKeyspace = `SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?`
	var durable bool
	var replication map[string]string
	err := db.session.QueryWithContext(ctx, readKeyspace, db.keyspace).Consistency(gocql.One).Scan(&durable, &replication)
	if errors.Is(err, gocql.ErrNotFound) {
		return errors.New("ScyllaDB execution keyspace must be provisioned before database initialization")
	}
	if err != nil {
		return catalogFailure(ctx, "could not inspect the ScyllaDB execution keyspace")
	}
	strategy := replication["class"]
	if !durable || len(replication) != 2 || strategy != "org.apache.cassandra.locator.NetworkTopologyStrategy" && strategy != "NetworkTopologyStrategy" {
		return errors.New("ScyllaDB execution requires durable writes and a single write data center using NetworkTopologyStrategy")
	}
	const readDC = `SELECT data_center FROM system.local WHERE key = 'local'`
	var currentDC string
	if err := db.session.QueryWithContext(ctx, readDC).Consistency(gocql.One).Scan(&currentDC); err != nil || currentDC == "" || currentDC == "class" {
		return catalogFailure(ctx, "could not confirm the ScyllaDB execution write data center")
	}
	factor, err := strconv.Atoi(replication[currentDC])
	if err != nil || factor < 1 {
		return errors.New("ScyllaDB execution requires replication in the connected write data center")
	}
	const readTablets = `SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = ?`
	var initial *int
	if err := db.session.QueryWithContext(ctx, readTablets, db.keyspace).Consistency(gocql.One).Scan(&initial); err != nil && !errors.Is(err, gocql.ErrNotFound) {
		return catalogFailure(ctx, "could not verify the ScyllaDB execution keyspace tablet configuration")
	}
	if initial != nil {
		return errors.New("ScyllaDB execution command LWT requires a vnode keyspace with tablets disabled")
	}
	return nil
}

func (db catalogDB) agree(ctx context.Context) error {
	if err := db.session.AwaitSchemaAgreement(ctx); err != nil {
		return catalogFailure(ctx, "ScyllaDB execution schema agreement could not be confirmed")
	}
	return nil
}

func (db catalogDB) executeSchema(ctx context.Context, statement string) error {
	cql := strings.ReplaceAll(statement, "@keyspace@", `"`+db.keyspace+`"`)
	if err := db.session.QueryWithContext(ctx, cql).DefaultTimestamp(false).Exec(); err != nil {
		return catalogFailure(ctx, "ScyllaDB execution DDL could not be confirmed")
	}
	return db.agree(ctx)
}

func (db catalogDB) listTables(ctx context.Context) (map[string]bool, error) {
	const query = `SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?`
	iter := db.session.QueryWithContext(ctx, query, db.keyspace).Consistency(gocql.One).Iter()
	tables := make(map[string]bool)
	for {
		var name string
		if !iter.Scan(&name) {
			break
		}
		tables[name] = true
	}
	if err := iter.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read tables in the ScyllaDB execution keyspace")
	}
	return tables, nil
}

func (db catalogDB) rejectUnmanagedObjects(ctx context.Context) error {
	for _, query := range []string{
		`SELECT view_name FROM system_schema.views WHERE keyspace_name = ? LIMIT 1`,
		`SELECT index_name FROM system_schema.indexes WHERE keyspace_name = ? LIMIT 1`,
		`SELECT type_name FROM system_schema.types WHERE keyspace_name = ? LIMIT 1`,
		`SELECT function_name FROM system_schema.functions WHERE keyspace_name = ? LIMIT 1`,
		`SELECT aggregate_name FROM system_schema.aggregates WHERE keyspace_name = ? LIMIT 1`,
	} {
		var name string
		err := db.session.QueryWithContext(ctx, query, db.keyspace).Consistency(gocql.One).Scan(&name)
		if err == nil {
			return errors.New("ScyllaDB execution keyspace contains a view, index, type, function or aggregate outside its catalog")
		}
		if !errors.Is(err, gocql.ErrNotFound) {
			return catalogFailure(ctx, "could not verify unmanaged objects in the ScyllaDB execution keyspace")
		}
	}
	return nil
}

func (db catalogDB) checkTable(ctx context.Context, expected catalogTable) (bool, error) {
	observed, found, err := db.readTable(ctx, expected.name)
	if err != nil || !found {
		return found, err
	}
	return true, compareCatalogTable(observed, expected)
}

func (db catalogDB) readTable(ctx context.Context, name string) (catalogTable, bool, error) {
	const tableQuery = `SELECT default_time_to_live, comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?`
	observed := catalogTable{name: name}
	err := db.session.QueryWithContext(ctx, tableQuery, db.keyspace, name).Consistency(gocql.One).Scan(&observed.ttl, &observed.comment)
	if errors.Is(err, gocql.ErrNotFound) {
		return catalogTable{}, false, nil
	}
	if err != nil {
		return catalogTable{}, false, catalogFailure(ctx, "could not read ScyllaDB execution table metadata")
	}
	const columnQuery = `SELECT column_name, type, kind, clustering_order, position FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?`
	observed.columns = make(map[string]catalogColumn)
	iter := db.session.QueryWithContext(ctx, columnQuery, db.keyspace, name).Consistency(gocql.One).Iter()
	for {
		var name string
		var spec catalogColumn
		if !iter.Scan(&name, &spec.dataType, &spec.kind, &spec.order, &spec.position) {
			break
		}
		spec.order = strings.ToLower(spec.order)
		observed.columns[name] = spec
	}
	if err := iter.Close(); err != nil {
		return catalogTable{}, false, catalogFailure(ctx, "could not read ScyllaDB execution column metadata")
	}
	return observed, true, nil
}

func compareCatalogTable(observed, expected catalogTable) error {
	if observed.ttl != expected.ttl || observed.comment != expected.comment {
		return fmt.Errorf("ScyllaDB execution table %q has unexpected TTL or ownership marker", expected.name)
	}
	if !maps.Equal(observed.columns, expected.columns) {
		return fmt.Errorf("ScyllaDB execution table %q has unexpected columns, types or primary key", expected.name)
	}
	return nil
}

const catalogRecordFields = "version, filename, sha256, batch_id, state, started_at, applied_at"

func (db catalogDB) historyTable() string { return qualifiedTable(db.keyspace, catalogHistoryTable) }

func (db catalogDB) records(ctx context.Context, limit int) ([]catalogRecord, error) {
	query := "SELECT " + catalogRecordFields + " FROM " + db.historyTable() + " LIMIT " + strconv.Itoa(limit)
	iter := db.session.QueryWithContext(ctx, query).Consistency(gocql.LocalQuorum).Iter()
	var result []catalogRecord
	for {
		var item catalogRecord
		if !iter.Scan(&item.version, &item.filename, &item.digest, &item.batch, &item.state, &item.startedAt, &item.appliedAt) {
			break
		}
		result = append(result, item)
	}
	if err := iter.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read the ScyllaDB execution migration history")
	}
	return result, nil
}

func (db catalogDB) serialRecord(ctx context.Context, version int) (catalogRecord, error) {
	query := "SELECT " + catalogRecordFields + " FROM " + db.historyTable() + " WHERE version = ?"
	var item catalogRecord
	err := db.session.QueryWithContext(ctx, query, version).Consistency(gocql.LocalSerial).
		Scan(&item.version, &item.filename, &item.digest, &item.batch, &item.state, &item.startedAt, &item.appliedAt)
	if err != nil {
		return item, catalogFailure(ctx, "could not confirm the ScyllaDB execution migration audit record")
	}
	return item, nil
}

func (db catalogDB) catalogLWT(ctx context.Context, query string, args ...any) (bool, error) {
	return db.session.QueryWithContext(ctx, query, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
}

func (db catalogDB) prepare(ctx context.Context, step catalogMigration) (catalogRecord, error) {
	return db.prepareWithBatch(ctx, step, rand.Text())
}

// An existing LWT winner is returned unchanged. Callers requiring a specific
// batch must compare the serial result with their independently verified pin.
func (db catalogDB) prepareWithBatch(ctx context.Context, step catalogMigration, batch string) (catalogRecord, error) {
	query := `INSERT INTO ` + db.historyTable() + ` (version, filename, sha256, batch_id, state, started_at)
		VALUES (?, ?, ?, ?, ?, toTimestamp(now())) IF NOT EXISTS`
	_, writeErr := db.catalogLWT(ctx, query, step.Version, step.Filename, step.SHA256, batch, catalogPrepared)
	row, err := db.serialRecord(ctx, step.Version)
	if err != nil && writeErr != nil {
		return catalogRecord{}, catalogFailure(ctx, "ScyllaDB execution migration preparation could not be confirmed")
	}
	return row, err
}

func (db catalogDB) seal(ctx context.Context, row catalogRecord) error {
	query := `UPDATE ` + db.historyTable() + ` SET state = ?, applied_at = toTimestamp(now()) WHERE version = ?
		IF state = ? AND filename = ? AND sha256 = ? AND batch_id = ?`
	applied, err := db.catalogLWT(ctx, query, catalogApplied, row.version, catalogPrepared, row.filename, row.digest, row.batch)
	if err == nil && applied {
		return nil
	}
	observed, err := db.serialRecord(ctx, row.version)
	if err == nil && observed.filename == row.filename && observed.digest == row.digest && observed.batch == row.batch &&
		observed.state == catalogApplied && !observed.appliedAt.IsZero() {
		return nil
	}
	return catalogFailure(ctx, "ScyllaDB execution migration application could not be confirmed")
}

func catalogFailure(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New(message)
}
