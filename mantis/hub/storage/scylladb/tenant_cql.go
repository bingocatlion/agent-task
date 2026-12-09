// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

// OpenTenants enables the tenant store only after auditing the installed schema.
func OpenTenants(ctx context.Context, cfg Config) (*TenantStore, error) {
	db, err := connectCatalog(ctx, cfg)
	if err != nil {
		return nil, err
	}
	schema := Schema{db: db, close: db.session.Close, ownership: &migrationLeaseCoordinator{db: db}, instanceID: cfg.InstanceID}
	status, err := schema.Audit(ctx)
	if err != nil {
		db.session.Close()
		return nil, err
	}
	if status.Version != status.TargetVersion || len(status.Pending) != 0 {
		db.session.Close()
		return nil, errors.New("ScyllaDB catalog is not ready; apply CQL migrations using mantis-hub init -driver scylladb")
	}
	return &TenantStore{db: db, close: db.session.Close}, nil
}

func (db *cqlCatalog) readHead(ctx context.Context, tenant string) (tenantHead, error) {
	return db.readHeadAt(ctx, tenant, gocql.LocalSerial)
}

// readHeadHint proposes a root for serial confirmation or identifies work
// already superseded before staging. It does not authorize reads or writes.
func (db *cqlCatalog) readHeadHint(ctx context.Context, tenant string) (tenantHead, error) {
	return db.readHeadAt(ctx, tenant, gocql.LocalQuorum)
}

func (db *cqlCatalog) readHeadAt(ctx context.Context, tenant string, consistency gocql.Consistency) (tenantHead, error) {
	statement := `SELECT revision, storage_epoch, root_ref, committed_at FROM ` + db.keyspace() + `.tenant_heads WHERE tenant_id = ?`
	var head tenantHead
	var storedRoot string
	err := db.session.QueryWithContext(ctx, statement, tenant).Consistency(consistency).
		Scan(&head.revision, &head.epoch, &storedRoot, &head.committedAt)
	if errors.Is(err, gocql.ErrNotFound) {
		return tenantHead{}, nil
	}
	if err != nil {
		return tenantHead{}, cqlReadError(ctx, err, "could not read the ScyllaDB tenant commit head")
	}
	head.root, head.packed = strings.CutPrefix(storedRoot, packedRootPrefix)
	if head == (tenantHead{}) || !validTenantHead(head) {
		return tenantHead{}, ErrNodeIntegrity
	}
	return head, nil
}

// cqlReadError classifies failures before a publication attempt. Writers
// retain their separate unknown-commit handling for an uncertain CAS.
func cqlReadError(ctx context.Context, err error, message string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var requestErr interface {
		error
		GetCode() int
	}
	if errors.As(err, &requestErr) {
		switch requestErr.GetCode() {
		case gocql.ErrCodeUnavailable, gocql.ErrCodeOverloaded, gocql.ErrCodeBootstrapping,
			gocql.ErrCodeReadTimeout, gocql.ErrCodeReadFailure:
			return runtimeFault("STORAGE_UNAVAILABLE", message)
		}
	}
	if errors.Is(err, gocql.ErrTimeoutNoResponse) || errors.Is(err, gocql.ErrNoConnections) ||
		errors.Is(err, gocql.ErrNoConnectionsInPool) || errors.Is(err, gocql.ErrConnectionClosed) {
		return runtimeFault("STORAGE_UNAVAILABLE", message)
	}
	return probeError(ctx, message)
}

// Older writers reject a prefixed root, and their pre-upgrade head CAS cannot
// match it after publication. The trie itself still uses plain content hashes.
const packedRootPrefix = "packed-v2:"

func (head tenantHead) storedRoot() string {
	if head.packed {
		return packedRootPrefix + head.root
	}
	return head.root
}

func (db *cqlCatalog) compareHead(ctx context.Context, tenant string, previous, next tenantHead) (bool, error) {
	table := db.keyspace() + `.tenant_heads`
	var applied bool
	var err error
	if previous == (tenantHead{}) {
		applied, err = db.executeCAS(ctx, `INSERT INTO `+table+` (tenant_id, revision, storage_epoch, root_ref, committed_at) VALUES (?, ?, ?, ?, ?) IF NOT EXISTS`,
			tenant, next.revision, next.epoch, next.storedRoot(), next.committedAt)
	} else {
		applied, err = db.executeCAS(ctx, `UPDATE `+table+` SET revision = ?, storage_epoch = ?, root_ref = ?, committed_at = ? WHERE tenant_id = ? IF revision = ? AND storage_epoch = ? AND root_ref = ?`,
			next.revision, next.epoch, next.storedRoot(), next.committedAt, tenant, previous.revision, previous.epoch, previous.storedRoot())
	}
	if err != nil {
		return false, probeError(ctx, "ScyllaDB tenant head LWT result was not confirmed")
	}
	return applied, nil
}

func bucketFor(ref string) (int, error) {
	if !validNodeRef(ref) {
		return 0, ErrNodeIntegrity
	}
	value, err := strconv.ParseUint(ref[:2], 16, 8)
	return int(value), err
}

func (db *cqlCatalog) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	bucket, err := bucketFor(ref)
	if err != nil {
		return nil, err
	}
	statement := `SELECT content_sha256, body FROM ` + db.keyspace() + `.immutable_nodes WHERE tenant_id = ? AND bucket = ? AND node_ref = ?`
	var digest string
	var body []byte
	err = db.session.QueryWithContext(ctx, statement, tenant, bucket, ref).Consistency(gocql.LocalQuorum).Scan(&digest, &body)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, cqlReadError(ctx, err, "could not read the ScyllaDB tenant node at quorum")
	}
	if digest != ref || contentRef(body) != ref {
		return nil, ErrNodeIntegrity
	}
	return body, nil
}

type nodeBucketRead struct {
	bucket int
	refs   []string
}

const (
	// Small write and read verifications keep the normal number of outstanding queries.
	nodeReadWindow = 24
	// Large snapshots can fill a wider window across independent partitions.
	wideNodeReadWindow = 64
)

// readNodes restricts each quorum read to one tenant/bucket partition.
// The caller verifies the returned bodies by digest or against exact staged bytes.
func (db *cqlCatalog) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	return db.readNodeSet(ctx, tenant, refs, true)
}

// readAvailableNodes uses the same quorum reads, allowing absent objects
// only when the caller is staging a write and can insert those objects.
func (db *cqlCatalog) readAvailableNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	return db.readNodeSet(ctx, tenant, refs, false)
}

func (db *cqlCatalog) readNodeSet(ctx context.Context, tenant string, refs []string, requireAll bool) (map[string][]byte, error) {
	var partitions [256][]string
	for _, ref := range refs {
		bucket, err := bucketFor(ref)
		if err != nil {
			return nil, err
		}
		partitions[bucket] = append(partitions[bucket], ref)
	}
	var reads []nodeBucketRead
	for bucket, refs := range partitions {
		for part := range slices.Chunk(refs, 64) {
			reads = append(reads, nodeBucketRead{bucket: bucket, refs: part})
		}
	}
	if len(reads) == 1 {
		return db.readNodeBucket(ctx, tenant, reads[0], requireAll)
	}
	nodes := make(map[string][]byte, len(refs))
	window := nodeReadWindow
	if len(reads) >= wideNodeReadWindow {
		window = wideNodeReadWindow
	}
	for batch := range slices.Chunk(reads, window) {
		var group sync.WaitGroup
		results := make([]map[string][]byte, len(batch))
		failures := make([]error, len(batch))
		for i, read := range batch {
			group.Go(func() { results[i], failures[i] = db.readNodeBucket(ctx, tenant, read, requireAll) })
		}
		group.Wait()
		if err := errors.Join(failures...); err != nil {
			return nil, err
		}
		for _, result := range results {
			maps.Copy(nodes, result)
		}
	}
	return nodes, nil
}

func (db *cqlCatalog) readNodeBucket(ctx context.Context, tenant string, read nodeBucketRead, requireAll bool) (map[string][]byte, error) {
	statement := `SELECT node_ref, content_sha256, body FROM ` + db.keyspace() + `.immutable_nodes WHERE tenant_id = ? AND bucket = ? AND node_ref IN ?`
	iter := db.session.QueryWithContext(ctx, statement, tenant, read.bucket, read.refs).Consistency(gocql.LocalQuorum).Iter()
	expected := make(map[string]struct{}, len(read.refs))
	for _, ref := range read.refs {
		expected[ref] = struct{}{}
	}
	rows := make(map[string][]byte, len(read.refs))
	for {
		var ref, digest string
		var body []byte
		if !iter.Scan(&ref, &digest, &body) {
			break
		}
		if _, ok := expected[ref]; !ok || digest != ref {
			return nil, errors.Join(ErrNodeIntegrity, iter.Close())
		}
		delete(expected, ref)
		// gocql copies the frame into the fresh destination slice on each Scan.
		rows[ref] = body
	}
	if err := iter.Close(); err != nil {
		return nil, cqlReadError(ctx, err, "could not read the ScyllaDB tenant node batch at quorum")
	}
	if requireAll && len(expected) != 0 {
		return nil, ErrNodeIntegrity
	}
	return rows, nil
}

func (db *cqlCatalog) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	bucket, err := bucketFor(ref)
	if err != nil {
		return err
	}
	_, err = db.executeCAS(ctx, db.insertNodeStatement(), tenant, bucket, ref, ref, body, "node_"+rand.Text())
	if err != nil {
		return probeError(ctx, "ScyllaDB tenant node staging result was not confirmed")
	}
	return nil
}

func (db *cqlCatalog) insertNodeStatement() string {
	return `INSERT INTO ` + db.keyspace() + `.immutable_nodes (tenant_id, bucket, node_ref, content_sha256, body, created_at, incarnation) VALUES (?, ?, ?, ?, ?, toTimestamp(now()), ?) IF NOT EXISTS`
}

func (db *cqlCatalog) insertNodeGroup(ctx context.Context, tenant string, refs []string, bodies map[string][]byte) (bool, error) {
	if len(refs) < 2 || len(refs) > maxConditionalNodeGroupRefs {
		return false, nil
	}
	bucket, err := bucketFor(refs[0])
	if err != nil {
		return false, err
	}
	var size int
	for _, ref := range refs {
		actual, err := bucketFor(ref)
		if err != nil || actual != bucket {
			return false, ErrNodeIntegrity
		}
		size += len(bodies[ref])
	}
	// Keep large encrypted objects on the existing single-row path.
	if size > maxConditionalNodeGroupBytes {
		return false, nil
	}
	batch := db.session.BatchWithContext(ctx, gocql.LoggedBatch).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	statement := db.insertNodeStatement()
	for _, ref := range refs {
		batch.Query(statement, tenant, bucket, ref, ref, bodies[ref], "node_"+rand.Text())
	}
	applied, iter, err := db.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	return applied, err
}

func (db *cqlCatalog) visitTenantNodes(ctx context.Context, tenant string, visit func(string, time.Time) error) error {
	statement := `SELECT node_ref, created_at FROM ` + db.keyspace() + `.immutable_nodes WHERE tenant_id = ? AND bucket = ?`
	for bucket := range 256 {
		iter := db.session.QueryWithContext(ctx, statement, tenant, bucket).Consistency(gocql.LocalQuorum).PageSize(256).Iter()
		for {
			var ref string
			var at time.Time
			if !iter.Scan(&ref, &at) {
				break
			}
			observedBucket, err := bucketFor(ref)
			if err != nil || observedBucket != bucket {
				return errors.Join(ErrNodeIntegrity, iter.Close())
			}
			if err := visit(ref, at); err != nil {
				return errors.Join(err, iter.Close())
			}
		}
		if err := iter.Close(); err != nil {
			return cqlReadError(ctx, err, "could not inspect the ScyllaDB tenant node inventory")
		}
	}
	return nil
}

var _ nativeTenantProtection = (*cqlCatalog)(nil)

func (db *cqlCatalog) protectionGroup() string {
	return db.tenantQueueScope
}

func (db *cqlCatalog) readProtection(ctx context.Context, tenant string) (tenantProtectionState, error) {
	return db.readProtectionAt(ctx, tenant, gocql.LocalSerial)
}

func (db *cqlCatalog) readProtectionHint(ctx context.Context, tenant string) (tenantProtectionState, error) {
	return db.readProtectionAt(ctx, tenant, gocql.LocalQuorum)
}

func (db *cqlCatalog) readProtectionAt(ctx context.Context, tenant string, consistency gocql.Consistency) (tenantProtectionState, error) {
	statement := `SELECT revision, body FROM ` + db.keyspace() + `.tenant_protection WHERE tenant_id = ?`
	var revision int64
	var body []byte
	err := db.session.QueryWithContext(ctx, statement, tenant).Consistency(consistency).Scan(&revision, &body)
	if errors.Is(err, gocql.ErrNotFound) {
		return tenantProtectionState{}, nil
	}
	if err != nil {
		return tenantProtectionState{}, cqlReadError(ctx, err, "could not read the ScyllaDB tenant protection state")
	}
	var state tenantProtectionState
	if err := json.Unmarshal(body, &state); err != nil || revision <= 0 || state.Revision != revision {
		return tenantProtectionState{}, ErrNodeIntegrity
	}
	return state, nil
}

func (db *cqlCatalog) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	table := db.keyspace() + `.tenant_protection`
	body, err := json.Marshal(after)
	if err != nil {
		return false, err
	}
	var applied bool
	if before == 0 {
		applied, err = db.executeCAS(ctx, `INSERT INTO `+table+` (tenant_id, revision, body) VALUES (?, ?, ?) IF NOT EXISTS`,
			tenant, after.Revision, body)
	} else {
		applied, err = db.executeCAS(ctx, `UPDATE `+table+` SET revision = ?, body = ? WHERE tenant_id = ? IF revision = ?`,
			after.Revision, body, tenant, before)
	}
	if err != nil {
		return false, probeError(ctx, "ScyllaDB tenant protection LWT result was not confirmed")
	}
	return applied, nil
}

var _ tenantNodeRemoval = (*cqlCatalog)(nil)

func (db *cqlCatalog) readCollectionNode(ctx context.Context, tenant, ref string) (collectionNode, bool, error) {
	bucket, err := bucketFor(ref)
	if err != nil {
		return collectionNode{}, false, err
	}
	statement := `SELECT content_sha256, incarnation, created_at FROM ` + db.keyspace() + `.immutable_nodes WHERE tenant_id = ? AND bucket = ? AND node_ref = ?`
	var digest string
	var incarnation *string
	row := collectionNode{Ref: ref}
	err = db.session.QueryWithContext(ctx, statement, tenant, bucket, ref).Consistency(gocql.LocalSerial).
		Scan(&digest, &incarnation, &row.CreatedAt)
	if errors.Is(err, gocql.ErrNotFound) {
		return collectionNode{}, false, nil
	}
	if err != nil {
		return collectionNode{}, false, cqlReadError(ctx, err, "could not verify the selected ScyllaDB node")
	}
	if digest != ref {
		return collectionNode{}, false, ErrNodeIntegrity
	}
	if incarnation != nil {
		row.Incarnation = *incarnation
		if row.Incarnation == "" {
			return collectionNode{}, false, ErrNodeIntegrity
		}
	}
	return row, true, nil
}

func (db *cqlCatalog) stampCollectionNode(ctx context.Context, tenant string, row collectionNode, incarnation string) error {
	bucket, err := bucketFor(row.Ref)
	if err != nil {
		return err
	}
	statement := `UPDATE ` + db.keyspace() + `.immutable_nodes SET incarnation = ? WHERE tenant_id = ? AND bucket = ? AND node_ref = ? IF incarnation = null AND created_at = ? AND content_sha256 = ?`
	_, err = db.executeCAS(ctx, statement, incarnation, tenant, bucket, row.Ref, row.CreatedAt, row.Ref)
	if err != nil {
		return probeError(ctx, "could not confirm the ScyllaDB node incarnation")
	}
	return nil
}

func (db *cqlCatalog) deleteCollectionNode(ctx context.Context, tenant string, row collectionNode) (bool, error) {
	bucket, err := bucketFor(row.Ref)
	if err != nil || row.Incarnation == "" {
		return false, ErrNodeIntegrity
	}
	statement := `DELETE FROM ` + db.keyspace() + `.immutable_nodes WHERE tenant_id = ? AND bucket = ? AND node_ref = ? IF incarnation = ? AND content_sha256 = ?`
	applied, err := db.executeCAS(ctx, statement, tenant, bucket, row.Ref, row.Incarnation, row.Ref)
	if err != nil {
		return false, probeError(ctx, "could not confirm conditional ScyllaDB node deletion")
	}
	return applied, nil
}
