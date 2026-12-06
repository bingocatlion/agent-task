// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type observedGraphBlobStore struct {
	graphblob.JournalStore
	writes, reads, removals atomic.Int64
}

func (s *observedGraphBlobStore) Put(ctx context.Context, repo, digest string, body []byte) error {
	s.writes.Add(1)
	return s.JournalStore.Put(ctx, repo, digest, body)
}

func (s *observedGraphBlobStore) Open(ctx context.Context, repo, digest string) (io.ReadCloser, error) {
	s.reads.Add(1)
	return s.JournalStore.Open(ctx, repo, digest)
}

func (s *observedGraphBlobStore) RemoveCandidate(ctx context.Context, repo string, candidate graphblob.Candidate) (bool, error) {
	s.removals.Add(1)
	return s.JournalStore.RemoveCandidate(ctx, repo, candidate)
}

func TestPostgresGraphMaintenance_ProtectsReadersPublishersAndBackupCopies(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("MANTIS_POSTGRES_GRAPH_RETENTION_TEST_DSN")
	if dsn == "" {
		t.Fatal("an isolated PostgreSQL graph retention fixture is required")
	}
	root := filepath.Join(t.TempDir(), "graphs")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "keys.json")
	keyJSON := fmt.Sprintf(`{"active":"fixture","keys":{"fixture":%q}}`, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xf1}, 32)))
	if err := os.WriteFile(keyFile, []byte(keyJSON), 0600); err != nil {
		t.Fatal(err)
	}
	blobs := &observedGraphBlobStore{JournalStore: graphblob.Local{Directory: root}}
	open := func() *Schema {
		t.Helper()
		schema, err := Open(ctx, dsn, Options{ContentKeyFile: keyFile, GraphBlobs: blobs})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = schema.Close() })
		return schema
	}
	a, b := open(), open()
	var db string
	var tls, empty bool
	if err := a.pool.QueryRow(ctx, `SELECT current_database(), (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()),
		to_regnamespace('mantis') IS NULL`).Scan(&db, &tls, &empty); err != nil || db != "mantis_test_graph_retention" || !tls || !empty {
		t.Fatalf("expected a fresh TLS fixture database: %q (%v, %v), %v", db, tls, empty, err)
	}
	basePlan := a.scripts
	a.scripts = a.scripts[:knowledgeRetentionBatchVersion-1]
	previous, err := a.Migrate(ctx)
	a.scripts = basePlan
	if err != nil || previous.Version != knowledgeRetentionBatchVersion-1 {
		t.Fatalf("could not initialize the SQL 044 baseline: %v", err)
	}
	current, err := b.Migrate(ctx)
	if err != nil || current.Version != latestSchemaVersion || len(current.Recorded) != latestSchemaVersion-previous.Version ||
		current.Recorded[0].Version != knowledgeRetentionBatchVersion ||
		!reflect.DeepEqual(previous.History, current.History[:len(previous.History)]) {
		t.Fatalf("SQL 045 was not the first audited upgrade or the SQL 044 ledger changed: %v", err)
	}
	const owner = "postgres-graph-retention-fixture-owner"
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	if err := a.BootstrapRuntimeOwner(ctx, key.Tenant, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	repo, err := a.LinkRuntimeRepository(ctx, key, owner, storage.RuntimeRepository{ID: "repo", Project: key.Project, Remote: "https://fixture.invalid/graph.git", OpenSpecRoot: "openspec"})
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo.ID}
	input := storage.GraphBuildInput{Profile: codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)}}
	prepare := func(version int64, hash string) storage.GraphBuild {
		t.Helper()
		branches := []storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat(hash, 40)}}
		if _, err := a.PublishRuntimeBranchInventory(ctx, ref, owner, version, "main", branches); err != nil {
			t.Fatal(err)
		}
		build, err := a.PrepareRuntimeGraph(ctx, ref, owner, input)
		if err != nil {
			t.Fatal(err)
		}
		return build
	}
	content := []byte("first graph payload")
	first := storage.RuntimeGraphArtifact{Body: content, Digest: graphDigest(content)}
	published, err := a.PublishRuntimeGraph(ctx, ref, owner, prepare(0, "a"), first)
	if err != nil {
		t.Fatal(err)
	}
	build := prepare(1, "b")
	next := []byte("second graph payload")
	staged := filepath.Join(root, runtimeGraphDirectory(ref), ".stage-Abandoned")
	if err := os.WriteFile(staged, []byte("uncommitted"), 0600); err != nil {
		t.Fatal(err)
	}
	yesterday := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(staged, yesterday, yesterday); err != nil {
		t.Fatal(err)
	}
	policy := storage.RuntimeKnowledgeRetention{BlobMinAgeHours: 24, MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: key.Project, FileKeepVersions: 50, FileMaxAgeHours: 4320, Limit: 10, Apply: true,
	}}
	expectBusy := func() {
		t.Helper()
		_, err := a.RetainRuntimeKnowledge(ctx, key, owner, policy)
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != "CONFLICT" {
			t.Fatalf("cleanup passed an active graph operation: %v", err)
		}
		if _, err := os.Stat(staged); err != nil {
			t.Fatalf("cleanup changed the stage under a graph operation: %v", err)
		}
	}
	projectLock, err := a.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = projectLock.Rollback(context.Background()) }()
	if _, err := projectLock.Exec(ctx, `SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, key.Tenant, key.Project); err != nil {
		t.Fatal(err)
	}
	reader, publisher := make(chan error, 1), make(chan error, 1)
	go func() {
		body, err := b.RuntimeGraphArtifact(ctx, ref, owner, storage.GraphStatus{Snapshot: &published.Snapshot})
		if err == nil && !bytes.Equal(body, content) {
			err = errors.New("historical graph changed during read")
		}
		reader <- err
	}()
	go func() {
		result, err := b.PublishRuntimeGraph(ctx, ref, owner, build, storage.RuntimeGraphArtifact{Body: next, Digest: graphDigest(next)})
		if err == nil && !result.Current {
			err = errors.New("new graph did not become current")
		}
		publisher <- err
	}()
	waitForGraphSharedLocks(ctx, t, a, true, 2)
	expectBusy()
	if err := projectLock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(<-reader, <-publisher); err != nil {
		t.Fatal(err)
	}

	maintenance, err := a.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = maintenance.Rollback(context.Background()) }()
	if _, err := maintenance.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", graphMaintenanceLock); err != nil {
		t.Fatal(err)
	}
	copying, release, backup := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := b.DumpSnapshotWithGraphs(ctx, dsn, io.Discard, func(files []storage.SnapshotFile) error {
			close(copying)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
			if len(files) != 3 {
				return fmt.Errorf("backup snapshot missed the graph committed before lock acquisition: files = %d, want 3", len(files))
			}
			for _, entry := range files {
				object, err := b.OpenSnapshotGraph(ctx, entry)
				if err != nil {
					return err
				}
				raw, err := io.ReadAll(object)
				if err := errors.Join(err, object.Close()); err != nil {
					return err
				}
				if graphDigest(raw) != entry.SHA256 {
					return errors.New("backup object checksum did not match manifest")
				}
			}
			return nil
		})
		backup <- err
	}()
	waitForGraphSharedLocks(ctx, t, a, false, 1)
	// Save a snapshot while the new backup is waiting for the maintenance guard.
	latest := build
	latest.Commit = strings.Repeat("c", 40)
	latestBody := []byte("third graph committed while backup waits")
	if _, err := a.publishRuntimeGraphSnapshot(ctx, maintenance, ref, latest, storage.RuntimeGraphArtifact{
		Body: latestBody, Digest: graphDigest(latestBody),
	}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := maintenance.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-copying:
	case err := <-backup:
		t.Fatalf("backup stopped before graph copy: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	expectBusy()
	close(release)
	if err := <-backup; err != nil {
		t.Fatal(err)
	}
	out, err := a.RetainRuntimeKnowledge(ctx, key, owner, policy)
	if err != nil || out.GraphObjects != 1 {
		t.Fatalf("cleanup after backup removed %d objects: %v", out.GraphObjects, err)
	}
	if writes, reads, removals := blobs.writes.Load(), blobs.reads.Load(), blobs.removals.Load(); writes != 3 || reads < 4 || removals != 1 {
		t.Fatalf("expected three graph writes, query and backup reads, and one guarded removal through injected storage; got %d, %d, %d", writes, reads, removals)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("aged stage survived cleanup: %v", err)
	}
	t.Log("real reader, publisher and post-pg_dump graph copy each fenced retention; backup captured a graph committed before the guard, and cleanup resumed after release")
	t.Run("interrupted batch resumes from a separate pool", func(t *testing.T) {
		verifyRuntimeRetentionResume(ctx, t, a, b, ref, dsn, owner, root, yesterday)
	})
	t.Run("repository and graph writes survive commit reply loss", func(t *testing.T) {
		verifyPostgresGraphCommandReadback(t, a, b, key.Tenant, owner, blobs)
	})
	t.Run("knowledge_writes_survive_commit_reply_loss", func(t *testing.T) {
		verifyPostgresKnowledgeCommandReadback(t, a, b, key.Tenant, owner)
	})
	t.Run("retention_commit_reply_loss", func(t *testing.T) {
		verifyPostgresRetentionCommitReadback(t, a, b, key.Tenant, owner, root, yesterday)
	})
	t.Run("presence_commit_reply_loss", func(t *testing.T) {
		verifyPostgresPresenceCommitReadback(t, a, b, key.Tenant, owner)
	})
}

type interruptedRuntimeRetention struct {
	graphblob.JournalStore
	removed string
}

func (s *interruptedRuntimeRetention) RemoveCandidate(ctx context.Context, directory string, candidate graphblob.Candidate) (bool, error) {
	deleted, err := s.JournalStore.RemoveCandidate(ctx, directory, candidate)
	if err != nil || !deleted {
		return deleted, err
	}
	s.removed = candidate.(graphblob.JournalCandidate).RetentionName()
	return true, io.ErrUnexpectedEOF
}

func verifyRuntimeRetentionResume(ctx context.Context, t *testing.T, writer, peer *Schema, ref storage.RuntimeRepositoryRef, dsn, owner, root string, old time.Time) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	key := ref.ProjectKey
	file := storage.MemoryRef{Project: key.Project, Scope: "file", Key: "workstation/AGENTS.md"}
	for _, body := range []string{"Oldest", "Older", "Current"} {
		_, err := writer.PutRuntimeMemory(ctx, key, owner, storage.RuntimeMemoryWrite{MemoryRef: file, Body: body})
		check(err)
	}
	_, err := writer.pool.Exec(ctx, `UPDATE mantis.memory_entries SET created_at=$1 WHERE tenant_id=$2 AND project_id=$3 AND scope='file' AND memory_key=$4`,
		old, key.Tenant, key.Project, file.Key)
	check(err)
	blobs := writer.graphBlobs.(graphblob.JournalStore)
	writeObject := func(name string) string {
		t.Helper()
		path := filepath.Join(root, runtimeGraphDirectory(ref), name)
		check(os.WriteFile(path, []byte("old bytes"), 0600))
		check(os.Chtimes(path, old, old))
		return path
	}
	pathA := writeObject(".stage-OldA")
	pathB := writeObject(".stage-OldB")
	fault := &interruptedRuntimeRetention{JournalStore: blobs}
	writer.graphBlobs = fault
	defer func() { writer.graphBlobs = blobs }()
	policy := storage.RuntimeKnowledgeRetention{BlobMinAgeHours: 24, RequestID: "original-graph-retention", MemoryFileRetentionInput: storage.MemoryFileRetentionInput{
		Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 2, Apply: true,
	}}
	if _, err := writer.RetainRuntimeKnowledge(ctx, key, owner, policy); !errors.Is(err, io.ErrUnexpectedEOF) || fault.removed == "" {
		t.Fatalf("expected actual deletion before disconnect: %q, %v", fault.removed, err)
	}
	replacement := pathB
	if filepath.Base(pathB) == fault.removed {
		replacement = pathA
	}
	staging := replacement + ".fixture"
	check(os.WriteFile(staging, []byte("new bytes"), 0600))
	check(os.Chtimes(staging, old, old))
	check(os.Rename(staging, replacement))
	late := writeObject(".stage-Late")
	changed := policy
	changed.Limit = 1
	_, err = peer.RetainRuntimeKnowledge(ctx, key, owner, changed)
	var conflict *storage.TaskClaimError
	if !errors.As(err, &conflict) || conflict.Code != "CONFLICT" {
		t.Fatalf("different parameters resumed an unfinished PostgreSQL batch: %v", err)
	}
	if _, err := peer.DumpSnapshotWithGraphs(ctx, dsn, io.Discard, nil); err == nil || !strings.Contains(err.Error(), "pending knowledge retention") {
		t.Fatalf("backup did not reject the unfinished batch: %v", err)
	}
	if err := taskTransaction(ctx, peer.pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		return requireDrainedReturnCutover(ctx, tx)
	}); err == nil || !strings.Contains(err.Error(), "pending knowledge retention") {
		t.Fatalf("return freeze guard accepted the unfinished batch: %v", err)
	}
	_, err = peer.PutRuntimeMemory(ctx, key, owner, storage.RuntimeMemoryWrite{MemoryRef: file, Body: "New current"})
	check(err)
	result, err := peer.RetainRuntimeKnowledge(ctx, key, owner, policy)
	check(err)
	if result != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 2, GraphObjects: 1}) {
		t.Fatalf("wrong result for original batch: %+v", result)
	}
	for _, path := range []string{replacement, late} {
		_, err := os.Stat(path)
		check(err)
	}
	file.Version = 3
	current, err := peer.ReadRuntimeMemory(ctx, key, owner, file)
	check(err)
	if current.Body != "Current" {
		t.Fatalf("a version that became prunable after preparing was removed: %+v", current)
	}
	replay, err := writer.RetainRuntimeKnowledge(ctx, key, owner, policy)
	check(err)
	if replay != result {
		t.Fatalf("wrong replay: %+v, want %+v", replay, result)
	}
	t.Run("settled receipt survives a held maintenance lock", func(t *testing.T) {
		// given
		const agentToken = "postgres-retention-replay-fixture-agent"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: "retention-replay-agent",
			Name: "Retention replay fixture", Scope: "write", Credential: agentToken, OwnerCredential: owner}); err != nil {
			t.Fatal(err)
		}
		before, err := writer.SnapshotRuntimeProject(ctx, key, owner)
		if err != nil {
			t.Fatal(err)
		}
		err = peer.withGraphMaintenanceConnection(ctx, false, func(_ *pgx.Conn) error {
			// when
			got, err := writer.RetainRuntimeKnowledge(ctx, key, owner, policy)

			// then
			if err != nil || got != result {
				return fmt.Errorf("settled PostgreSQL receipt depended on the maintenance lock: %+v (%w)", got, err)
			}
			var failure *storage.TaskClaimError
			_, err = writer.RetainRuntimeKnowledge(ctx, key, owner, changed)
			if !errors.As(err, &failure) || failure.Code != "CONFLICT" || !strings.Contains(failure.Message, "different command parameters") {
				return fmt.Errorf("changed parameters did not produce a receipt conflict: %w", err)
			}
			_, err = writer.RetainRuntimeKnowledge(ctx, key, agentToken, policy)
			if !errors.As(err, &failure) || failure.Code != "FORBIDDEN" {
				return fmt.Errorf("the receipt was readable by a non-Owner: %w", err)
			}
			newRequest := policy
			newRequest.RequestID = "needs-graph-advisory-lock"
			_, err = writer.RetainRuntimeKnowledge(ctx, key, owner, newRequest)
			if !errors.As(err, &failure) || failure.Code != "CONFLICT" || !strings.Contains(failure.Message, "Graph maintenance is busy") {
				return fmt.Errorf("new cleanup did not respect the advisory lock: %w", err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		after, err := writer.ReadRuntimeProjectEvents(ctx, key, owner, before.Cursor, true)
		if err != nil || after.Next != before.Cursor || len(after.Items) != 0 {
			t.Fatalf("replay or a rejected request changed the event stream: %+v (%v)", after, err)
		}
	})
	_, err = peer.DumpSnapshotWithGraphs(ctx, dsn, io.Discard, nil)
	check(err)
	verifyFinalRetentionReceiptRetry(ctx, t, peer, key, owner, policy, replacement, late)
}

// verifyFinalRetentionReceiptRetry rejects the final receipt after both objects are really gone.
func verifyFinalRetentionReceiptRetry(ctx context.Context, t *testing.T, peer *Schema, key storage.ProjectKey, owner string,
	policy storage.RuntimeKnowledgeRetention, paths ...string,
) {
	t.Helper()
	const requestID = "final-receipt-retry"
	policy.RequestID = requestID
	policy.FileKeepVersions = 2
	before := countRetentionCompletions(ctx, t, peer, key)
	_, err := peer.pool.Exec(ctx, `CREATE FUNCTION mantis.fail_fixture_retention_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.kind='knowledge-retention' AND NEW.request_id='final-receipt-retry' THEN
			RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture rejects final retention receipt';
		END IF; RETURN NEW; END; $$;
		CREATE TRIGGER fail_fixture_retention_receipt BEFORE INSERT ON mantis.command_receipts
		FOR EACH ROW EXECUTE FUNCTION mantis.fail_fixture_retention_receipt()`)
	if err != nil {
		t.Fatal(err)
	}
	_, failed := peer.RetainRuntimeKnowledge(ctx, key, owner, policy)
	if _, err := peer.pool.Exec(ctx, `DROP TRIGGER fail_fixture_retention_receipt ON mantis.command_receipts;
		DROP FUNCTION mantis.fail_fixture_retention_receipt()`); err != nil {
		t.Fatal(err)
	}
	var rejected *pgconn.PgError
	if !errors.As(failed, &rejected) || rejected.Code != "23514" {
		t.Fatalf("database did not reject the final receipt: %v", failed)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("object remained when the final receipt failed: %v", err)
		}
	}
	if after := countRetentionCompletions(ctx, t, peer, key); after != before {
		t.Fatalf("uncommitted completion event was published: %d, want %d", after, before)
	}
	want := storage.RuntimeKnowledgeRetentionResult{GraphObjects: len(paths)}
	for range 2 {
		result, err := peer.RetainRuntimeKnowledge(ctx, key, owner, policy)
		if err != nil || result != want {
			t.Fatalf("could not reconcile the interrupted final commit: %+v, %v", result, err)
		}
	}
	if after := countRetentionCompletions(ctx, t, peer, key); after != before+1 {
		t.Fatalf("retry did not publish exactly one completion: %d, want %d", after, before+1)
	}
	t.Log("the final receipt failed after object deletion; retry reconciled the original count and published exactly one completion")
}

// countRetentionCompletions reads only the events committed for the test project.
func countRetentionCompletions(ctx context.Context, t *testing.T, schema *Schema, key storage.ProjectKey) int {
	t.Helper()
	var count int
	if err := schema.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2
		AND kind='knowledge_retention_applied'`, key.Tenant, key.Project).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func waitForGraphSharedLocks(ctx context.Context, t *testing.T, schema *Schema, granted bool, want int) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		var users int
		err := schema.pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted=$2 AND mode='ShareLock'
			AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
			AND classid=($1::bigint>>32)::oid AND objid=($1::bigint & 4294967295)::oid`, graphMaintenanceLock, granted).Scan(&users)
		if err != nil {
			t.Fatal(err)
		}
		if users == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
}
