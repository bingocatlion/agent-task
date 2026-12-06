// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func verifyPostgresRetentionCommitReadback(t *testing.T, writer, peer *Schema, tenant, owner, root string, old time.Time) {
	t.Helper()
	t.Run("lost settlement returns the original result with graph maintenance held", func(t *testing.T) {
		ctx := t.Context()
		key, ref, file := postgresRetentionCommitFixture(t, writer, tenant, owner, "retention-settle", old)
		original := postgresRetentionTestObject(t, root, ref, ".stage-Original", old)
		policy := postgresRetentionTestPolicy(key, "settle-original")
		var late string
		withFault := losePostgresRetentionCommit(writer, 2, func() {
			if _, err := peer.PutRuntimeMemory(ctx, key, owner, storage.RuntimeMemoryWrite{MemoryRef: file, Body: "Later file"}); err != nil {
				t.Fatal(err)
			}
			late = postgresRetentionTestObject(t, root, ref, ".stage-Later", old)
		})
		withGuard := func(ctx context.Context, consume func(transactionStarter) error) error {
			resultErr := withFault(ctx, consume)
			guard, err := peer.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = guard.Rollback(context.WithoutCancel(ctx)) })
			if err := lockGraphUse(ctx, guard); err != nil {
				t.Fatal(err)
			}
			return resultErr
		}
		got, err := writer.applyRuntimeKnowledgeRetentionOn(ctx, key, owner, policy, withGuard)
		if err != nil || got != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
			t.Fatalf("settled batch could not recover its receipt: %+v (%v)", got, err)
		}
		assertPostgresRetentionPath(t, original, false)
		assertPostgresRetentionPath(t, late, true)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_prepared", 1)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 1)
		assertPostgresRetentionJournal(t, peer, key, 0)
	})
	t.Run("lost preparation resumes the original graph targets in a fresh session", func(t *testing.T) {
		ctx := t.Context()
		key, ref, file := postgresRetentionCommitFixture(t, writer, tenant, owner, "retention-prepare", old)
		original := postgresRetentionTestObject(t, root, ref, ".stage-Original", old)
		policy := postgresRetentionTestPolicy(key, "prepare-original")
		var late string
		withFault := losePostgresRetentionCommit(writer, 1, func() {
			assertPostgresRetentionJournal(t, peer, key, 1)
			assertPostgresRetentionPath(t, original, true)
			if _, err := peer.PutRuntimeMemory(ctx, key, owner, storage.RuntimeMemoryWrite{MemoryRef: file, Body: "Later file"}); err != nil {
				t.Fatal(err)
			}
			if _, err := peer.pool.Exec(ctx, `UPDATE mantis.memory_entries SET created_at=$1
				WHERE tenant_id=$2 AND project_id=$3 AND scope='file' AND memory_key=$4 AND version=2`,
				old, key.Tenant, key.Project, file.Key); err != nil {
				t.Fatal(err)
			}
			late = postgresRetentionTestObject(t, root, ref, ".stage-Later", old.Add(-time.Hour))
		})
		sessions := 0
		got, err := writer.applyRuntimeKnowledgeRetentionOn(ctx, key, owner, policy, func(ctx context.Context, consume func(transactionStarter) error) error {
			sessions++
			return withFault(ctx, consume)
		})
		if err != nil || got != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) || sessions != 2 {
			t.Fatalf("prepared cleanup did not resume its original batch in a fresh session: %+v, sessions=%d (%v)", got, sessions, err)
		}
		assertPostgresRetentionPath(t, original, false)
		assertPostgresRetentionPath(t, late, true)
		file.Version = 2
		kept, err := peer.ReadRuntimeMemory(ctx, key, owner, file)
		if err != nil || kept.Body != "Current file" {
			t.Fatalf("prepared recovery deleted a later candidate: %+v (%v)", kept.MemoryRef, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_prepared", 1)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 1)
		assertPostgresRetentionJournal(t, peer, key, 0)
	})

	t.Run("uncommitted preparation leaves original files and objects", func(t *testing.T) {
		ctx := t.Context()
		key, ref, file := postgresRetentionCommitFixture(t, writer, tenant, owner, "retention-prepare-rolled-back", old)
		original := postgresRetentionTestObject(t, root, ref, ".stage-Original", old)
		policy := postgresRetentionTestPolicy(key, "prepare-not-committed")
		got, err := writer.applyRuntimeKnowledgeRetentionOn(ctx, key, owner, policy, losePostgresRetentionCommit(writer, 1, nil))
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if got != (storage.RuntimeKnowledgeRetentionResult{}) {
			t.Fatalf("uncommitted preparation returned a result: %+v", got)
		}
		assertPostgresRetentionPath(t, original, true)
		assertPostgresRetentionJournal(t, peer, key, 0)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_prepared", 0)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 0)
		file.Version = 1
		version, err := peer.ReadRuntimeMemory(ctx, key, owner, file)
		if err != nil || version.Body != "Old file" {
			t.Fatalf("unconfirmed preparation removed the old file revision: %v", err)
		}
	})
	t.Run("uncommitted settlement waits for the original request", func(t *testing.T) {
		ctx := t.Context()
		key, ref, _ := postgresRetentionCommitFixture(t, writer, tenant, owner, "retention-finish-rolled-back", old)
		original := postgresRetentionTestObject(t, root, ref, ".stage-Original", old)
		policy := postgresRetentionTestPolicy(key, "settle-not-committed")
		got, err := writer.applyRuntimeKnowledgeRetentionOn(ctx, key, owner, policy, losePostgresRetentionCommit(writer, 2, nil))
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if got != (storage.RuntimeKnowledgeRetentionResult{}) {
			t.Fatalf("uncommitted settlement returned a result: %+v", got)
		}
		assertPostgresRetentionPath(t, original, false)
		assertPostgresRetentionJournal(t, peer, key, 1)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 0)
		changed := policy
		changed.RequestID = "different-request"
		_, err = peer.RetainRuntimeKnowledge(ctx, key, owner, changed)
		assertPostgresReviewFault(t, err, "CONFLICT")
		got, err = peer.RetainRuntimeKnowledge(ctx, key, owner, policy)
		if err != nil || got != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1, GraphObjects: 1}) {
			t.Fatalf("explicit retry did not settle the original object and version: %+v (%v)", got, err)
		}
		assertPostgresRetentionJournal(t, peer, key, 0)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_prepared", 1)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 1)
	})
	t.Run("a file-only batch recovers the receipt from the first commit", func(t *testing.T) {
		ctx := t.Context()
		key, _, _ := postgresRetentionCommitFixture(t, writer, tenant, owner, "retention-files-only", old)
		policy := postgresRetentionTestPolicy(key, "file-only")
		got, err := writer.applyRuntimeKnowledgeRetentionOn(ctx, key, owner, policy, losePostgresRetentionCommit(writer, 1, func() {}))
		if err != nil || got != (storage.RuntimeKnowledgeRetentionResult{FileVersions: 1}) {
			t.Fatalf("file-only cleanup did not recover its receipt: %+v (%v)", got, err)
		}
		assertPostgresRetentionJournal(t, peer, key, 0)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_prepared", 0)
		assertPostgresReadbackEvents(t, peer, key, "knowledge_retention_applied", 1)
	})

}

func postgresRetentionCommitFixture(t *testing.T, s *Schema, tenant, owner, name string, old time.Time) (storage.ProjectKey, storage.RuntimeRepositoryRef, storage.MemoryRef) {
	t.Helper()
	ctx := t.Context()
	key := newPostgresReadbackProject(t, s, tenant, owner, name)
	ref := linkPostgresGraphFixture(t, s, key, owner, "repo")
	file := storage.MemoryRef{Project: key.Project, Scope: "file", Key: "workstation/AGENTS.md"}
	for _, body := range []string{"Old file", "Current file"} {
		if _, err := s.PutRuntimeMemory(ctx, key, owner, storage.RuntimeMemoryWrite{MemoryRef: file, Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.pool.Exec(ctx, `UPDATE mantis.memory_entries SET created_at=$1
		WHERE tenant_id=$2 AND project_id=$3 AND scope='file' AND memory_key=$4 AND version=1`,
		old, key.Tenant, key.Project, file.Key); err != nil {
		t.Fatal(err)
	}
	return key, ref, file
}

func postgresRetentionTestPolicy(key storage.ProjectKey, request string) storage.RuntimeKnowledgeRetention {
	return storage.RuntimeKnowledgeRetention{RequestID: request, BlobMinAgeHours: 24,
		MemoryFileRetentionInput: storage.MemoryFileRetentionInput{Project: key.Project, Apply: true,
			FileKeepVersions: 1, FileMaxAgeHours: 24, Limit: 1}}
}

func postgresRetentionTestObject(t *testing.T, root string, ref storage.RuntimeRepositoryRef, name string, old time.Time) string {
	t.Helper()
	path := filepath.Join(root, runtimeGraphDirectory(ref), name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("old object"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertPostgresRetentionPath(t *testing.T, path string, exists bool) {
	t.Helper()
	_, err := os.Stat(path)
	if (exists && err != nil) || (!exists && !errors.Is(err, os.ErrNotExist)) {
		t.Fatalf("unexpected graph object state for %q: exists=%v, error=%v", path, exists, err)
	}
}

func assertPostgresRetentionJournal(t *testing.T, s *Schema, key storage.ProjectKey, want int) {
	t.Helper()
	var count int
	err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM mantis.knowledge_retention_batches WHERE tenant_id=$1 AND project_id=$2`,
		key.Tenant, key.Project).Scan(&count)
	if err != nil || count != want {
		t.Fatalf("retention journal size=%d, want %d (%v)", count, want, err)
	}
}

func losePostgresRetentionCommit(s *Schema, transaction int, afterCommit func()) retentionTransactions {
	var injected bool
	return func(ctx context.Context, consume func(transactionStarter) error) error {
		if injected {
			return s.withGraphRetentionTransactions(ctx, consume)
		}
		injected = true
		return s.withGraphRetentionTransactions(ctx, func(conn transactionStarter) error {
			return consume(&postgresRetentionCommitFault{transactionStarter: conn, target: transaction, afterCommit: afterCommit})
		})
	}
}

type postgresRetentionCommitFault struct {
	transactionStarter
	target, current int
	afterCommit     func()
}

func (c *postgresRetentionCommitFault) BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	c.current++
	if c.current == c.target {
		return runnerCommitLoss{transactionStarter: c.transactionStarter, afterCommit: c.afterCommit}.BeginTx(ctx, options)
	}
	return c.transactionStarter.BeginTx(ctx, options)
}
