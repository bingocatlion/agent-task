package repo

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

func TestWorkspaceCheckpointPublishCommitError(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	checkpointPublishCommitError(t, store)
}

func TestMySQLWorkspaceCheckpointPublishCommitError(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated Docker MySQL required")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	checkpointPublishCommitError(t, store)
}

func checkpointPublishCommitError(t *testing.T, store *Store) {
	t.Helper()
	db, err := store.DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			runID := fmt.Sprintf("checkpoint-commit-%d", time.Now().UnixNano())
			if err := store.PutRun(domain.Run{ID: runID, Status: "succeeded", Nodes: map[string]*domain.NodeRun{}}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.DeleteRun(runID); err != nil {
					t.Error(err)
				}
			})
			now := time.Now().UTC()
			token, err := store.BeginWorkspaceUse(runID, now)
			if err != nil {
				t.Fatal(err)
			}
			oldArchive, newArchive := []byte("old checkpoint"), []byte("new checkpoint")
			if err := store.SaveWorkspaceCheckpoint(runID, token, now, oldArchive); err != nil {
				t.Fatal(err)
			}

			pool := &commitReplyFaultPool{DB: db, committed: committed, inject: true, matches: func(query string) bool {
				return strings.HasPrefix(query, "UPDATE") && strings.Contains(query, "run_workspace_checkpoints") && strings.Contains(query, "archive_id")
			}}
			oldStatementPool, oldConfigPool := store.DB.Statement.ConnPool, store.DB.Config.ConnPool
			store.DB.Statement.ConnPool, store.DB.Config.ConnPool = pool, pool
			defer func() {
				store.DB.Statement.ConnPool, store.DB.Config.ConnPool = oldStatementPool, oldConfigPool
			}()
			if err := store.SaveWorkspaceCheckpointStream(runID, token, now, bytes.NewReader(newArchive)); !errors.Is(err, errInjectedCommitReply) || pool.inject {
				t.Fatalf("publish commit fault did not fire: %v", err)
			}
			want := oldArchive
			if committed {
				want = newArchive
			}
			if got, err := store.WorkspaceCheckpointArchive(runID); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("readable checkpoint after failed commit reply: got %q, want %q, error %v", got, want, err)
			}
			if err := store.SaveWorkspaceCheckpointStream(runID, token, now, bytes.NewReader(newArchive)); err != nil {
				t.Fatal(err)
			}
			var chunks int64
			if err := store.DB.Model(&workspaceCheckpointChunk{}).Where("run_id = ?", runID).Count(&chunks).Error; err != nil || chunks != 1 {
				t.Fatalf("retry should retain only the published chunk: count %d, error %v", chunks, err)
			}
		})
	}
}

var errInjectedCommitReply = errors.New("database commit reply lost")

type commitReplyFaultPool struct {
	*sql.DB
	committed  bool
	inject     bool
	matches    func(string) bool
	afterFault func()
}

func (p *commitReplyFaultPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &commitReplyFaultTx{Tx: tx, pool: p}, nil
}

type commitReplyFaultTx struct {
	*sql.Tx
	pool    *commitReplyFaultPool
	matched bool
}

func (tx *commitReplyFaultTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	result, err := tx.Tx.ExecContext(ctx, query, args...)
	if err == nil && tx.pool.matches(query) {
		tx.matched = true
	}
	return result, err
}

func (tx *commitReplyFaultTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := tx.Tx.QueryContext(ctx, query, args...)
	if err == nil && tx.pool.matches(query) {
		tx.matched = true
	}
	return rows, err
}

func (tx *commitReplyFaultTx) Commit() error {
	if !tx.matched || !tx.pool.inject {
		return tx.Tx.Commit()
	}
	tx.pool.inject = false
	finish := tx.Tx.Rollback
	if tx.pool.committed {
		finish = tx.Tx.Commit
	}
	if err := finish(); err != nil {
		return err
	}
	if tx.pool.afterFault != nil {
		tx.pool.afterFault()
	}
	return errInjectedCommitReply
}
