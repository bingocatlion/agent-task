package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// localIntegrationLocks backs LockIntegration on sqlite, which only ever
// serves one process.
var localIntegrationLocks sync.Map

// LockIntegration serializes merges into a repository's integration branch
// across control-plane instances. Relational team deployments hold the lock
// in the database, so it also ends if the holder dies. The returned function
// releases it.
func (r *DeliveryRepo) LockIntegration(ctx context.Context, repositoryID string, wait time.Duration) (func(), error) {
	name := integrationLockName(repositoryID)
	if !r.isMySQL() && !r.isPostgres() {
		m, _ := localIntegrationLocks.LoadOrStore(name, &sync.Mutex{})
		mu := m.(*sync.Mutex)
		mu.Lock()
		return mu.Unlock, nil
	}
	db, err := r.DB.DB()
	if err != nil {
		return nil, err
	}
	if r.isPostgres() {
		return lockPostgresIntegration(ctx, db, name, wait)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, int(wait/time.Second)).Scan(&got); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if !got.Valid || got.Int64 != 1 {
		_ = conn.Close()
		return nil, fmt.Errorf("等待仓库 %s 的合入锁超时（%s）", repositoryID, wait)
	}
	return func() {
		_, _ = conn.ExecContext(context.Background(), "SELECT RELEASE_LOCK(?)", name)
		_ = conn.Close()
	}, nil
}

func lockPostgresIntegration(ctx context.Context, db *sql.DB, name string, wait time.Duration) (func(), error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	const hash = "hashtextextended($1, 0)"
	if wait <= 0 {
		var acquired bool
		err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock("+hash+")", name).Scan(&acquired)
		if err == nil && !acquired {
			err = errors.New("仓库合入锁已被占用")
		}
	} else {
		timeout := fmt.Sprintf("%dms", max(1, wait.Milliseconds()))
		if _, err = tx.ExecContext(ctx, "SELECT set_config('lock_timeout', $1, true)", timeout); err == nil {
			_, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock("+hash+")", name)
		}
	}
	if err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("获取仓库合入锁失败（%s）: %w", wait, err)
	}
	return func() { _ = tx.Rollback() }, nil
}

// integrationLockName fits MySQL's 64-character lock name limit.
func integrationLockName(repositoryID string) string {
	id := strings.TrimSpace(repositoryID)
	if id == "" {
		id = "_"
	}
	name := "agentflow:integrate:" + id
	if len(name) <= 64 {
		return name
	}
	return "agentflow:integrate:" + hexSHA256(id)[:40]
}
