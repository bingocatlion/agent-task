// Package sqlite opens the embedded Hub database.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlitecodes "modernc.org/sqlite/lib"
)

const (
	// busyTimeout bounds the SQLite driver wait for ordinary write locks.
	busyTimeout = 5 * time.Second
	// startupRetryDelay spaces lock acquisition attempts.
	startupRetryDelay = 20 * time.Millisecond
	startupWriteWait  = time.Minute
)

// Open configures a private SQLite file and immediate write transactions.
func Open(path string) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	file, createErr := os.OpenFile(abs, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if createErr == nil {
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if !errors.Is(createErr, os.ErrExist) {
		return nil, createErr
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || (runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0) {
		return nil, errors.New("Hub database must be a private regular file (chmod 600)")
	}
	uriPath := filepath.ToSlash(abs)
	if runtime.GOOS == "windows" && !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	wait := strconv.FormatInt(busyTimeout.Milliseconds(), 10)
	dsn := url.URL{Scheme: "file", Path: uriPath, RawQuery: "_pragma=foreign_keys(1)&_pragma=secure_delete(1)&_pragma=temp_store(MEMORY)&_pragma=busy_timeout(" + wait + ")&_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), busyTimeout)
	defer cancel()
	if err := enableWAL(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := verifyReturnLocation(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

// enableWAL changes persistent journal mode before the first transaction.
// SQLite's busy handler may return immediately when multiple connections
// try to change the mode of a fresh database.
func enableWAL(ctx context.Context, db *sql.DB) error {
	for {
		var mode string
		err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode)
		if err == nil {
			if mode != "wal" {
				return fmt.Errorf("Hub database did not enter SQLite WAL mode: %s", mode)
			}
			return nil
		}
		if !isSQLiteBusy(err) {
			return fmt.Errorf("enable Hub SQLite WAL: %w", err)
		}
		timer := time.NewTimer(startupRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("enable Hub SQLite WAL: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

// beginStartupWrite lets an independent Hub finish a concurrent schema upgrade
// before this process acquires the writer. An unsuccessful BEGIN has run no SQL.
func beginStartupWrite(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	deadline := time.Now().Add(startupWriteWait)
	for {
		tx, err := db.BeginTx(ctx, nil)
		if !isSQLiteBusy(err) {
			return tx, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("wait for SQLite startup writer: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(min(startupRetryDelay, remaining)):
		}
	}
}

func isSQLiteBusy(err error) bool {
	var sqliteError *sqlite.Error
	// The low byte is the primary SQLite result code.
	return errors.As(err, &sqliteError) && sqliteError.Code()&0xff == sqlitecodes.SQLITE_BUSY
}

// Version reads the version of the SQLite library serving this connection.
func Version(ctx context.Context, db *sql.DB) (string, error) {
	var version string
	err := db.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version)
	return version, err
}
