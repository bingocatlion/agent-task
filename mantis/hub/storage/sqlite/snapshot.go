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
	"strings"
)

// Export writes a transactionally consistent database image, including changes
// currently in the live database's WAL. The caller publishes the resulting file.
func Export(ctx context.Context, live *sql.DB, destination string) error {
	file, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if _, err := live.ExecContext(ctx, "VACUUM INTO ?", destination); err != nil {
		return fmt.Errorf("export SQLite snapshot: %w", err)
	}
	file, err = os.OpenFile(destination, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

// InspectImage opens an immutable copied image for integrity checks. The
// caller owns the image and has already isolated it from writers.
func InspectImage(ctx context.Context, file string) (*sql.DB, error) {
	path, err := filepath.Abs(file)
	if err != nil {
		return nil, err
	}
	uriPath := filepath.ToSlash(path)
	if runtime.GOOS == "windows" && !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	uri := url.URL{Scheme: "file", Path: uriPath, RawQuery: "mode=ro&immutable=1&_pragma=trusted_schema(OFF)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	if err := checkImage(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func checkImage(ctx context.Context, db interface {
	catalogQuery
	cutoverReader
}) error {
	var check string
	err := db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&check)
	if err != nil {
		return err
	}
	if check != "ok" {
		return errors.New("SQLite snapshot failed integrity verification")
	}
	rows, err := db.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return errors.New("SQLite snapshot contains an invalid foreign key")
	}
	return rows.Err()
}
