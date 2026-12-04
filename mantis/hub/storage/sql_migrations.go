// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"strings"
)

// SQLMigration preserves the file name and exact bytes used to verify the ledger.
type SQLMigration struct {
	Filename string
	SQL      string
	SHA256   string
}

// LoadSQLMigrations loads a backend's own append-only numbered SQL files.
func LoadSQLMigrations(source fs.FS) ([]SQLMigration, error) {
	files, err := fs.ReadDir(source, ".")
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no schema migrations found")
	}
	scripts := make([]SQLMigration, 0, len(files))
	for i, file := range files {
		name := file.Name()
		if file.IsDir() || !strings.HasPrefix(name, fmt.Sprintf("%03d_", i+1)) || !strings.HasSuffix(name, ".sql") {
			return nil, fmt.Errorf("invalid Hub migration sequence at %q", name)
		}
		content, err := fs.ReadFile(source, name)
		if err != nil {
			return nil, err
		}
		scripts = append(scripts, SQLMigration{Filename: name, SQL: string(content), SHA256: fmt.Sprintf("%x", sha256.Sum256(content))})
	}
	return scripts, nil
}
