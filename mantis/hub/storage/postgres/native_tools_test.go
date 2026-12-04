// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunNativeReportsServiceFileCleanupFailureWithoutConnectionDetails(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	program := filepath.Join(dir, "native-fixture")
	const script = "#!/bin/sh\nset -eu\nrm \"$PGSERVICEFILE\"\nmkdir \"$PGSERVICEFILE\"\n: > \"$PGSERVICEFILE/keeps-directory-nonempty\"\n"
	if err := os.WriteFile(program, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	const fixture = "postgres://fixture:password-fixture@127.0.0.1/fixture"

	err := runNative(t.Context(), fixture, program, nil, nil)

	if err == nil || !strings.Contains(err.Error(), "could not remove the temporary PostgreSQL service file") ||
		strings.Contains(err.Error(), dir) || strings.Contains(err.Error(), "password-fixture") {
		t.Fatalf("native command did not report a sanitized cleanup error: %v", err)
	}
}
