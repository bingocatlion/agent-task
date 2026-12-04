// SPDX-License-Identifier: GPL-3.0-only
// Package migrations embeds the original SQLite migration files at their published paths.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed *.sql
var sqliteFiles embed.FS

func SQLite() fs.FS { return sqliteFiles }
