// SPDX-License-Identifier: GPL-3.0-only
package migrations

import "embed"

// ExecutionPostgres contains the reviewed PostgreSQL execution release SQL.
//
//go:embed postgres/*.sql
var ExecutionPostgres embed.FS
