// SPDX-License-Identifier: GPL-3.0-only

package migrations

import _ "embed"

//go:embed 064_mantis_execution_mysql_scylla_first_write_grants.sql
var ExecutionMySQLScyllaFirstWriteGrantsRelease string
