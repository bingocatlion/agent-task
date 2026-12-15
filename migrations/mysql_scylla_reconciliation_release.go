// SPDX-License-Identifier: GPL-3.0-only

package migrations

import _ "embed"

//go:embed 055_mantis_execution_mysql_scylla_reconciliation.sql
var ExecutionMySQLScyllaReconciliationRelease string
