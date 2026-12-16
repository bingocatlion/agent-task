// SPDX-License-Identifier: GPL-3.0-only

package migrations

import _ "embed"

//go:embed 060_mantis_execution_mysql_scylla_checkpoint_history.sql
var ExecutionMySQLScyllaCheckpointRelease string

//go:embed 061_mantis_execution_mysql_scylla_runner_recovery.sql
var ExecutionMySQLScyllaRecoveryRelease string
