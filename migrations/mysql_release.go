// SPDX-License-Identifier: GPL-3.0-only
package migrations

import "embed"

// ExecutionMySQL contains the SQL used by the execution database installer.
// Older optional data migrations keep their original deployment procedures.
//
//go:embed 001_run_obs_generated_columns.sql 042_run_artifacts_content_mediumtext.sql 052_mantis_execution_mysql_history.sql 057_mantis_issue_dispatch_attempts.sql
var ExecutionMySQL embed.FS
