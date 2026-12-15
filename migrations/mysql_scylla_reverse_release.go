// SPDX-License-Identifier: GPL-3.0-only

package migrations

import _ "embed"

//go:embed 053_mantis_execution_mysql_scylla_reverse_candidate.sql
var ExecutionMySQLScyllaReverseRelease string

//go:embed 059_mantis_execution_mysql_scylla_return_issue_evidence.sql
var ExecutionMySQLScyllaNativeIssueReverseRelease string
