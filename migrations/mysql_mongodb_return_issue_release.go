// SPDX-License-Identifier: GPL-3.0-only

package migrations

import _ "embed"

//go:embed 058_mantis_execution_mysql_mongodb_return_issue_evidence.sql
var ExecutionMySQLMongoReturnIssueRelease string
