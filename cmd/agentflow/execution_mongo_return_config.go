// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"os"
	"strings"
)

const (
	mongoReturnStagedWorkerURIEnv       = "MANTIS_EXECUTION_MONGODB_RETURN_STAGED_WORKER_URI"
	mongoReturnStagedWorkerJournalEnv   = "MANTIS_EXECUTION_MONGODB_RETURN_STAGED_WORKER_JOURNAL_DATABASE"
	mongoReturnStagedWorkerAuthorityEnv = "MANTIS_EXECUTION_MONGODB_RETURN_STAGED_WORKER_AUTHORITY_SHA256"
)

// A dedicated historical API must refuse any staged Worker configuration,
// including an incomplete set, before it connects to the report database.
func stagedMongoReturnWorkerConfigured() bool {
	for _, key := range []string{
		mongoReturnStagedWorkerURIEnv,
		mongoReturnStagedWorkerJournalEnv,
		mongoReturnStagedWorkerAuthorityEnv,
	} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	return false
}
