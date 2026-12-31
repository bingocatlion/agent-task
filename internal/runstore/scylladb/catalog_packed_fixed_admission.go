// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/executionstorage"
)

const packedFixedAdmissionCatalogSuffix = "execution_packed_fixed_admission.cql"

//go:embed business_domain_migrations/execution_packed_fixed_admission.cql
var packedFixedAdmissionCQL string

func packedFixedAdmissionCatalogFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, packedFixedAdmissionCatalogSuffix)
}

func isPackedFixedAdmissionCatalogRelease(release executionstorage.Migration) bool {
	return release.Filename == packedFixedAdmissionCatalogFilename(release.Version)
}

func extendPackedFixedAdmissionCatalogPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isRunFamilyHandoffRelease(base[len(base)-1].Migration) {
		return nil, errors.New("ScyllaDB packed fixed admission requires the run family handoff catalog predecessor")
	}
	additions := []catalogColumnAddition{
		{fixedAdmissionQueueTable, "ticket_version", "bigint"},
		{fixedAdmissionQueueTable, "current_ticket", "blob"},
		{fixedAdmissionQueueTable, "page_first_seq", "bigint"},
	}
	statements := make([]string, len(additions))
	for i, addition := range additions {
		statements[i] = addition.statement() + ";"
	}
	if strings.TrimSpace(packedFixedAdmissionCQL) != strings.Join(statements, "\n") {
		return nil, errors.New("invalid embedded ScyllaDB packed fixed admission columns")
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: packedFixedAdmissionCatalogFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(packedFixedAdmissionCQL)))},
		additions: additions,
	}), nil
}
