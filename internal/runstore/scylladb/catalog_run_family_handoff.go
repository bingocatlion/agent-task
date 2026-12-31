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

const runFamilyHandoffSuffix = "execution_run_family_handoff.cql"

//go:embed business_domain_migrations/execution_run_family_handoff.cql
var runFamilyHandoffCQL string

func runFamilyHandoffFilename(version int) string {
	return fmt.Sprintf("%03d_%s", version, runFamilyHandoffSuffix)
}

func isRunFamilyHandoffRelease(release executionstorage.Migration) bool {
	return release.Filename == runFamilyHandoffFilename(release.Version)
}

func hasRunFamilyHandoffRelease(release executionstorage.Migration) bool {
	return isRunFamilyHandoffRelease(release) || isPackedFixedAdmissionCatalogRelease(release)
}

func extendRunFamilyHandoffPlan(base []catalogMigration) ([]catalogMigration, error) {
	if len(base) == 0 || !isRunFamilyChildrenRelease(base[len(base)-1].Migration) {
		return nil, errors.New("unsupported ScyllaDB run family handoff catalog predecessor")
	}
	addition := catalogColumnAddition{runCommandTable, "family_handoff", "blob"}
	if strings.TrimSpace(runFamilyHandoffCQL) != addition.statement()+";" {
		return nil, errors.New("invalid embedded ScyllaDB run family handoff column")
	}
	version := len(base) + 1
	return append(base, catalogMigration{
		Migration: executionstorage.Migration{Version: version, Filename: runFamilyHandoffFilename(version),
			SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(runFamilyHandoffCQL)))},
		additions: []catalogColumnAddition{addition},
	}), nil
}
