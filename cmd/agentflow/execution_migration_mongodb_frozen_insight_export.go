// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"fmt"
)

const (
	mongoFrozenInsightExportFlag    = "db-mongodb-export-frozen-insight-identities"
	mongoFrozenInsightExportSHAFlag = "db-mongodb-approved-frozen-insight-coverage-sha256"
)

func validateMySQLMongoFrozenInsightExportFlags(fs *flag.FlagSet) error {
	path := fs.Lookup(mongoFrozenInsightExportFlag)
	approvedSHA := fs.Lookup(mongoFrozenInsightExportSHAFlag)
	if path == nil || path.Value.String() == "" || approvedSHA == nil || len(approvedSHA.Value.String()) != 64 {
		return fmt.Errorf("-%s and -%s are both required for frozen Insight identity export",
			mongoFrozenInsightExportFlag, mongoFrozenInsightExportSHAFlag)
	}
	for _, incompatible := range []string{mongoVerifyFrozenSourceFlag, mongoFrozenInsightCoverageFlag, mongoHistoricalMRMetricsFlag} {
		if other := fs.Lookup(incompatible); other != nil && other.Value.String() != "" && other.Value.String() != "false" {
			return fmt.Errorf("-%s cannot be used with -%s", mongoFrozenInsightExportFlag, incompatible)
		}
	}
	return nil
}
