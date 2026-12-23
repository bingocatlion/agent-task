// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"fmt"
)

const (
	mongoFrozenInsightExportFlag         = "db-mongodb-export-frozen-insight-identities"
	mongoFrozenInsightExportSHAFlag      = "db-mongodb-approved-frozen-insight-coverage-sha256"
	mongoFrozenInsightReplayEvidenceFlag = "db-mongodb-include-frozen-insight-replay-evidence"
)

func validateMySQLMongoFrozenInsightExportFlags(fs *flag.FlagSet) error {
	path := fs.Lookup(mongoFrozenInsightExportFlag)
	approvedSHA := fs.Lookup(mongoFrozenInsightExportSHAFlag)
	if path == nil || path.Value.String() == "" || approvedSHA == nil || len(approvedSHA.Value.String()) != 64 {
		return fmt.Errorf("-%s and -%s are both required for frozen Insight identity export",
			mongoFrozenInsightExportFlag, mongoFrozenInsightExportSHAFlag)
	}
	var conflictingFlag string
	fs.Visit(func(option *flag.Flag) {
		if conflictingFlag != "" {
			return
		}
		switch option.Name {
		case mongoHistoricalMRMetricsFlag:
			// The callback-backed flag does not retain its parsed window in Value.String.
			conflictingFlag = option.Name
		case mongoVerifyFrozenSourceFlag, mongoFrozenInsightCoverageFlag:
			if option.Value.String() == "true" {
				conflictingFlag = option.Name
			}
		}
	})
	if conflictingFlag != "" {
		return fmt.Errorf("-%s cannot be used with -%s", mongoFrozenInsightExportFlag, conflictingFlag)
	}
	return nil
}
