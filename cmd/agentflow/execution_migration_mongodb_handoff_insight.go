// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"fmt"

	executionmongo "agentflow/internal/runstore/mongodb"
)

const (
	mongoHandoffInsightFileFlag = "db-mongodb-handoff-frozen-insight-coverage"
	mongoHandoffInsightSHAFlag  = "db-mongodb-handoff-frozen-insight-sha256"
)

func validateMySQLMongoHandoffInsightFlags(fs *flag.FlagSet, action string) error {
	path := fs.Lookup(mongoHandoffInsightFileFlag).Value.String()
	digest := fs.Lookup(mongoHandoffInsightSHAFlag).Value.String()
	switch action {
	case string(executionmongo.AuthorizeMySQLMongoHandoff):
		if path == "" || digest == "" {
			return fmt.Errorf("-%s and -%s are both required for approved frozen Insight handoff", mongoHandoffInsightFileFlag, mongoHandoffInsightSHAFlag)
		}
	case migrationMongoHandoffVerify:
		if path != "" || digest == "" {
			return fmt.Errorf("%s accepts only -%s for the approved frozen Insight coverage", action, mongoHandoffInsightSHAFlag)
		}
	}
	return nil
}
