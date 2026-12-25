// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"github.com/gocql/gocql"
)

type cutoverImportedReportRun struct {
	project, state, key, fingerprint string
	op                               gocql.UUID
	origin                           mySQLDispatchOrigin
	graphDigest, headerDigest        string
}

// This partition is derived from the sealed native archive under the verified
// cutover, never from the presence of an origin marker on a live command.
type cutoverReportRunPartition map[string]cutoverImportedReportRun

func (baseline *scyllaRecommissionBaseline) cutoverReportRunPartition() (cutoverReportRunPartition, error) {
	if !baseline.sealed {
		return nil, errBusinessReportRunCatalog
	}
	partition := make(cutoverReportRunPartition)
	for coordinate, row := range baseline.rows {
		if coordinate.table != runCommandTable || len(row.cell("mysql_dispatch_origin")) == 0 {
			continue
		}
		address := row.text("command_id")
		command := runCommand{address: address, projectID: row.text("project_id"), state: row.text("command_state"),
			key: row.text("dispatch_key"), fingerprint: row.text("fingerprint"), version: row.number("command_version")}
		operation := row.cell("operation_id")
		if _, err := commandAddress(runIDPrefix + address); err != nil || !validProjectID(command.projectID) || len(operation) != len(command.operation) {
			return nil, errBusinessReportRunCatalog
		}
		copy(command.operation[:], operation)
		origin, err := decodeMySQLDispatchOrigin(row.cell("mysql_dispatch_origin"), command)
		if err != nil || command.operation == (gocql.UUID{}) {
			return nil, errBusinessReportRunCatalog
		}
		if _, exists := partition[address]; exists {
			return nil, errBusinessReportRunCatalog
		}
		partition[address] = cutoverImportedReportRun{project: command.projectID, state: command.state, key: command.key,
			fingerprint: command.fingerprint, op: command.operation, origin: *origin,
			graphDigest: artifactDigest(row.cell("run_payload")), headerDigest: artifactDigest(row.cell("run_header"))}
	}
	return partition, nil
}

// includeNative applies the ordinary catalog rule if no cutover was verified.
// A historical command must match its archive coordinate, import publication
// and alias before it is excluded from the native report index.
func (partition cutoverReportRunPartition) includeNative(ctx context.Context, runs *RunsRepo, command runCommand) (bool, error) {
	imported, known := partition[command.address]
	if command.mySQLOrigin == nil {
		if known {
			return false, errBusinessReportRunCatalog
		}
		return true, nil
	}
	if !known || imported.project != command.projectID || imported.state != command.state || imported.key != command.key ||
		imported.fingerprint != command.fingerprint || imported.op != command.operation || imported.origin != *command.mySQLOrigin {
		return false, errBusinessReportRunCatalog
	}
	return false, runs.requireMySQLDispatchVisibility(ctx, command)
}

func (partition cutoverReportRunPartition) verifyImported(ctx context.Context, runs *RunsRepo) error {
	for address := range partition {
		command, err := runs.readCommandHeader(ctx, address)
		if err != nil {
			return err
		}
		if native, err := partition.includeNative(ctx, runs, command); err != nil || native {
			return errBusinessReportRunCatalog
		}
	}
	return nil
}
