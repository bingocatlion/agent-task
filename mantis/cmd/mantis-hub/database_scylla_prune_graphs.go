// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

func databaseScyllaPruneGraphs(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("db-scylla-prune-graphs", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "ScyllaDB tenant identifier")
	project := flags.String("project", "", "Project that owns the graph objects")
	operation := flags.String("operation", "", "Operation identifier used to resume interrupted collection")
	watermark := flags.String("before", "", "RFC3339 file watermark, defaults to 24 hours before the verified clock")
	limit := flags.Int("limit", 64, "Maximum objects per run")
	apply := flags.Bool("apply", false, "Remove the verified candidates")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 || !storage.ValidRuntimeIdentifier(*tenant) || !storage.ValidRuntimeIdentifier(*project) ||
		(*apply && !storage.ValidRuntimeIdentifier(*operation)) || *limit < 1 || *limit > 64 {
		return errors.New("db-scylla-prune-graphs requires -tenant, -project, a limit of 1–64 and -operation when applying")
	}
	var before time.Time
	if *watermark != "" {
		parsed, err := time.Parse(time.RFC3339, *watermark)
		if err != nil {
			return errors.New("-before must be an RFC3339 timestamp")
		}
		before = parsed
	}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if len(owner) < storage.MinScyllaOwnerCredentialLength {
		return errors.New("set MANTIS_OWNER_TOKEN to the ScyllaDB Owner credential")
	}
	if os.Getenv("MANTIS_GRAPH_BLOB_DIR") == "" {
		return errors.New("set MANTIS_GRAPH_BLOB_DIR to the ScyllaDB graph object directory")
	}
	store, err := openScyllaSnapshotStore(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	result, err := store.PruneProjectGraphs(ctx, storage.ProjectKey{Tenant: *tenant, Project: *project}, owner,
		scylladb.GraphPruneInput{Operation: *operation, Before: before, Limit: *limit, Apply: *apply})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
