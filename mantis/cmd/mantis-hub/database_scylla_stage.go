// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mantis.local/mantis/hub/storage"
)

// databaseScyllaStage verifies the backup offline before connecting to the target.
func databaseScyllaStage(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("db-scylla-stage", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Expected tenant for the encrypted ScyllaDB backup")
	operation := flags.String("operation", "", "Operation ID of the source freeze")
	directory := flags.String("backup", "", "Directory containing the encrypted backup bundle")
	keyFile := flags.String("backup-key-file", "", "Path to the backup keyring")
	sourceKeyFile := flags.String("source-content-key-file", "", "Original ScyllaDB content keyring for archived knowledge and graphs")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *directory == "" || !storage.ValidRuntimeIdentifier(*tenant) || !storage.ValidRuntimeIdentifier(*operation) {
		return errors.New("db-scylla-stage requires a valid -tenant and -operation, and a -backup directory")
	}
	image, err := loadScyllaRuntimeArchive(ctx, *tenant, *directory, *keyFile, *sourceKeyFile)
	if err != nil {
		return err
	}
	target, err := openPostgresSchema(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = target.Close() }()
	stage, err := target.StageScyllaCutover(ctx, *operation, image)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(stage)
}
