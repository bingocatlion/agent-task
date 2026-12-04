// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"

	"mantis.local/mantis/hub/storage"
)

func databaseScyllaCutover(ctx context.Context, args []string, output io.Writer) error {
	if len(args) == 0 || args[0] != "seal" && args[0] != "activate" {
		return errors.New("db-scylla-cutover requires seal or activate")
	}
	flags := flag.NewFlagSet("db-scylla-cutover "+args[0], flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant of the frozen ScyllaDB source")
	operation := flags.String("operation", "", "Operation ID of the source freeze")
	generation := flags.Int64("generation", 0, "Original source freeze generation")
	targetID := flags.String("target-id", "", "Target ID from the PostgreSQL staging receipt")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || !storage.ValidRuntimeIdentifier(*tenant) || !storage.ValidRuntimeIdentifier(*operation) ||
		*generation < 1 || !storage.ValidRuntimeIdentifier(*targetID) {
		return errors.New("db-scylla-cutover requires valid -tenant, -operation, -target-id and a positive -generation")
	}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if len(owner) < storage.MinScyllaOwnerCredentialLength {
		return errors.New("set MANTIS_OWNER_TOKEN to the original ScyllaDB Owner credential")
	}
	destination, err := openPostgresSchema(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = destination.Close() }()
	encoder := json.NewEncoder(output)
	if args[0] == "seal" {
		target, err := destination.SealableScyllaCutover(ctx, *tenant, *operation, *targetID, owner)
		if err != nil {
			return err
		}
		source, err := openScyllaTenantStore(ctx)
		if err != nil {
			return err
		}
		defer source.Close()
		seal, err := source.SealTenantCutoverByID(ctx, *tenant, *operation, *generation, target)
		if err != nil {
			return err
		}
		return encoder.Encode(seal)
	}
	source, err := openScyllaTenantStore(ctx)
	if err != nil {
		return err
	}
	defer source.Close()
	seal, err := source.CurrentTenantCutoverSeal(ctx, *tenant)
	if err != nil {
		return err
	}
	if seal == nil || seal.Target.Tenant != *tenant || seal.Target.TargetID != *targetID ||
		seal.Operation != *operation || seal.FreezeGeneration != *generation {
		return errors.New("live ScyllaDB source seal does not match the requested cutover")
	}
	stage, err := destination.ActivateScyllaCutover(ctx, *seal, owner)
	if err != nil {
		return err
	}
	return encoder.Encode(stage)
}
