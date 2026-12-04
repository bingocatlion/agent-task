// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type publicationStore interface {
	ListTenantPublicationStages(context.Context, string) ([]scylladb.TenantPublicationStage, error)
	RecoverTenantPublicationByID(context.Context, string, string, int64) (scylladb.TenantPublicationRecovery, error)
	Close()
}

func openPublicationStore(ctx context.Context) (publicationStore, error) {
	return openScyllaTenantStore(ctx)
}

func databasePublications(ctx context.Context, args []string, out io.Writer, open func(context.Context) (publicationStore, error)) error {
	flags := flag.NewFlagSet("db-scylla-publications", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant whose staging records to inspect")
	pin := flags.String("pin", "", "Recover the exact staging pin (requires -generation)")
	generation := flags.Int64("generation", 0, "Generation of the staging pin being recovered")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !storage.ValidRuntimeIdentifier(*tenant) {
		return errors.New("db-scylla-publications requires an explicit valid -tenant")
	}
	recoverPin := false
	flags.Visit(func(f *flag.Flag) { recoverPin = recoverPin || f.Name == "pin" || f.Name == "generation" })
	if recoverPin && (!storage.ValidRuntimeIdentifier(*pin) || *generation < 1) {
		return errors.New("publication recovery requires a valid -pin and positive -generation")
	}
	store, err := open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()

	encoder := json.NewEncoder(out)
	if recoverPin {
		receipt, err := store.RecoverTenantPublicationByID(ctx, *tenant, *pin, *generation)
		if err != nil {
			return err
		}
		return encoder.Encode(receipt)
	}
	stages, err := store.ListTenantPublicationStages(ctx, *tenant)
	if err != nil {
		return err
	}
	return encoder.Encode(stages)
}
