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
	"mantis.local/mantis/hub/storage/mongodb"
)

func databaseMongoFreeze(ctx context.Context, args []string, output io.Writer) (resultErr error) {
	flags := flag.NewFlagSet("db-mongo-freeze", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant whose write admission to inspect or change")
	action := flags.String("action", "status", "status, begin, or cancel")
	operation := flags.String("operation", "", "Stable source cutover operation ID")
	epoch := flags.Int64("epoch", 0, "Expected source write epoch")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !storage.ValidRuntimeIdentifier(*tenant) {
		return errors.New("db-mongo-freeze requires a valid -tenant")
	}
	switch *action {
	case "status":
		if flagGiven(flags, "operation") || flagGiven(flags, "epoch") {
			return errors.New("MongoDB freeze status only requires -tenant")
		}
	case "begin", "cancel":
		if !storage.ValidRuntimeIdentifier(*operation) || *epoch < 1 {
			return errors.New("MongoDB freeze changes require a valid -operation and positive -epoch")
		}
	default:
		return errors.New("db-mongo-freeze action must be status, begin, or cancel")
	}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if len(owner) < 16 {
		return errors.New("db-mongo-freeze requires MANTIS_OWNER_TOKEN")
	}
	store, err := openMongoSchema(ctx, flags, mongodb.Options{})
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, (mongoDatabaseCloser{store}).Close()) }()
	if err := auditMongoStartup(ctx, store, "audit"); err != nil {
		return err
	}
	var state mongodb.TenantWriteFreeze
	switch *action {
	case "status":
		state, err = store.InspectTenantWriteFreeze(ctx, *tenant, owner)
	case "begin":
		state, err = store.BeginTenantWriteFreeze(ctx, *tenant, owner, *operation, *epoch)
	case "cancel":
		state, err = store.CancelTenantWriteFreeze(ctx, *tenant, owner, *operation, *epoch)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(state)
}
