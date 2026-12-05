// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func databaseCutover(ctx context.Context, args []string) error {
	const usage = "usage: mantis-hub db-cutover status|freeze|abort|stage|target-status|seal|activate|freeze-return|abort-return|stage-return|seal-return|activate-return"
	if len(args) == 0 {
		return errors.New(usage)
	}
	action := args[0]
	if action == "stage" || action == "target-status" || action == "freeze-return" || action == "abort-return" || action == "stage-return" ||
		action == "seal-return" || action == "activate-return" {
		return postgresCutover(ctx, action, args[1:])
	}
	if action != "status" && action != "freeze" && action != "abort" && action != "seal" && action != "activate" {
		return errors.New(usage)
	}
	flags := flag.NewFlagSet("db-cutover "+action, flag.ContinueOnError)
	db := flags.String("db", defaultDB, "Existing SQLite source database file")
	id := flags.String("id", "", "Stable cutover operation identifier")
	epoch := flags.Int64("expected-epoch", 0, "Expected current source epoch")
	targetID := flags.String("target-id", "", "Expected PostgreSQL target identity from target-status")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	bindsTarget := action == "seal" || action == "activate"
	if flags.NArg() != 0 || (action == "status" && (*id != "" || *epoch != 0)) || (!bindsTarget && *targetID != "") {
		return errors.New("db-cutover status accepts only the database file; freeze and abort use the cutover id and epoch")
	}
	if bindsTarget {
		var explicitDB bool
		flags.Visit(func(item *flag.Flag) { explicitDB = explicitDB || item.Name == "db" })
		if !explicitDB || *id == "" || *epoch < 2 || *targetID == "" {
			return errors.New("db-cutover " + action + " requires the live source -db, -id, -expected-epoch and -target-id")
		}
	}
	if _, err := os.Lstat(*db); err != nil {
		return err
	}
	connection, err := sqlite.Open(*db)
	if err != nil {
		return err
	}
	defer func() { _ = connection.Close() }()
	schema := sqlite.NewSchema(connection, nil)
	var phase sqlite.CutoverState
	switch action {
	case "activate":
		source := storage.SnapshotCutover{Epoch: *epoch, CutoverID: *id}
		proof, err := schema.ReadCutoverProof(ctx, source)
		if err != nil {
			return err
		}
		target, err := openPostgresSchema(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = target.Close() }()
		result, err := target.ActivateCutover(ctx, os.Getenv("MANTIS_TENANT_ID"), *targetID, os.Getenv("MANTIS_OWNER_TOKEN"), source, proof)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "status":
		phase, err = schema.Cutover(ctx)
	case "seal":
		target, openErr := openPostgresSchema(ctx, nil)
		if openErr != nil {
			return openErr
		}
		defer func() { _ = target.Close() }()
		stage, stageErr := target.SealableCutover(ctx, os.Getenv("MANTIS_TENANT_ID"))
		if stageErr != nil {
			return stageErr
		}
		if stage.TargetID != *targetID {
			return errors.New("the PostgreSQL target identity does not match -target-id")
		}
		phase, err = schema.SealCutover(ctx, storage.SnapshotCutover{Epoch: *epoch, CutoverID: *id}, stage)
	default:
		phase, err = schema.ChangeCutover(ctx, action, *id, *epoch)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(phase)
}

func postgresCutover(ctx context.Context, action string, args []string) error {
	flags := flag.NewFlagSet("db-cutover "+action, flag.ContinueOnError)
	bundle := flags.String("backup", "", "Path to a verified frozen SQLite backup")
	out := flags.String("out", "", "SQLite return output directory")
	destination := flags.String("db", "", "Existing SQLite return destination file")
	id := flags.String("id", "", "Stable return cutover operation identifier")
	epoch := flags.Int64("expected-epoch", 0, "Expected current PostgreSQL authority epoch")
	targetID := flags.String("target-id", "", "Original activated PostgreSQL target identity")
	returnDriver := flags.String("return-driver", "", "Return destination engine for freeze or abort (sqlite or mongodb)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	stageReturn := action == "stage-return"
	bindReturn := action == "seal-return" || action == "activate-return"
	changeReturn := action == "freeze-return" || action == "abort-return"
	returnCutover := changeReturn || stageReturn || bindReturn
	if *returnDriver != "" && (!changeReturn || (*returnDriver != "sqlite" && *returnDriver != "mongodb")) {
		return errors.New("-return-driver accepts sqlite or mongodb for freeze-return and abort-return")
	}
	if flags.NArg() != 0 || (action == "stage") != (*bundle != "") || stageReturn != (*out != "") ||
		bindReturn != (*destination != "") || (returnCutover && (*id == "" || *epoch < 2 || *targetID == "")) ||
		(!returnCutover && (*id != "" || *epoch != 0 || *targetID != "")) {
		return errors.New("stage requires -backup; target-status takes no arguments; return commands require -id, -expected-epoch and -target-id; stage-return requires -out; seal-return and activate-return require -db")
	}
	schema, err := openPostgresSchema(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = schema.Close() }()
	if bindReturn {
		expected := storage.CutoverReturn{Tenant: os.Getenv("MANTIS_TENANT_ID"), TargetID: *targetID, CutoverID: *id, Epoch: *epoch}
		owner, keys := os.Getenv("MANTIS_OWNER_TOKEN"), os.Getenv("MANTIS_CUTOVER_TARGET_KEY_FILE")
		if action == "seal-return" {
			result, err := hub.SealPostgresReturn(ctx, schema, expected, *destination, owner, keys)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		result, err := hub.ActivatePostgresReturn(ctx, schema, expected, *destination, owner, keys)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if stageReturn {
		result, err := hub.StagePostgresReturn(ctx, schema, os.Getenv("MANTIS_TENANT_ID"), *targetID, *id, *epoch, *out,
			os.Getenv("MANTIS_CUTOVER_TARGET_KEY_FILE"))
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	var result storage.CutoverStage
	if action == "stage" {
		sourceKeyFile := os.Getenv("MANTIS_CUTOVER_SOURCE_KEY_FILE")
		if sourceKeyFile == "" {
			sourceKeyFile = os.Getenv("MANTIS_CONTENT_KEY_FILE")
		}
		result, err = hub.StageSQLiteCutover(ctx, schema, os.Getenv("MANTIS_TENANT_ID"), *bundle, sourceKeyFile)
	} else if returnCutover {
		if *returnDriver == "mongodb" {
			result, err = schema.ChangeMongoReturnCutover(ctx, os.Getenv("MANTIS_TENANT_ID"), *targetID, *id, *epoch,
				action == "freeze-return", os.Getenv("MANTIS_OWNER_TOKEN"))
		} else {
			result, err = schema.ChangeReturnCutover(ctx, os.Getenv("MANTIS_TENANT_ID"), *targetID, *id, *epoch, action == "freeze-return")
		}
	} else {
		result, err = schema.CutoverTarget(ctx)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
