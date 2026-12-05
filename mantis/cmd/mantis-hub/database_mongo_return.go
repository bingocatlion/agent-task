// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"slices"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
	"mantis.local/mantis/hub/storage/postgres"
)

func databaseMongoReturn(ctx context.Context, command string, args []string, output io.Writer) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	tenant := flags.String("tenant", os.Getenv("MANTIS_TENANT_ID"), "Tenant owning the frozen PostgreSQL source")
	target := flags.String("target-id", "", "Original activated PostgreSQL target identity")
	operation := flags.String("id", "", "Frozen return operation identifier")
	epoch := flags.Int64("expected-epoch", 0, "Expected frozen PostgreSQL return epoch")
	digest := flags.String("expected-sha256", "", "Verify a previously observed source digest")
	mongoTarget := flags.String("mongo-target-id", "", "Original reserved MongoDB destination identity")
	targetDigest := flags.String("expected-target-sha256", "", "Approved digest from db-mongo-return-ready")
	mongoKeyFile := flags.String("mongo-content-key-file", "", "Content keyring for the reserved MongoDB destination")
	mongoGraphDir := flags.String("mongo-graph-blob-dir", "", "Graph object directory for the reserved MongoDB destination")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *tenant == "" || *target == "" || *operation == "" || *epoch < 3 {
		return errors.New(command + " requires a tenant, -id, -target-id and the frozen -expected-epoch")
	}
	reserve := command == "db-mongo-return-reserve"
	ready := command == "db-mongo-return-ready"
	seal := command == "db-mongo-return-seal"
	activate := command == "db-mongo-return-activate"
	stage := ready || seal || activate || slices.Contains(mongoReturnStages, command)
	protected, graph := mongoReturnStageKeys(command)
	if (seal || activate) != (*targetDigest != "") {
		return errors.New("Use -expected-target-sha256 from the readiness report for MongoDB return sealing or activation")
	}
	if (reserve || stage) && (*digest == "" || os.Getenv("MANTIS_MONGODB_DATABASE") == "") {
		return errors.New(command + " requires -expected-sha256 and an explicit MANTIS_MONGODB_DATABASE")
	}
	if stage != (*mongoTarget != "") {
		return errors.New("Use -mongo-target-id from the reservation for MongoDB return staging")
	}
	if protected != (*mongoKeyFile != "") {
		return errors.New("Use -mongo-content-key-file for MongoDB return protected data staging")
	}
	if graph != (*mongoGraphDir != "") {
		return errors.New("Use -mongo-graph-blob-dir for MongoDB return graph staging")
	}
	schema, err := openPostgresSchema(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = schema.Close() }()
	coordinates := storage.CutoverReturn{Tenant: *tenant, TargetID: *target, CutoverID: *operation, Epoch: *epoch}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	config := mongodb.Options{ContentKeyFile: *mongoKeyFile, GraphBlobDir: *mongoGraphDir}
	if seal {
		receipt, err := schema.SealMongoReturn(ctx, coordinates, owner, *digest, *mongoTarget, *targetDigest,
			func(ctx context.Context, source storage.MongoReturnSource) (storage.MongoReturnReady, error) {
				destination, err := openMongoSchema(ctx, flags, config)
				if err != nil {
					return storage.MongoReturnReady{}, err
				}
				defer func() { _ = (mongoDatabaseCloser{destination}).Close() }()
				return verifyMongoReturnDestination(ctx, schema, destination, coordinates, owner, *mongoTarget, source)
			})
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(receipt)
	}
	if activate {
		seal, err := schema.ReadMongoReturnSeal(ctx, coordinates, owner)
		if err != nil {
			return err
		}
		if seal.SourceSHA256 != *digest {
			return &storage.TaskClaimError{Code: "SOURCE_MISMATCH", Message: "The live PostgreSQL return seal has a different source digest."}
		}
		if seal.TargetSHA256 != *targetDigest {
			return &storage.TaskClaimError{Code: "TARGET_MISMATCH", Message: "The live PostgreSQL return seal has a different target digest."}
		}
		destination, err := openMongoSchema(ctx, flags, config)
		if err != nil {
			return err
		}
		defer func() { _ = (mongoDatabaseCloser{destination}).Close() }()
		result, err := destination.ActivatePostgresReturnTarget(ctx, coordinates, *mongoTarget, seal,
			func(ctx context.Context) (storage.MongoReturnReady, error) {
				var ready storage.MongoReturnReady
				err := schema.WithVerifiedSealedMongoReturnSource(ctx, coordinates, owner, seal, func(ctx context.Context, source storage.MongoReturnSource) error {
					output, verifyErr := verifyMongoReturnDestination(ctx, schema, destination, coordinates, owner, *mongoTarget, source)
					ready = output
					return verifyErr
				})
				return ready, err
			})
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(result)
	}
	if stage {
		destination, err := openMongoSchema(ctx, flags, config)
		if err != nil {
			return err
		}
		defer func() { _ = (mongoDatabaseCloser{destination}).Close() }()
		if ready {
			var receipt storage.MongoReturnReady
			err = schema.WithVerifiedMongoReturnSource(ctx, coordinates, owner, *digest, func(ctx context.Context, source storage.MongoReturnSource) error {
				receipt, err = verifyMongoReturnDestination(ctx, schema, destination, coordinates, owner, *mongoTarget, source)
				return err
			})
			if err != nil {
				return err
			}
			return json.NewEncoder(output).Encode(receipt)
		}
		receipt, err := stageMongoReturn(ctx, command, schema, destination, coordinates, owner, *digest, *mongoTarget)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(receipt)
	}
	if !reserve {
		source, err := schema.InspectMongoReturnSource(ctx, coordinates, owner, *digest)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(source)
	}
	var receipt storage.MongoReturnReservation
	err = schema.WithVerifiedMongoReturnSource(ctx, coordinates, owner, *digest, func(ctx context.Context, source storage.MongoReturnSource) error {
		destination, err := openMongoSchema(ctx, flags, mongodb.Options{})
		if err != nil {
			return err
		}
		defer func() { _ = (mongoDatabaseCloser{destination}).Close() }()
		receipt, err = destination.ReservePostgresReturnTarget(ctx, source)
		return err
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(receipt)
}

var mongoReturnStages = []string{
	"db-mongo-return-stage", "db-mongo-return-authority", "db-mongo-return-reviews", "db-mongo-return-history",
	"db-mongo-return-documents", "db-mongo-return-memory", "db-mongo-return-files", "db-mongo-return-refs",
	"db-mongo-return-graphs", "db-mongo-return-plans", "db-mongo-return-legacy-rules", "db-mongo-return-rules",
	"db-mongo-return-registrations", "db-mongo-return-runner", "db-mongo-return-control-receipts",
	"db-mongo-return-task-receipts", "db-mongo-return-catalog",
}

func mongoReturnStageKeys(command string) (protected, graph bool) {
	switch command {
	case "db-mongo-return-ready", "db-mongo-return-seal", "db-mongo-return-activate", "db-mongo-return-graphs":
		return true, true
	case "db-mongo-return-documents", "db-mongo-return-memory", "db-mongo-return-files", "db-mongo-return-plans", "db-mongo-return-catalog":
		return true, false
	default:
		return false, false
	}
}

func verifyMongoReturnDestination(ctx context.Context, schema *postgres.Schema, destination *mongodb.Store,
	coordinates storage.CutoverReturn, owner, targetID string, source storage.MongoReturnSource) (storage.MongoReturnReady, error) {
	return destination.VerifyPostgresReturnTarget(ctx, targetID, source, func(ctx context.Context) error {
		for _, step := range mongoReturnStages {
			if _, err := stageMongoReturn(ctx, step, schema, destination, coordinates, owner, source.SourceSHA256, targetID); err != nil {
				return err
			}
		}
		return nil
	})
}

func stageMongoReturn(ctx context.Context, command string, schema *postgres.Schema, destination *mongodb.Store,
	coordinates storage.CutoverReturn, owner, digest, targetID string) (storage.MongoReturnDataStage, error) {
	var receipt storage.MongoReturnDataStage
	var err error
	switch command {
	case "db-mongo-return-catalog":
		err = schema.WithVerifiedMongoReturnCatalog(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnCatalog) error {
			receipt, err = destination.StagePostgresReturnCatalog(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-task-receipts":
		err = schema.WithVerifiedMongoReturnTaskReceipts(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnTaskReceipts) error {
			receipt, err = destination.StagePostgresReturnTaskReceipts(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-control-receipts":
		err = schema.WithVerifiedMongoReturnControlReceipts(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnControlReceipts) error {
			receipt, err = destination.StagePostgresReturnControlReceipts(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-registrations":
		err = schema.WithVerifiedMongoReturnRegistrations(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnRegistrations) error {
			receipt, err = destination.StagePostgresReturnRegistrations(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-rules":
		err = schema.WithVerifiedMongoReturnRules(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnModernRules) error {
			receipt, err = destination.StagePostgresReturnRules(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-legacy-rules":
		err = schema.WithVerifiedMongoReturnLegacyRules(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnLegacyRules) error {
			receipt, err = destination.StagePostgresReturnLegacyRules(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-plans":
		err = schema.WithVerifiedMongoReturnPlans(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnPlans) error {
			receipt, err = destination.StagePostgresReturnPlans(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-graphs":
		err = schema.WithVerifiedMongoReturnGraphs(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnGraphs) error {
			receipt, err = destination.StagePostgresReturnGraphs(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-refs":
		err = schema.WithVerifiedMongoReturnRefs(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnRefs) error {
			receipt, err = destination.StagePostgresReturnRefs(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-files":
		err = schema.WithVerifiedMongoReturnFiles(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnFiles) error {
			receipt, err = destination.StagePostgresReturnFiles(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-memory":
		err = schema.WithVerifiedMongoReturnMemory(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnMemory) error {
			receipt, err = destination.StagePostgresReturnMemory(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-documents":
		err = schema.WithVerifiedMongoReturnDocuments(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnDocuments) error {
			receipt, err = destination.StagePostgresReturnDocuments(ctx, targetID, source)
			return err
		})
	case "db-mongo-return-authority":
		err = schema.WithVerifiedMongoReturnAuthority(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnAuthority) error {
			receipt, err = destination.StagePostgresReturnAuthority(ctx, targetID, source)
			return err
		})
	default:
		err = schema.WithVerifiedMongoReturnCore(ctx, coordinates, owner, digest, func(ctx context.Context, source storage.MongoReturnCore) error {
			switch command {
			case "db-mongo-return-reviews":
				receipt, err = destination.StagePostgresReturnReviews(ctx, targetID, source)
			case "db-mongo-return-history":
				receipt, err = destination.StagePostgresReturnHistory(ctx, targetID, source)
			case "db-mongo-return-runner":
				receipt, err = destination.StagePostgresReturnRunner(ctx, targetID, source)
			default:
				receipt, err = destination.StagePostgresReturnCore(ctx, targetID, source)
			}
			return err
		})
	}
	return receipt, err
}
