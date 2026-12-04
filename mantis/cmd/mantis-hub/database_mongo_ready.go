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
	"mantis.local/mantis/hub/storage/mongodb"
)

func databaseMongoTransfer(ctx context.Context, command string, args []string, output io.Writer) (resultErr error) {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant from the MongoDB freeze and encrypted backup")
	operation := flags.String("operation", "", "Operation ID of the source freeze")
	targetID := flags.String("target-id", "", "ID returned by db-mongo-stage")
	directory := flags.String("backup", "", "Directory containing the encrypted backup bundle")
	keyFile := flags.String("backup-key-file", "", "Path to the independent backup keyring")
	sourceKeyFile := flags.String("source-content-key-file", "", "Original MongoDB keyring for archived protected content")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *directory == "" || !storage.ValidRuntimeIdentifier(*tenant) || !storage.ValidRuntimeIdentifier(*operation) ||
		!storage.ValidRuntimeIdentifier(*targetID) {
		return errors.New(command + " requires valid -tenant, -operation, -target-id and -backup values")
	}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if len(owner) < 16 {
		return errors.New(command + " requires MANTIS_OWNER_TOKEN")
	}
	image, manifest, err := loadMongoRuntimeArchive(ctx, *tenant, *directory, *keyFile)
	if err != nil {
		return err
	}
	freeze := image.WriteFreeze
	if freeze == nil || freeze.Operation != *operation {
		return errors.New("MongoDB backup does not match the requested freeze operation")
	}
	digest, err := mongoManifestDigest(manifest)
	if err != nil {
		return err
	}
	source, err := openMongoSchema(ctx, flags, mongodb.Options{})
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, (mongoDatabaseCloser{source}).Close()) }()
	if err := auditMongoStartup(ctx, source, "audit"); err != nil {
		return err
	}
	origin := storage.MongoCutoverSource{SourceID: freeze.SourceID, TenantSHA256: image.TenantSHA256,
		CatalogVersion: image.CatalogVersion, Epoch: freeze.Epoch}
	coordinates := storage.MongoCutoverTarget{Tenant: *tenant, TargetID: *targetID, Operation: *operation, ManifestSHA256: digest, Source: origin}
	var prior *storage.MongoCutoverSeal
	if command != "db-mongo-ready" {
		if freeze.Phase != "frozen" || !coordinates.Valid() {
			return errors.New(command + " requires a frozen backup from the current MongoDB catalog")
		}
		prior, err = source.ReadTenantCutoverSeal(ctx, *tenant, owner)
		if err != nil {
			return err
		}
		if prior != nil {
			if prior.MongoCutoverTarget != coordinates {
				return &storage.TaskClaimError{Code: "SOURCE_SEALED", Message: "The MongoDB source is already sealed for different target coordinates."}
			}
			if command == "db-mongo-seal" {
				return json.NewEncoder(output).Encode(prior)
			}
		} else if command == "db-mongo-activate" {
			return &storage.TaskClaimError{Code: "SOURCE_NOT_SEALED", Message: "The MongoDB source has no committed cutover seal."}
		}
	} else if err := source.VerifyFrozenCatalog(ctx, owner, image); err != nil {
		return err
	}
	target, err := openPostgresSchema(ctx, flags)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, target.Close()) }()
	projection, err := mongoCutoverProjection(ctx, image, manifest.CreatedAt, *sourceKeyFile)
	if err != nil {
		return err
	}
	if command == "db-mongo-activate" {
		active, err := target.ActivateMongoCutover(ctx, *prior, owner, projection)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(active)
	}
	stage, err := target.CheckMongoCutoverReady(ctx, *operation, digest, *targetID, owner, origin, projection)
	if err != nil {
		return err
	}
	if command == "db-mongo-seal" {
		seal, err := source.SealTenantCutover(ctx, owner, coordinates)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(seal)
	}
	// Revalidate the source after the destination snapshot has been checked.
	if err := source.VerifyFrozenCatalog(ctx, owner, image); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(struct {
		Phase string               `json:"phase"`
		Stage storage.CutoverStage `json:"stage"`
	}{Phase: "ready", Stage: stage})
}

func mongoCutoverProjection(ctx context.Context, image mongodb.RuntimeArchive, created time.Time, keyPath string) (storage.RuntimeArchive, error) {
	var keys *storage.ContentKeyring
	_, _, graphSnapshots, _ := image.GraphCounts()
	if image.DocumentVersionCount() != 0 || image.MemoryVersionCount() != 0 || image.PlanDraftCount() != 0 ||
		image.PlanConflictCount() != 0 || graphSnapshots != 0 {
		if keyPath == "" {
			keyPath = os.Getenv("MANTIS_CONTENT_KEY_FILE")
		}
		if keyPath == "" {
			return storage.RuntimeArchive{}, errors.New("supply -source-content-key-file or MANTIS_CONTENT_KEY_FILE for MongoDB protected content")
		}
		var err error
		keys, err = storage.LoadContentKeys(keyPath)
		if err != nil {
			return storage.RuntimeArchive{}, err
		}
		if err := image.VerifyCutoverContentKeys(ctx, keys); err != nil {
			return storage.RuntimeArchive{}, err
		}
	}
	return image.CutoverProjection(created, keys), nil
}
