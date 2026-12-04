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

// databaseMongoStage verifies the archive and live freeze before contacting PostgreSQL.
func databaseMongoStage(ctx context.Context, args []string, output io.Writer) (resultErr error) {
	flags := flag.NewFlagSet("db-mongo-stage", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant from the MongoDB freeze and encrypted backup")
	operation := flags.String("operation", "", "Operation ID of the source freeze")
	directory := flags.String("backup", "", "Directory containing the encrypted backup bundle")
	keyFile := flags.String("backup-key-file", "", "Path to the independent backup keyring")
	sourceKeyFile := flags.String("source-content-key-file", "", "Original MongoDB content keyring for archived documents and memory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *directory == "" || !storage.ValidRuntimeIdentifier(*tenant) || !storage.ValidRuntimeIdentifier(*operation) {
		return errors.New("db-mongo-stage requires a valid -tenant and -operation, and a -backup directory")
	}
	image, manifest, err := loadMongoRuntimeArchive(ctx, *tenant, *directory, *keyFile)
	if err != nil {
		return err
	}
	if image.WriteFreeze == nil || image.WriteFreeze.Operation != *operation {
		return errors.New("MongoDB backup does not match the requested freeze operation")
	}
	if err := verifyMongoArchiveSource(ctx, flags, image); err != nil {
		return err
	}
	projection, err := mongoCutoverProjection(ctx, image, manifest.CreatedAt, *sourceKeyFile)
	if err != nil {
		return err
	}
	digest, err := mongoManifestDigest(manifest)
	if err != nil {
		return err
	}
	freeze := image.WriteFreeze
	origin := storage.MongoCutoverSource{SourceID: freeze.SourceID, TenantSHA256: image.TenantSHA256,
		CatalogVersion: image.CatalogVersion, Epoch: freeze.Epoch}
	target, err := openPostgresSchema(ctx, flags)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, target.Close()) }()
	stage, err := target.StageMongoCutover(ctx, *operation, digest, origin, projection)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(stage)
}
