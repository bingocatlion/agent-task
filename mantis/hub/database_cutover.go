// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// StageSQLiteCutover imports verified source relations into a closed target.
func StageSQLiteCutover(ctx context.Context, target storage.CutoverStager, tenant, bundle, sourceKeyFile string) (storage.CutoverStage, error) {
	temp, err := os.MkdirTemp("", "mantis-frozen-source-")
	if err != nil {
		return storage.CutoverStage{}, err
	}
	defer func() { _ = os.RemoveAll(temp) }()
	image := filepath.Join(temp, "verified")
	manifest, err := RestoreSQLiteBundle(ctx, bundle, image)
	if err != nil {
		return storage.CutoverStage{}, err
	}
	if manifest.Cutover == nil {
		return storage.CutoverStage{}, errors.New("stage requires a verified frozen SQLite backup")
	}
	var digest string
	for _, file := range manifest.Files {
		if file.Path == snapshotDatabase {
			digest = file.SHA256
			break
		}
	}
	db, err := sqlite.InspectImage(ctx, filepath.Join(image, snapshotDatabase))
	if err != nil {
		return storage.CutoverStage{}, err
	}
	defer func() { _ = db.Close() }()
	projection, err := sqlite.ProjectCutoverImage(ctx, db, tenant, sourceKeyFile, filepath.Join(image, snapshotDatabase+".graphs"))
	if err != nil {
		return storage.CutoverStage{}, err
	}
	if _, err := target.Migrate(ctx); err != nil {
		return storage.CutoverStage{}, err
	}
	return target.StageCutover(ctx, tenant, digest, *manifest.Cutover, projection)
}
