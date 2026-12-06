// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type postgresReturnReader interface {
	ReadReturnImage(context.Context, string, string, string, int64, func(storage.ReturnImage) error) error
}

// VerifyReturnOwner checks the configured service Owner for a staged PostgreSQL return.
func (s *Store) VerifyReturnOwner(ctx context.Context, credential string) error {
	return sqlite.NewSchema(s.db, nil).VerifyReturnOwner(ctx, credential)
}

// StagePostgresReturn publishes a fenced SQLite database without replacing any existing target.
func StagePostgresReturn(ctx context.Context, source postgresReturnReader, tenant, sourceID, id string, epoch int64, out, targetKeys string) (storage.ReturnStage, error) {
	if out == "" {
		return storage.ReturnStage{}, errors.New("stage-return requires a SQLite output directory")
	}
	out, err := filepath.Abs(out)
	if err != nil {
		return storage.ReturnStage{}, err
	}
	temporary, err := os.MkdirTemp(filepath.Dir(out), ".mantis-return-")
	if err != nil {
		return storage.ReturnStage{}, err
	}
	defer func() { _ = os.RemoveAll(temporary) }()
	publication := filepath.Join(temporary, "publication")
	if err := os.Mkdir(publication, 0700); err != nil {
		return storage.ReturnStage{}, err
	}
	artifact := filepath.Join(publication, snapshotDatabase)
	store, err := sqlite.Open(filepath.Join(temporary, "work.db"))
	if err != nil {
		return storage.ReturnStage{}, err
	}
	defer func() { _ = store.Close() }()
	schema := sqlite.NewSchema(store, nil)
	if _, err := schema.Migrate(ctx); err != nil {
		return storage.ReturnStage{}, err
	}
	var stage storage.ReturnStage
	if err := source.ReadReturnImage(ctx, tenant, sourceID, id, epoch, func(image storage.ReturnImage) error {
		var err error
		stage, err = importPostgresReturn(ctx, schema, image, targetKeys, artifact+".graphs")
		return err
	}); err != nil {
		return storage.ReturnStage{}, err
	}
	if err := sqlite.Export(ctx, store, artifact); err != nil {
		return storage.ReturnStage{}, err
	}
	if _, err := inspectReturnSQLiteStage(ctx, artifact, targetKeys); err != nil {
		return storage.ReturnStage{}, err
	}
	return publishReturnSQLiteStage(ctx, out, publication, targetKeys, stage, syncReturnDirectory)
}

func importPostgresReturn(ctx context.Context, schema sqlite.Schema, image storage.ReturnImage, targetKeys, graphDir string) (storage.ReturnStage, error) {
	return schema.StageReturn(ctx, image, targetKeys, graphDir, returnPlanPublicationJSON, returnTaskDetailJSON)
}

type postgresReturnWriter interface {
	SealReturn(context.Context, storage.ReturnStage, string, func(storage.ReturnImage) (string, error)) (storage.CutoverStage, error)
	ReadReturnSeal(context.Context, storage.CutoverReturn) (storage.ReturnSeal, error)
}

// SealPostgresReturn binds the original, fenced PostgreSQL database to the
// verified SQLite file on the machine that will run the destination.
func SealPostgresReturn(ctx context.Context, source postgresReturnWriter, expected storage.CutoverReturn, path, owner, targetKeys string) (storage.CutoverStage, error) {
	db, err := openReturnDestination(path)
	if err != nil {
		return storage.CutoverStage{}, err
	}
	defer func() { _ = db.Close() }()
	var result storage.CutoverStage
	err = sqlite.NewSchema(db, nil).PrepareReturnSeal(ctx, owner, targetKeys, path+".graphs", func(stage storage.ReturnStage, witness string) error {
		if err := requireReturnCoordinates(stage.PostgresReturn, expected); err != nil {
			return err
		}
		result, err = source.SealReturn(ctx, stage, witness, func(image storage.ReturnImage) (string, error) {
			return auditLiveReturnProjection(ctx, image, targetKeys)
		})
		return err
	})
	return result, err
}

// ActivatePostgresReturn lets the sealed SQLite destination accept writes.
func ActivatePostgresReturn(ctx context.Context, source postgresReturnWriter, expected storage.CutoverReturn, path, owner, targetKeys string) (storage.ReturnActivation, error) {
	db, err := openReturnDestination(path)
	if err != nil {
		return storage.ReturnActivation{}, err
	}
	defer func() { _ = db.Close() }()
	return sqlite.NewSchema(db, nil).ActivateReturn(ctx, owner, targetKeys, path+".graphs", func(frozen storage.CutoverReturn) (storage.ReturnSeal, error) {
		if err := requireReturnCoordinates(frozen, expected); err != nil {
			return storage.ReturnSeal{}, err
		}
		return source.ReadReturnSeal(ctx, frozen)
	})
}

func openReturnDestination(path string) (*sql.DB, error) {
	if _, err := os.Lstat(path); err != nil {
		return nil, err
	}
	return sqlite.Open(path)
}

func requireReturnCoordinates(source, expected storage.CutoverReturn) error {
	if source.Tenant != expected.Tenant || source.TargetID != expected.TargetID ||
		source.CutoverID != expected.CutoverID || source.Epoch != expected.Epoch {
		return errors.New("the SQLite destination does not match the configured PostgreSQL tenant, original target and return epoch")
	}
	return nil
}

func auditLiveReturnProjection(ctx context.Context, image storage.ReturnImage, targetKeys string) (string, error) {
	directory, err := os.MkdirTemp("", "mantis-return-audit-")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	db, err := sqlite.Open(filepath.Join(directory, "audit.db"))
	if err != nil {
		return "", err
	}
	defer func() { _ = db.Close() }()
	schema := sqlite.NewSchema(db, nil)
	if _, err := schema.Migrate(ctx); err != nil {
		return "", err
	}
	result, err := importPostgresReturn(ctx, schema, image, targetKeys, filepath.Join(directory, "graphs"))
	return result.SourceSHA256, err
}

func returnTaskDetailJSON(task storage.RuntimeTask) ([]byte, error) {
	return json.Marshal(runtimeTaskDetail(task))
}

func returnPlanPublicationJSON(publication storage.RuntimePlanPublication) (string, error) {
	result, err := planImportResult(publication)
	if err != nil {
		return "", err
	}
	if result.ImportID != publication.ImportID || result.PlanVersion != publication.PlanVersion {
		return "", errors.New("the imported plan publication receipt has conflicting coordinates")
	}
	data, err := json.Marshal(result)
	return string(data), err
}

func inspectReturnSQLiteStage(ctx context.Context, path, targetKeys string) (storage.ReturnStage, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return storage.ReturnStage{}, err
	}
	if !info.Mode().IsRegular() {
		return storage.ReturnStage{}, errors.New("the SQLite return target must be a regular database file")
	}
	// A previously published target can have an open WAL connection. Audit its
	// live view so a newer committed change cannot hide behind the main image.
	db, err := sqlite.Open(path)
	if err != nil {
		return storage.ReturnStage{}, err
	}
	defer func() { _ = db.Close() }()
	state, err := sqlite.NewSchema(db, nil).Cutover(ctx)
	if err != nil {
		return storage.ReturnStage{}, err
	}
	if state.Phase != "return-staged" || state.ReturnStage == nil {
		return storage.ReturnStage{}, errors.New("the SQLite output already contains a database outside return staging")
	}
	if err := sqlite.VerifyReturnContent(ctx, db, targetKeys, path+".graphs"); err != nil {
		return storage.ReturnStage{}, err
	}
	if err := sqlite.VerifyReturnTargetRows(ctx, db, *state.ReturnStage); err != nil {
		return storage.ReturnStage{}, err
	}
	return *state.ReturnStage, nil
}

func publishReturnSQLiteStage(ctx context.Context, out, publication, targetKeys string, stage storage.ReturnStage,
	syncDirectory func(string) error) (storage.ReturnStage, error) {
	// The database and its graph objects become visible together. Exclusive rename
	// also protects an empty directory created by someone else during staging.
	if err := syncDirectory(publication); err != nil {
		return storage.ReturnStage{}, err
	}
	if moveErr := moveReturnDirectory(publication, out); moveErr != nil {
		info, err := os.Lstat(out)
		if err != nil {
			return storage.ReturnStage{}, moveErr
		}
		if !info.IsDir() {
			return storage.ReturnStage{}, errors.New("the existing return output path must be a directory")
		}
		previous, err := inspectReturnSQLiteStage(ctx, filepath.Join(out, snapshotDatabase), targetKeys)
		if err != nil {
			return storage.ReturnStage{}, err
		}
		if previous.SourceSHA256 != stage.SourceSHA256 {
			return storage.ReturnStage{}, errors.New("the SQLite return target already holds a different source image or projection")
		}
		stage = previous
	}
	// An earlier rename may be visible even though its parent was never synced.
	if err := syncDirectory(filepath.Dir(out)); err != nil {
		return storage.ReturnStage{}, errors.Join(&storage.TaskClaimError{
			Code: "COMMIT_UNKNOWN", Message: "Retry the same SQLite return coordinates and output directory.",
		}, err)
	}
	return stage, nil
}

func syncReturnDirectory(path string) error {
	if runtime.GOOS == "windows" {
		return nil // MoveFileEx flushes the publication on Windows.
	}
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
