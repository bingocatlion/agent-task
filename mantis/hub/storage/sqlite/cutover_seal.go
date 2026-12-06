// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"time"

	"mantis.local/mantis/hub/storage"
)

const cutoverSealVersion = 44

var (
	cutoverDigest   = regexp.MustCompile(`^[a-f0-9]{64}$`)
	cutoverTargetID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
)

func readCutoverSeal(ctx context.Context, tx cutoverReader, state CutoverState) (CutoverState, error) {
	var seal storage.CutoverSeal
	var sealedAt int64
	var epoch int64
	var id string
	err := tx.QueryRowContext(ctx, `SELECT epoch,cutover_id,tenant,target_id,source_sha256,sealed_at
		FROM storage_cutover_seal WHERE id=1`).Scan(&epoch, &id, &seal.Tenant, &seal.TargetID, &seal.SourceSHA256, &sealedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	if state.Phase != "frozen" || epoch != state.Epoch || id != state.CutoverID || !cutoverIDPattern.MatchString(seal.Tenant) ||
		!cutoverTargetID.MatchString(seal.TargetID) || !cutoverDigest.MatchString(seal.SourceSHA256) {
		return state, errors.New("SQLite source seal does not match its frozen epoch")
	}
	seal.SealedAt = time.UnixMilli(sealedAt).UTC()
	state.Phase, state.Seal = "sealed", &seal
	return state, nil
}

// ReadCutoverProof verifies the committed seal in the original SQLite database.
func (s Schema) ReadCutoverProof(ctx context.Context, expected storage.SnapshotCutover) (storage.CutoverSeal, error) {
	scripts, err := LoadMigrations()
	if err != nil {
		return storage.CutoverSeal{}, err
	}
	var proof storage.CutoverSeal
	_, err = s.transact(ctx, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil {
			return status, err
		}
		if status.Version < cutoverSealVersion {
			return status, errors.New("the original SQLite source must be sealed before activation")
		}
		state, err := readCutover(ctx, tx)
		if err != nil {
			return status, err
		}
		state, err = readCutoverSeal(ctx, tx, state)
		if err != nil {
			return status, err
		}
		if state.Seal == nil || state.CutoverID != expected.CutoverID || state.Epoch != expected.Epoch {
			return status, errors.New("the original SQLite source must be sealed for the requested epoch before activation")
		}
		if _, err := requireCutoverSourceWitness(ctx, tx); err != nil {
			return status, err
		}
		proof = *state.Seal
		return status, nil
	})
	return proof, err
}

// SealCutover binds the live frozen source to exactly one audited target.
func (s Schema) SealCutover(ctx context.Context, expected storage.SnapshotCutover, target storage.CutoverStage) (CutoverState, error) {
	if target.Phase != "staged" || target.Source == nil || *target.Source != expected || len(target.Deferred) != 0 ||
		!cutoverTargetID.MatchString(target.TargetID) || !cutoverIDPattern.MatchString(target.Tenant) || !cutoverDigest.MatchString(target.SourceSHA256) {
		return CutoverState{}, errors.New("the PostgreSQL target must be fully staged for the requested source epoch")
	}
	scripts, err := LoadMigrations()
	if err != nil {
		return CutoverState{}, err
	}
	var out CutoverState
	_, err = s.transact(ctx, nil, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil {
			return status, err
		}
		if status.Version < cutoverSealVersion {
			return status, errors.New("abort the legacy frozen epoch and apply SQLite SQL 044 before sealing")
		}
		state, err := readCutover(ctx, tx)
		if err != nil {
			return status, err
		}
		if state.Phase != "frozen" || state.CutoverID != expected.CutoverID || state.Epoch != expected.Epoch {
			return status, errors.New("the SQLite source no longer matches the staged frozen epoch")
		}
		out, err = s.sealFrozenSource(ctx, tx, state, target)
		return status, err
	})
	return s.reconcileCutoverWrite(ctx, out, err, func(ctx context.Context, tx *sql.Tx, current CutoverState) error {
		if current.Epoch != expected.Epoch || current.CutoverID != expected.CutoverID || !cutoverSealMatchesTarget(current.Seal, target) {
			return errors.New("the current SQLite source seal does not confirm this cutover target")
		}
		_, err := requireCutoverSourceWitness(ctx, tx)
		return err
	})
}

func cutoverSealMatchesTarget(seal *storage.CutoverSeal, target storage.CutoverStage) bool {
	return seal != nil && seal.TargetID == target.TargetID && seal.Tenant == target.Tenant && seal.SourceSHA256 == target.SourceSHA256
}

func (s Schema) sealFrozenSource(ctx context.Context, tx *sql.Tx, state CutoverState, target storage.CutoverStage) (CutoverState, error) {
	path, err := requireCutoverSourceWitness(ctx, tx)
	if err != nil {
		return state, err
	}
	state, err = readCutoverSeal(ctx, tx, state)
	if err != nil {
		return state, err
	}
	if state.Seal != nil {
		if !cutoverSealMatchesTarget(state.Seal, target) {
			return state, errors.New("the SQLite source epoch is sealed for a different target")
		}
		return state, nil
	}
	digest, err := hashFrozenSource(ctx, path)
	if err != nil {
		return state, err
	}
	if digest != target.SourceSHA256 {
		return state, errors.New("the live SQLite source checksum does not match the staged snapshot")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_cutover_seal(id,epoch,cutover_id,tenant,target_id,source_sha256,sealed_at)
		VALUES(1,?,?,?,?,?,?)`, state.Epoch, state.CutoverID, target.Tenant, target.TargetID, digest, s.now().UnixMilli()); err != nil {
		return state, err
	}
	return readCutoverSeal(ctx, tx, state)
}

func requireCutoverSourceWitness(ctx context.Context, tx *sql.Tx) (string, error) {
	path, witness, err := cutoverSourceWitness(ctx, tx, false)
	if err != nil {
		return "", err
	}
	var expected string
	if err := tx.QueryRowContext(ctx, `SELECT source_witness FROM storage_cutover WHERE id=1`).Scan(&expected); err != nil {
		return "", err
	}
	if witness != expected {
		return "", errors.New("the original SQLite source witness does not match the frozen epoch")
	}
	return path, nil
}

func cutoverSourceWitness(ctx context.Context, tx *sql.Tx, create bool) (string, string, error) {
	var name string
	if err := tx.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&name); err != nil {
		return "", "", err
	}
	path, err := filepath.EvalSymlinks(name)
	if err != nil || path == "" {
		return "", "", errors.New("the original SQLite source file could not be identified")
	}
	witnessFile := path + ".cutover-witness"
	var secret [32]byte
	if err := readCutoverWitness(witnessFile, secret[:]); errors.Is(err, os.ErrNotExist) && create {
		if err := createCutoverWitness(witnessFile, secret[:]); err != nil {
			return "", "", err
		}
	} else if err != nil {
		return "", "", errors.New("the original SQLite source witness is missing or invalid")
	}
	h := sha256.New()
	h.Write(secret[:])
	clear(secret[:])
	h.Write([]byte(path))
	return path, hex.EncodeToString(h.Sum(nil)), nil
}

func readCutoverWitness(path string, destination []byte) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(len(destination)) || (runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0) {
		return errors.New("invalid SQLite cutover witness file")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	_, err = io.ReadFull(file, destination)
	return errors.Join(err, file.Close())
}

func createCutoverWitness(path string, secret []byte) error {
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".mantis-cutover-witness-")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(file.Name()) }()
	_, err = file.Write(secret)
	if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil || runtime.GOOS == "windows" {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

// Re-export through a separate WAL reader while the caller holds the source
// writer lock. Nothing may advance the epoch between comparison and sealing.
func hashFrozenSource(ctx context.Context, path string) (string, error) {
	reader, err := Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = reader.Close() }()
	work, err := os.MkdirTemp("", "mantis-cutover-seal-")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(work) }()
	image := filepath.Join(work, "source.sqlite")
	if err := Export(ctx, reader, image); err != nil {
		return "", err
	}
	file, err := os.Open(image)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(h, file)
	return hex.EncodeToString(h.Sum(nil)), errors.Join(err, file.Close())
}
