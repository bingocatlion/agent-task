// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// Keep the local grant outside the SQLite file, backups and published stage.
// Both the location and this installation's grant must match the source seal.
func returnWitness(ctx context.Context, db cutoverReader, targetID string, create bool) (string, error) {
	var name string
	if err := db.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&name); err != nil {
		return "", err
	}
	database, err := filepath.EvalSymlinks(name)
	if err != nil || database == "" {
		return "", errors.New("the original SQLite return destination could not be identified")
	}
	dir, err := returnWitnessDirectory(create)
	if err != nil {
		return "", err
	}
	location := []byte("mantis/sqlite-return/v1\x00" + targetID + "\x00" + database)
	locationHash := sha256.Sum256(location)
	path := filepath.Join(dir, hex.EncodeToString(locationHash[:]))
	if rel, err := filepath.Rel(filepath.Dir(database), path); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", errors.New("the SQLite return witness must live outside the SQLite database directory")
	}
	var secret [32]byte
	defer clear(secret[:])
	if err := readCutoverWitness(path, secret[:]); errors.Is(err, os.ErrNotExist) && create {
		if err := createCutoverWitness(path, secret[:]); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", errors.New("the original SQLite return destination witness is missing or invalid")
	}
	digest := sha256.New()
	digest.Write(location)
	digest.Write(secret[:])
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func returnWitnessDirectory(create bool) (string, error) {
	dir := os.Getenv("MANTIS_RETURN_WITNESS_DIR")
	if dir == "" {
		config, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(config, "mantis", "return-witnesses")
	}
	if !filepath.IsAbs(dir) {
		return "", errors.New("MANTIS_RETURN_WITNESS_DIR must be an absolute private directory")
	}
	if create {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", err
		}
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || (runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0) {
		return "", errors.New("the SQLite return witness directory is missing or is not private")
	}
	return filepath.EvalSymlinks(dir)
}
