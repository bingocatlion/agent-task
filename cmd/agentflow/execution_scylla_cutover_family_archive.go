// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

const scyllaCutoverFamilyArchiveMaximum = executionstorage.ScyllaMySQLFamilyReturnArchiveLimit

type scyllaCutoverFamilyArchiveReceipt struct {
	Kind          string `json:"kind"`
	PlanSHA256    string `json:"planSha256"`
	ArchiveSHA256 string `json:"archiveSha256"`
	NativeSHA256  string `json:"nativeSnapshotSha256"`
	NativeRows    int    `json:"nativeRows"`
}

func writeScyllaCutoverFamilyArchive(path, planSHA256 string, archive scylladb.MySQLScyllaCutoverFamilyArchive) (scyllaCutoverFamilyArchiveReceipt, error) {
	var zero scyllaCutoverFamilyArchiveReceipt
	directory := filepath.Dir(path)
	temporary, err := os.CreateTemp(directory, ".mantis-scylla-family-archive-*")
	if err != nil {
		return zero, err
	}
	defer os.Remove(temporary.Name())
	digest := sha256.New()
	if err := json.NewEncoder(io.MultiWriter(temporary, digest)).Encode(archive); err != nil {
		return zero, errors.Join(err, temporary.Close())
	}
	info, err := temporary.Stat()
	if err != nil || info.Size() > scyllaCutoverFamilyArchiveMaximum {
		return zero, errors.Join(errors.New("ScyllaDB family archive exceeds its file limit"), err, temporary.Close())
	}
	if err := errors.Join(temporary.Sync(), temporary.Close()); err != nil {
		return zero, err
	}
	receipt := familyArchiveReceipt(archive, planSHA256, hex.EncodeToString(digest.Sum(nil)))
	if err := os.Link(temporary.Name(), path); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return zero, err
		}
		written, err := readScyllaCutoverFamilyArchive(path, planSHA256)
		if err != nil || written != receipt {
			return zero, errors.Join(errors.New("ScyllaDB family archive output already exists with different evidence"), err)
		}
	}
	dir, err := os.Open(directory)
	if err != nil {
		return zero, err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return zero, err
	}
	return receipt, nil
}

func readScyllaCutoverFamilyArchive(path, planSHA256 string) (scyllaCutoverFamilyArchiveReceipt, error) {
	return visitScyllaCutoverFamilyArchive(path, planSHA256, nil)
}

func visitScyllaCutoverFamilyArchive(path, planSHA256 string,
	visit func(scylladb.MySQLScyllaCutoverFamilyArchive, scyllaCutoverFamilyArchiveReceipt) error,
) (scyllaCutoverFamilyArchiveReceipt, error) {
	var zero scyllaCutoverFamilyArchiveReceipt
	file, length, err := openPrivateScyllaFamilyArchive(path)
	if err != nil {
		return zero, err
	}
	defer file.Close()
	digest := sha256.New()
	content := &io.LimitedReader{R: file, N: length + 1}
	decoder := json.NewDecoder(io.TeeReader(content, digest))
	decoder.DisallowUnknownFields()
	var archive scylladb.MySQLScyllaCutoverFamilyArchive
	if err := decoder.Decode(&archive); err != nil {
		return zero, errors.New("ScyllaDB family archive contains invalid data")
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) || content.N != 1 {
		return zero, errors.New("ScyllaDB family archive changed length or contains trailing data")
	}
	if err := archive.Verify(planSHA256); err != nil {
		return zero, err
	}
	receipt := familyArchiveReceipt(archive, planSHA256, hex.EncodeToString(digest.Sum(nil)))
	if visit != nil {
		if err := visit(archive, receipt); err != nil {
			return zero, err
		}
	}
	return receipt, nil
}

func openPrivateScyllaFamilyArchive(path string) (*os.File, int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() <= 0 || info.Size() > scyllaCutoverFamilyArchiveMaximum {
		return nil, 0, errors.New("ScyllaDB family archive must be a bounded regular private file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) || opened.Size() != info.Size() || opened.Mode() != info.Mode() {
		_ = file.Close()
		return nil, 0, errors.New("ScyllaDB family archive changed before it could be read")
	}
	return file, opened.Size(), nil
}

func familyArchiveReceipt(archive scylladb.MySQLScyllaCutoverFamilyArchive, planSHA256, archiveSHA256 string) scyllaCutoverFamilyArchiveReceipt {
	return scyllaCutoverFamilyArchiveReceipt{Kind: "scylladb-mysql-cutover-family-archive-receipt", PlanSHA256: planSHA256,
		ArchiveSHA256: archiveSHA256, NativeSHA256: archive.Plan.NativeSnapshotSHA256, NativeRows: archive.Plan.NativeRows}
}

func processLocalScyllaCutoverFamilyArchive(driver, action string, out io.Writer) error {
	if driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	path, plan := os.Getenv(scyllaCutoverFamilyArchivePath), os.Getenv(scyllaCutoverFamilyPlanDigest)
	if path == "" {
		return fmt.Errorf("%s requires %s", action, scyllaCutoverFamilyArchivePath)
	}
	if action == planScyllaCutoverFamilyMySQL {
		var projection scylladb.MySQLScyllaCutoverFamilyProjection
		expected := os.Getenv(scyllaCutoverFamilyArchiveDigest)
		err := visitApprovedScyllaFamilyArchive(path, plan, expected, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			var err error
			projection, err = archive.ProjectMySQLFamilyRows(plan, expected)
			return err
		})
		if err != nil {
			return err
		}
		return writeExecutionMigrationReport(out, action, projection.Receipt)
	}
	if action == planScyllaCutoverOrdinaryMySQL {
		var projection scylladb.MySQLScyllaCutoverOrdinaryProjection
		expected := os.Getenv(scyllaCutoverFamilyArchiveDigest)
		err := visitApprovedScyllaFamilyArchive(path, plan, expected, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			var err error
			projection, err = archive.ProjectMySQLOrdinaryRows(plan, expected)
			return err
		})
		if err != nil {
			return err
		}
		return writeExecutionMigrationReport(out, action, projection.Receipt)
	}
	receipt, err := readScyllaCutoverFamilyArchive(path, plan)
	if err != nil {
		return err
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func visitApprovedScyllaFamilyArchive(path, plan, expected string, visit func(scylladb.MySQLScyllaCutoverFamilyArchive) error) error {
	_, err := visitScyllaCutoverFamilyArchive(path, plan, func(archive scylladb.MySQLScyllaCutoverFamilyArchive, receipt scyllaCutoverFamilyArchiveReceipt) error {
		if expected != receipt.ArchiveSHA256 {
			return errors.New("ScyllaDB family archive differs from the verified archive file digest")
		}
		return visit(archive)
	})
	return err
}

func (db executionDatabase) verifyScyllaFamilyMySQLAuthority(ctx context.Context, out io.Writer) error {
	const action = verifyScyllaCutoverFamilyMySQLACL
	if db.driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	if db.mysql != "" || db.mysqlReverseWriter != "" || db.mysqlReverseHandoff != "" || db.mysqlReverseSource != "" {
		return fmt.Errorf("%s requires only dedicated MySQL verifier credentials via %s", action, reverseMySQLReaderEnv)
	}
	path, plan, digest := os.Getenv(scyllaCutoverFamilyArchivePath), os.Getenv(scyllaCutoverFamilyPlanDigest), os.Getenv(scyllaCutoverFamilyArchiveDigest)
	if path == "" {
		return fmt.Errorf("%s requires %s", action, scyllaCutoverFamilyArchivePath)
	}
	var receipt executionstorage.ScyllaMySQLFamilyAuthorityReceipt
	err := visitApprovedScyllaFamilyArchive(path, plan, digest, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
		if archive.Dependencies == nil {
			return errors.New("MySQL family verification requires an archive with approved project and account dependencies")
		}
		workflows, err := archive.MySQLFamilyWorkflowRevisions(plan)
		if err != nil {
			return err
		}
		reader, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, db.mysqlReverseReader)
		if err != nil {
			return err
		}
		defer reader.Close()
		receipt, err = executionstorage.VerifyScyllaMySQLFamilyAuthority(ctx, reader, db.reverseCandidate,
			plan, digest, archive.Plan.DependencySHA256, *archive.Dependencies, workflows)
		return err
	})
	if err != nil {
		return err
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
