// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

const (
	runtimeRestorePlanFileFlag         = "db-scylladb-runtime-restore-plan-file"
	runtimeRestoreVerifiedPlanFlag     = "db-scylladb-runtime-restore-verified-plan-sha256"
	runtimeRestoreRestorerFlag         = "db-scylladb-runtime-restore-restorer"
	runtimeRestoreReadbackFileFlag     = "db-scylladb-runtime-restore-readback-file"
	runtimeRestoreVerifiedReadbackFlag = "db-scylladb-runtime-restore-verified-readback-sha256"
	runtimeRestorePasswordEnv          = "MANTIS_EXECUTION_SCYLLADB_RUNTIME_RESTORE_RESTORER_PASSWORD"
)

type scyllaRuntimeRestoreFlags struct {
	file, verified, restorer       string
	readbackFile, verifiedReadback string
}

func isScyllaRuntimeRestoreExecutionAction(action string) bool {
	return action == migrationRuntimeRestoreApply || action == migrationRuntimeRestoreVerify || isScyllaRuntimeRestorePublicationAction(action)
}

func isScyllaRuntimeRestorePublicationAction(action string) bool {
	return action == migrationRuntimeRestorePublish || action == migrationRuntimePublicationVerify
}

func (f *scyllaRuntimeRestoreFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.file, runtimeRestorePlanFileFlag, "", "independently audited SQL 065 historical restore plan file")
	fs.StringVar(&f.verified, runtimeRestoreVerifiedPlanFlag, "", "independently approved SQL 065 plan's planSha256 value")
	fs.StringVar(&f.restorer, runtimeRestoreRestorerFlag, "", "dedicated historical ScyllaDB restorer role")
	fs.StringVar(&f.readbackFile, runtimeRestoreReadbackFileFlag, "", "independent SQL 065 historical restore readback receipt")
	fs.StringVar(&f.verifiedReadback, runtimeRestoreVerifiedReadbackFlag, "", "independently verified SQL 065 readback receipt SHA-256 including newline")
}

func (f scyllaRuntimeRestoreFlags) readPlan() (scylladb.MySQLScyllaRuntimeRestorePlan, error) {
	var zero, plan scylladb.MySQLScyllaRuntimeRestorePlan
	if f.file == "" || f.verified == "" || f.restorer == "" {
		return zero, errors.New("SQL 065 historical restore requires the plan file, verified plan SHA-256 and exact restorer role")
	}
	if err := decodeScyllaRuntimeRestoreReport(f.file, &plan); err != nil || plan.PlanSHA256 != f.verified {
		return zero, errors.New("SQL 065 historical restore plan differs from its independently verified SHA-256")
	}
	return plan, nil
}

func decodeScyllaRuntimeRestoreReport(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return errors.New("SQL 065 could not open its historical restore report")
	}
	defer file.Close()
	const reportLimit = 16 << 20
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > reportLimit {
		return errors.New("SQL 065 requires a bounded regular historical restore report")
	}
	decoder := json.NewDecoder(io.LimitReader(file, reportLimit))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil || decoder.Decode(new(any)) != io.EOF {
		return errors.New("SQL 065 historical restore report is invalid or ambiguous")
	}
	return nil
}

func (f scyllaRuntimeRestoreFlags) run(ctx context.Context, action string, destination *sql.DB,
	handoff scylladb.MySQLScyllaHandoffIntent, binding executionstorage.ScyllaMySQLReturnIntent,
	registration scylladb.RecoveryRegistration, out io.Writer,
) error {
	plan, err := f.readPlan()
	if err != nil {
		return err
	}
	config, err := executionScyllaConfig(true)
	if err != nil {
		return err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer original.Close()
	candidate := mysqlScyllaCandidateWithoutPassword(config)
	auditorPassword := os.Getenv(scyllaReturnAuditorPasswordEnv)
	intent := scylladb.MySQLScyllaRuntimeRestoreCommitIntent{Return: binding, Plan: plan, VerifiedPlanSHA256: f.verified, Restorer: f.restorer}
	if isScyllaRuntimeRestorePublicationAction(action) {
		var readback scylladb.MySQLScyllaRuntimeRestoreReadbackReceipt
		if f.verifiedReadback == "" || decodeScyllaRuntimeRestoreReport(f.readbackFile, &readback) != nil {
			return errors.New("SQL 065 historical publication requires an independently verified readback report")
		}
		publicationIntent := scylladb.MySQLScyllaRuntimeRestorePublicationIntent{Restore: intent, Readback: readback, VerifiedReadbackSHA256: f.verifiedReadback}
		var publication scylladb.MySQLScyllaRuntimeRestorePublication
		if action == migrationRuntimeRestorePublish {
			publication, err = scylladb.PublishMySQLScyllaRuntimeRestore(ctx, candidate, auditorPassword, os.Getenv(runtimeRestorePasswordEnv), original, destination, handoff, registration, publicationIntent)
		} else {
			publication, err = scylladb.VerifyMySQLScyllaRuntimeRestorePublication(ctx, candidate, auditorPassword, original, destination, handoff, registration, publicationIntent)
		}
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, publication)
	}
	if action == migrationRuntimeRestoreApply {
		err := scylladb.ApplyMySQLScyllaRuntimeRestore(ctx, candidate, auditorPassword, os.Getenv(runtimeRestorePasswordEnv), original, destination, handoff, registration, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, struct {
			Kind                    string `json:"kind"`
			PlanSHA256              string `json:"planSha256"`
			RuntimeWriterAuthorized bool   `json:"runtimeWriterAuthorized"`
		}{Kind: "scylladb-mysql-runtime-restore-applied", PlanSHA256: f.verified})
	}
	receipt, err := scylladb.VerifyMySQLScyllaRuntimeRestore(ctx, candidate, auditorPassword, original, destination, handoff, registration, intent)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
