// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"agentflow/internal/executionstorage"
)

const (
	dispatchMigrationAuditAction  = "dispatch-migration-audit"
	migrationSourceEvidenceAction = "migration-source-evidence"
	migrationPlanAction           = "migration-plan"
	migrationStageAction          = "migration-stage"
	migrationVerifyAction         = "migration-verify"
)

func isMySQLMigrationAction(action string) bool {
	return action == dispatchMigrationAuditAction || action == migrationSourceEvidenceAction || action == migrationPlanAction || isMySQLMigrationBatchAction(action) || isMySQLMigrationCutoverAction(action)
}

func isMySQLMigrationBatchAction(action string) bool {
	return action == migrationStageAction || action == migrationVerifyAction
}

func (db executionDatabase) validateMySQLMigrationProject(action string) error {
	if db.driver != "mysql" {
		return fmt.Errorf("%s requires -db-driver mysql", action)
	}
	if db.migrationProject == "" || strings.TrimSpace(db.migrationProject) != db.migrationProject {
		return fmt.Errorf("%s requires one exact project ID via -db-project", action)
	}
	return nil
}

func (db executionDatabase) writeMySQLMigrationReport(ctx context.Context, action string, out io.Writer) error {
	if err := db.validateMySQLMigrationProject(action); err != nil {
		return err
	}
	connection, err := executionstorage.ConnectMySQL(ctx, db.mysql, false)
	if err != nil {
		return err
	}
	defer connection.Close()
	var report any
	if action == dispatchMigrationAuditAction {
		report, err = executionstorage.AuditMySQLDispatchMigration(ctx, connection, db.migrationProject)
	} else {
		report, err = executionstorage.CollectMySQLMigrationSourceEvidence(ctx, connection, db.migrationProject)
	}
	if err != nil {
		return err
	}
	return writeExecutionMigrationReport(out, "MySQL "+action, report)
}

func writeExecutionMigrationReport(out io.Writer, label string, report any) error {
	body, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("encode %s: %w", label, err)
	}
	body = append(body, '\n')
	written, err := out.Write(body)
	if err == nil && written != len(body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("write %s: %w", label, err)
	}
	return nil
}
