// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	executionmongo "agentflow/internal/runstore/mongodb"
)

const (
	migrationMongoProvisionInsight       = "migration-mongodb-provision-insight-source"
	migrationMongoVerifyInsightProvision = "migration-mongodb-verify-insight-source-provision"
	mongoInsightProvisionURIEnv          = "MANTIS_EXECUTION_MONGODB_INSIGHT_PROVISION_URI"
	mongoInsightProvisionApprovalFlag    = "db-mongodb-insight-provision-approval"
	mongoInsightProvisionApprovalSHAFlag = "db-mongodb-insight-provision-approval-sha256"
	mongoInsightProvisionHandoffFlag     = "db-mongodb-insight-provision-handoff"
	mongoInsightProvisionHandoffSHAFlag  = "db-mongodb-insight-provision-handoff-sha256"
)

type mysqlMongoInsightProvisionFlags struct {
	approval, approvalSHA string
	handoff, handoffSHA   string
}

func isMySQLMongoInsightProvisionAction(action string) bool {
	return action == migrationMongoProvisionInsight || action == migrationMongoVerifyInsightProvision
}

func validateMySQLMongoInsightProvisionFlags(fs *flag.FlagSet) error {
	for _, required := range []string{mongoInsightProvisionApprovalFlag, mongoInsightProvisionApprovalSHAFlag,
		mongoInsightProvisionHandoffFlag, mongoInsightProvisionHandoffSHAFlag, mongoHandoffInsightFileFlag, mongoHandoffInsightSHAFlag} {
		if fs.Lookup(required).Value.String() == "" {
			return fmt.Errorf("Insight provisioning requires -%s", required)
		}
	}
	return nil
}

func (db executionDatabase) writeMySQLMongoInsightProvision(ctx context.Context, action string, out io.Writer) error {
	settings := db.mongoOfflineMigration
	if settings.insightProvision.handoff == "" || settings.insightProvision.approval == "" || settings.handoffInsightFile == "" {
		return errors.New("Insight provisioning requires the exact handoff, coverage and owner approval files with their approved digests")
	}
	intent, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	proof := settings.insightProvision
	handoff, err := readExactInsightProvisionArtifact[executionmongo.MySQLMongoHandoffReceipt](proof.handoff, proof.handoffSHA, "independent handoff")
	if err != nil {
		return err
	}
	if handoff.Intent != intent {
		return errors.New("Insight provisioning handoff receipt differs from its exact command scope")
	}
	coverage, err := readInsightReportPreflight(settings.handoffInsightFile, intent.FrozenInsightSHA256)
	if err != nil {
		return err
	}
	approval, err := readExactInsightProvisionArtifact[executionmongo.MySQLMongoInsightSourceApproval](proof.approval, proof.approvalSHA, "owner approval")
	if err != nil {
		return err
	}
	request := executionmongo.MySQLMongoInsightProvisionIntent{
		Handoff: handoff, HandoffSHA256: proof.handoffSHA, Coverage: coverage,
		Approval: approval, ApprovalSHA256: proof.approvalSHA,
	}
	if err := request.Validate(); err != nil {
		return err
	}
	operation, setting := executionmongo.ProvisionMySQLMongoInsightSource, mongoInsightProvisionURIEnv
	if action == migrationMongoVerifyInsightProvision {
		operation, setting = executionmongo.VerifyMySQLMongoInsightProvision, mongoMigrationReaderEnv
	}
	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(setting)), setting, action, "mantis-execution-mongodb-insight-provision")
	if err != nil {
		return err
	}
	defer closeTarget()
	receipt, err := operation(ctx, target, request, openMySQLMongoExportSource)
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func readExactInsightProvisionArtifact[T any](path, approvedSHA, label string) (T, error) {
	var zero T
	if path == "" || len(approvedSHA) != 64 {
		return zero, fmt.Errorf("Insight provisioning requires the %s file and approved SHA-256", label)
	}
	file, err := os.Open(path)
	if err != nil {
		return zero, fmt.Errorf("could not open the Insight provisioning %s file", label)
	}
	defer file.Close()
	const maxSize = 64 << 10
	body, err := io.ReadAll(io.LimitReader(file, maxSize+1))
	digest := sha256.Sum256(body)
	if err != nil || len(body) > maxSize || hex.EncodeToString(digest[:]) != approvedSHA {
		return zero, fmt.Errorf("Insight provisioning %s differs from the approved SHA-256", label)
	}
	var document T
	if err := json.Unmarshal(body, &document); err != nil {
		return zero, fmt.Errorf("Insight provisioning %s is malformed", label)
	}
	exact, err := json.Marshal(document)
	if err != nil || !bytes.Equal(body, append(exact, '\n')) {
		return zero, fmt.Errorf("Insight provisioning %s must be the exact approved JSON line", label)
	}
	return document, nil
}
