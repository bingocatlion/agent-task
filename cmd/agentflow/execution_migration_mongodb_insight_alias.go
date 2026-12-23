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
	"io"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	executionmongo "agentflow/internal/runstore/mongodb"
)

const (
	mongoInsightAliasProposalFlag    = "db-mongodb-insight-alias-proposal"
	mongoInsightAliasEvidenceFlag    = "db-mongodb-insight-alias-evidence"
	mongoInsightAliasEvidenceSHAFlag = "db-mongodb-insight-alias-evidence-sha256"
	mongoInsightReconcileFlag        = "db-mongodb-insight-reconcile"
	mongoInsightReconcileProofFlag   = "db-mongodb-insight-reconcile-proof"
	mongoInsightAliasApprovalFlag    = "db-mongodb-insight-alias-approval"
	mongoInsightAliasApprovalSHAFlag = "db-mongodb-insight-alias-approval-sha256"

	migrationMongoApproveInsightAliases      = "migration-mongodb-approve-insight-alias"
	migrationMongoVerifyInsightAliasApproval = "migration-mongodb-verify-insight-alias-approval"
)

type mysqlMongoInsightAliasFlags struct {
	proposal, evidence, evidenceSHA string
	reconcile, qualify              bool
	approval, approvalSHA           string
}

func validateMySQLMongoInsightAliasFlags(fs *flag.FlagSet) error {
	for _, name := range []string{mongoInsightAliasProposalFlag, mongoInsightAliasEvidenceFlag, mongoInsightAliasEvidenceSHAFlag, mongoHandoffInsightSHAFlag} {
		if strings.TrimSpace(fs.Lookup(name).Value.String()) == "" {
			return errors.New("Insight alias verification requires the proposal, evidence, approved evidence SHA-256 and approved frozen Insight SHA-256")
		}
	}
	if fs.Lookup(mongoInsightReconcileProofFlag).Value.String() == "true" && fs.Lookup(mongoInsightReconcileFlag).Value.String() != "true" {
		return errors.New("Insight alias proof requires the reconciliation option")
	}
	return nil
}

func isMySQLMongoInsightAliasApprovalAction(action string) bool {
	return action == migrationMongoApproveInsightAliases || action == migrationMongoVerifyInsightAliasApproval
}

func validateMySQLMongoInsightAliasApprovalFlags(fs *flag.FlagSet) error {
	if err := validateMySQLMongoInsightAliasFlags(fs); err != nil {
		return err
	}
	for _, name := range []string{mongoInsightAliasApprovalFlag, mongoInsightAliasApprovalSHAFlag} {
		if strings.TrimSpace(fs.Lookup(name).Value.String()) == "" {
			return errors.New("Insight alias approval requires the detached owner approval file and its approved SHA-256")
		}
	}
	return nil
}

func (settings mysqlMongoInsightAliasFlags) request() (executionmongo.MySQLMongoInsightAliasRequest, error) {
	var zero executionmongo.MySQLMongoInsightAliasRequest
	proposalData, err := readInsightAliasFile(settings.proposal, 64<<10)
	if err != nil {
		return zero, errors.New("could not read the bounded Insight alias proposal")
	}
	proposal, err := parseInsightAliasProposal(proposalData)
	if err != nil {
		return zero, err
	}
	body, err := readInsightAliasFile(settings.evidence, 32<<20)
	if err != nil || insightAliasFileSHA(body) != settings.evidenceSHA {
		return zero, errors.New("Insight alias evidence differs from its independently approved SHA-256")
	}
	var evidence executionmongo.MySQLMongoInsightAliasEvidence
	if err := json.Unmarshal(body, &evidence); err != nil {
		return zero, errors.New("Insight alias evidence is malformed")
	}
	exact, err := json.Marshal(evidence)
	if err != nil || !bytes.Equal(body, append(exact, '\n')) {
		return zero, errors.New("Insight alias evidence must be the exact approved JSON line")
	}
	return executionmongo.MySQLMongoInsightAliasRequest{Proposal: proposal, ProposalSHA256: insightAliasFileSHA(proposalData),
		Evidence: evidence, EvidenceSHA256: settings.evidenceSHA}, nil
}

func (db executionDatabase) writeMySQLMongoInsightAlias(ctx context.Context,
	intent executionmongo.MySQLMongoHandoffIntent, out io.Writer,
) error {
	settings := db.mongoOfflineMigration.insightAlias
	req, err := settings.request()
	if err != nil {
		return err
	}
	const action = migrationMongoHandoffVerify
	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationReaderEnv)),
		mongoMigrationReaderEnv, action, "mantis-execution-mongodb-insight-alias")
	if err != nil {
		return err
	}
	defer closeTarget()
	if settings.qualify {
		qualification, err := executionmongo.QualifyMySQLMongoInsightAlias(ctx, target, intent, req)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, qualification)
	}
	verify := executionmongo.VerifyMySQLMongoInsightAliases
	if settings.reconcile {
		verify = executionmongo.ReconcileMySQLMongoInsight
	}
	receipt, err := verify(ctx, target, intent, req.Proposal, req.ProposalSHA256, req.Evidence, req.EvidenceSHA256)
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) writeMySQLMongoInsightAliasApproval(ctx context.Context, action string, out io.Writer) error {
	intent, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	settings := db.mongoOfflineMigration.insightAlias
	req, err := settings.request()
	if err != nil {
		return err
	}
	body, err := readInsightAliasFile(settings.approval, 256<<10)
	if err != nil || insightAliasFileSHA(body) != settings.approvalSHA {
		return errors.New("Insight alias owner approval differs from its independently approved SHA-256")
	}
	var approval executionmongo.MySQLMongoInsightAliasOwnerApproval
	if json.Unmarshal(body, &approval) != nil {
		return errors.New("Insight alias owner approval is malformed")
	}
	exact, err := json.Marshal(approval)
	if err != nil || !bytes.Equal(body, append(exact, '\n')) {
		return errors.New("Insight alias owner approval must be the exact approved JSON line")
	}
	operation, setting := executionmongo.VerifyMySQLMongoInsightAliasApproval, mongoMigrationReaderEnv
	if action == migrationMongoApproveInsightAliases {
		operation, setting = executionmongo.ApproveMySQLMongoInsightAlias, mongoMigrationHandoffEnv
	}
	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(setting)), setting, action, "mantis-execution-mongodb-insight-alias-approval")
	if err != nil {
		return err
	}
	defer closeTarget()
	receipt, err := operation(ctx, target, intent, req, approval, settings.approvalSHA, openMySQLMongoExportSource)
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func readInsightAliasFile(path string, limit int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	body, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(body)) > limit || !utf8.Valid(body) {
		return nil, errors.New("invalid bounded Insight alias file")
	}
	return body, nil
}

func insightAliasFileSHA(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func parseInsightAliasProposal(body []byte) (executionmongo.MySQLMongoInsightAliasProposal, error) {
	var proposal executionmongo.MySQLMongoInsightAliasProposal
	invalid := errors.New("Insight alias proposal requires exact version 1 fields and 1 to 100 exact source pairs")
	root, ok := insightAliasObject(body, []string{"version", "projectId", "handoffSha256", "pairs"})
	var pairs []json.RawMessage
	if !ok || json.Unmarshal(root["version"], &proposal.Version) != nil || proposal.Version != 1 ||
		json.Unmarshal(root["projectId"], &proposal.ProjectID) != nil || proposal.ProjectID == "" ||
		json.Unmarshal(root["handoffSha256"], &proposal.HandoffSHA256) != nil || proposal.HandoffSHA256 == "" ||
		json.Unmarshal(root["pairs"], &pairs) != nil || len(pairs) < 1 || len(pairs) > 100 {
		return proposal, invalid
	}
	proposal.Pairs = make([]executionmongo.MySQLMongoInsightAliasPair, len(pairs))
	for i, body := range pairs {
		keys, ok := insightAliasObject(body, []string{"archivedSourceId", "liveSourceId"})
		pair := &proposal.Pairs[i]
		if !ok || json.Unmarshal(keys["archivedSourceId"], &pair.ArchivedSourceID) != nil || pair.ArchivedSourceID == "" ||
			json.Unmarshal(keys["liveSourceId"], &pair.LiveSourceID) != nil || pair.LiveSourceID == "" {
			return proposal, invalid
		}
	}
	return proposal, nil
}

func insightAliasObject(body []byte, names []string) (map[string]json.RawMessage, bool) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage, len(names))
	for decoder.More() {
		token, err := decoder.Token()
		name, ok := token.(string)
		if err != nil || !ok || !slices.Contains(names, name) || fields[name] != nil {
			return nil, false
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		fields[name] = value
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') || len(fields) != len(names) {
		return nil, false
	}
	_, err := decoder.Token()
	return fields, err == io.EOF
}
