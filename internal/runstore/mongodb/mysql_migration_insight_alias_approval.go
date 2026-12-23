// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"time"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	mysqlMongoInsightAliasApprovalID   = "insight-alias-approval"
	mysqlMongoInsightAliasApprovalKind = "mysql-mongodb-insight-alias-approval"
)

type MySQLMongoInsightAliasOwnerApproval struct {
	Kind                string                              `json:"kind"`
	Version             int                                 `json:"version"`
	OwnerUserID         int64                               `json:"ownerUserId"`
	Handoff             MySQLMongoHandoffReceipt            `json:"handoff"`
	HandoffSHA256       string                              `json:"handoffSha256"`
	Qualification       MySQLMongoInsightAliasQualification `json:"qualification"`
	QualificationSHA256 string                              `json:"qualificationSha256"`
}

type MySQLMongoInsightAliasApprovalReceipt struct {
	Kind                  string                       `json:"kind" bson:"kind"`
	Version               int                          `json:"version" bson:"version"`
	Status                string                       `json:"status" bson:"status"`
	Intent                MySQLMongoHandoffIntent      `json:"intent" bson:"intent"`
	OwnerUserID           int64                        `json:"ownerUserId" bson:"owner_user_id"`
	HandoffSHA256         string                       `json:"handoffSha256" bson:"handoff_sha256"`
	ProposalSHA256        string                       `json:"proposalSha256" bson:"proposal_sha256"`
	EvidenceSHA256        string                       `json:"evidenceSha256" bson:"evidence_sha256"`
	QualificationSHA256   string                       `json:"qualificationSha256" bson:"qualification_sha256"`
	NativeSnapshotSHA256  string                       `json:"nativeSnapshotSha256" bson:"native_snapshot_sha256"`
	ApprovalSHA256        string                       `json:"approvalSha256" bson:"approval_sha256"`
	Pairs                 []MySQLMongoInsightAliasPair `json:"pairs" bson:"pairs"`
	ApprovedAt            time.Time                    `json:"approvedAt" bson:"approved_at"`
	TargetWriteAuthorized bool                         `json:"targetWriteAuthorized" bson:"target_write_authorized"`
}

type mysqlMongoInsightAliasApprovalRecord struct {
	ID                                    string `bson:"_id"`
	MySQLMongoInsightAliasApprovalReceipt `bson:",inline"`
}

func decodeMySQLMongoInsightAliasApprovalRecord(raw bson.Raw) (mysqlMongoInsightAliasApprovalRecord, error) {
	var record mysqlMongoInsightAliasApprovalRecord
	bad := errors.New("MongoDB migration journal has invalid Insight alias approval metadata")
	if err := bson.Unmarshal(raw, &record); err != nil {
		return record, bad
	}
	exact, err := bson.Marshal(record)
	if err != nil || !bytes.Equal(raw, exact) || record.ID != mysqlMongoInsightAliasApprovalID ||
		record.Kind != mysqlMongoInsightAliasApprovalKind || record.Version != 1 || record.Status != "approved" ||
		record.TargetWriteAuthorized || record.OwnerUserID <= 0 || record.ApprovedAt.IsZero() ||
		record.Intent.Validate() != nil || record.Intent.FrozenInsightSHA256 == "" ||
		len(record.Pairs) < 1 || len(record.Pairs) > mysqlMongoInsightProvisionLimit {
		return record, bad
	}
	for _, digest := range []string{record.HandoffSHA256, record.ProposalSHA256, record.EvidenceSHA256,
		record.QualificationSHA256, record.NativeSnapshotSHA256, record.ApprovalSHA256} {
		if !mongoMigrationSHA(digest) {
			return record, bad
		}
	}
	oldSources, liveSources := make(map[string]bool, len(record.Pairs)), make(map[string]bool, len(record.Pairs))
	for _, pair := range record.Pairs {
		if !preciseInsightProvisionID(pair.ArchivedSourceID) || oldSources[pair.ArchivedSourceID] || liveSources[pair.LiveSourceID] ||
			pair.LiveSourceID != MySQLMongoInsightTargetSourceID(record.HandoffSHA256, record.Intent.Stage.ProjectID, pair.ArchivedSourceID) {
			return record, bad
		}
		oldSources[pair.ArchivedSourceID], liveSources[pair.LiveSourceID] = true, true
	}
	for source := range liveSources {
		if oldSources[source] {
			return record, bad
		}
	}
	return record, nil
}

func verifyMySQLMongoInsightAliasApprovalJournalScope(ctx context.Context, journal *mongo.Collection,
	stage MySQLMongoProjectReceipt, approval MySQLMongoInsightAliasApprovalReceipt,
) error {
	handoff, err := readMySQLMongoHandoff(ctx, journal)
	if err != nil || handoff.Kind == "" || handoff.State != "authorized" || !handoff.RuntimeWriterAuthorized ||
		handoff.Intent != approval.Intent || approval.Intent.Stage != stage.MySQLMongoProjectMigration ||
		approval.ApprovedAt.Before(handoff.DecidedAt) || !matchesInsightAliasArtifact(stage, approval.Intent.VerifiedStageSHA256) ||
		!matchesInsightAliasArtifact(handoff, approval.HandoffSHA256) {
		return errors.New("MongoDB migration journal Insight alias approval differs from its handoff or frozen stage")
	}
	return nil
}

func ApproveMySQLMongoInsightAlias(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, approval MySQLMongoInsightAliasOwnerApproval, approvalSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoInsightAliasApprovalReceipt, error) {
	return runMySQLMongoInsightAliasApproval(ctx, db, intent, req, approval, approvalSHA, openSource, true)
}

func VerifyMySQLMongoInsightAliasApproval(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, approval MySQLMongoInsightAliasOwnerApproval, approvalSHA string,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoInsightAliasApprovalReceipt, error) {
	return runMySQLMongoInsightAliasApproval(ctx, db, intent, req, approval, approvalSHA, openSource, false)
}

func validateMySQLMongoInsightAliasOwnerApproval(intent MySQLMongoHandoffIntent, req MySQLMongoInsightAliasRequest,
	approval MySQLMongoInsightAliasOwnerApproval, approvalSHA string,
) error {
	qualification := approval.Qualification
	candidate := qualification.Reconciliation
	if approval.Kind != "mysql-mongodb-insight-alias-owner-approval" || approval.Version != 1 || approval.OwnerUserID <= 0 ||
		approval.Handoff.Kind != mysqlMongoHandoffKind || approval.Handoff.Version != 1 || approval.Handoff.Scope != mysqlMongoHandoffScope ||
		approval.Handoff.State != "authorized" || !approval.Handoff.RuntimeWriterAuthorized || approval.Handoff.Intent != intent ||
		approval.Handoff.DecidedAt.IsZero() || approval.HandoffSHA256 != req.Proposal.HandoffSHA256 ||
		qualification.Kind != mysqlMongoInsightQualificationKind || qualification.Version != 1 || qualification.Stage != intent.Stage ||
		qualification.VerifiedStageSHA256 != intent.VerifiedStageSHA256 || !mongoMigrationSHA(qualification.NativeSnapshotSHA256) ||
		candidate.Kind != "mysql-mongodb-insight-alias-candidate" || candidate.Version != 1 || candidate.Status != "candidate" ||
		candidate.TargetWriteAuthorized || candidate.Reconciled == nil || candidate.ProjectID != intent.Stage.ProjectID ||
		candidate.HandoffSHA256 != approval.HandoffSHA256 || candidate.ProposalSHA256 != req.ProposalSHA256 ||
		candidate.EvidenceSHA256 != req.EvidenceSHA256 || len(candidate.Mappings) != len(req.Proposal.Pairs) {
		return errors.New("Insight alias approval requires the exact detached handoff, stage and independent qualification")
	}
	for i, pair := range req.Proposal.Pairs {
		if candidate.Mappings[i].MySQLMongoInsightAliasPair != pair || candidate.Mappings[i].OverlapCount < 0 {
			return errors.New("Insight alias approval differs from the qualified source mapping")
		}
	}
	if !matchesInsightAliasArtifact(approval.Handoff, approval.HandoffSHA256) ||
		!matchesInsightAliasArtifact(qualification, approval.QualificationSHA256) ||
		!matchesInsightAliasArtifact(approval, approvalSHA) {
		return errors.New("Insight alias approval differs from its exact approved artifact SHA-256")
	}
	return nil
}

func matchesInsightAliasArtifact(value any, expected string) bool {
	digest, err := hashMySQLMongoReport(value)
	return err == nil && mongoMigrationSHA(expected) && digest == expected
}

func runMySQLMongoInsightAliasApproval(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, approval MySQLMongoInsightAliasOwnerApproval, approvalSHA string,
	openSource func(context.Context) (*sql.DB, error), write bool,
) (MySQLMongoInsightAliasApprovalReceipt, error) {
	var zero MySQLMongoInsightAliasApprovalReceipt
	proofs, err := validateInsightAliasRequest(intent, req)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLMongoInsightAliasOwnerApproval(intent, req, approval, approvalSHA); err != nil {
		return zero, err
	}
	if openSource == nil {
		return zero, errors.New("Insight alias approval requires the original frozen MySQL reader")
	}
	candidate := intent.Candidate
	account := candidate.Reader
	if write {
		account = candidate.Stager
	}
	insertAllowed := false
	allowed := func(resource bson.Raw, action string) bool {
		if allowedMySQLMongoPrivilege(candidate, resource, action, false) {
			return true
		}
		if write && allowedMySQLMongoHandoffPrivilege(candidate, resource, action) {
			insertAllowed = true
			return true
		}
		return false
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, account, allowed)
	if err != nil {
		return zero, err
	}
	if write && !insertAllowed {
		return zero, errors.New("Insight alias approver lacks its exact journal insert privilege")
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("Insight alias approval requires the original frozen MySQL reader")
	}
	defer source.Close()
	readHistory := func(ctx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
		stage, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (mysqlMongoVerifiedStage, error) {
			if err := rejectInsightAliasApprovalReverse(tx, target.execution); err != nil {
				return mysqlMongoVerifiedStage{}, err
			}
			handoff, stage, err := readExactMySQLMongoHandoffWithStage(tx, target, intent, "authorized")
			if err == nil && !matchesInsightAliasArtifact(handoff, approval.HandoffSHA256) {
				err = errors.New("Insight alias approval differs from the current authorized handoff")
			}
			return stage, err
		})
		return stage.frozenSourceHistory(), err
	}
	binding := executionstorage.MySQLMongoHandoffSource{ProjectID: intent.Stage.ProjectID, BatchID: intent.Stage.BatchID,
		IdentitySHA256: intent.Stage.SourceIdentitySHA256, ExportSHA256: intent.Stage.SourceSHA256, CandidateSHA256: candidate.IdentitySHA256}
	var receipt MySQLMongoInsightAliasApprovalReceipt
	err = executionstorage.WithMySQLMongoInsightAliasApprovalSource(ctx, source, binding, readHistory, req.Evidence.Coverage.Coverage,
		func(original executionstorage.MySQLMongoProjectSnapshot, _ []executionstorage.MySQLMongoFrozenInsightSource, checkSource func(context.Context) error) error {
			if original.Project.ID != req.Proposal.ProjectID || original.Project.Archived ||
				original.Project.OwnerUserID == nil || *original.Project.OwnerUserID != approval.OwnerUserID ||
				original.OriginalDeliverySHA != approval.Handoff.OriginalDeliverySHA256 {
				return errors.New("frozen Insight alias project or handoff differs from the approved owner and original source")
			}
			collections, err := insightAliasCollectionIdentities(ctx, target.execution)
			if err != nil {
				return err
			}
			journal := true
			concern := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
			receipt, err = transactionWithWriteConcern(ctx, target.execution.Client(), concern,
				func(tx context.Context) (MySQLMongoInsightAliasApprovalReceipt, error) {
					if err := rejectInsightAliasApprovalReverse(tx, target.execution); err != nil {
						return zero, err
					}
					read, err := observeMySQLMongoInsightAlias(tx, target, intent, req, proofs, true, &collections)
					if err != nil {
						return zero, err
					}
					if !matchesInsightAliasArtifact(read.handoff, approval.HandoffSHA256) ||
						!matchesInsightAliasArtifact(read.qualification(intent), approval.QualificationSHA256) {
						return zero, errors.New("current Insight reconciliation differs from its independently approved qualification")
					}
					if err := checkMySQLMongoInsightOwner(tx, target.execution, req.Proposal.ProjectID, approval.OwnerUserID); err != nil {
						return zero, err
					}
					if err := checkInsightAliasBoundary(ctx, target, intent, collections, read.leases); err != nil {
						return zero, err
					}
					insertAllowed = false
					if err := checkMySQLMongoAccount(ctx, target.execution, account, allowed); err != nil {
						return zero, err
					}
					if write && !insertAllowed {
						return zero, errors.New("Insight alias approver lacks its exact journal insert privilege")
					}
					if err := checkSource(tx); err != nil {
						return zero, err
					}
					return resolveMySQLMongoInsightAliasApproval(tx, target.journal, intent, req, approval, approvalSHA, checkSource, write)
				})
			return err
		})
	if err != nil {
		return zero, err
	}
	return receipt, nil
}

func rejectInsightAliasApprovalReverse(ctx context.Context, db *mongo.Database) error {
	if err := rejectMySQLMongoReverseFence(ctx, db); err != nil {
		return err
	}
	_, bound, err := readMySQLMongoReverseTargetBinding(ctx, db)
	if err != nil || bound {
		return errors.New("Insight alias approval is closed by an existing or invalid reverse target binding")
	}
	return nil
}

func resolveMySQLMongoInsightAliasApproval(ctx context.Context, journal *mongo.Collection, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, approval MySQLMongoInsightAliasOwnerApproval, approvalSHA string,
	checkSource func(context.Context) error, write bool,
) (MySQLMongoInsightAliasApprovalReceipt, error) {
	var zero MySQLMongoInsightAliasApprovalReceipt
	raw, err := journal.FindOne(ctx, idFilter(mysqlMongoInsightAliasApprovalID)).Raw()
	want := MySQLMongoInsightAliasApprovalReceipt{Kind: mysqlMongoInsightAliasApprovalKind, Version: 1, Status: "approved", Intent: intent,
		OwnerUserID: approval.OwnerUserID, HandoffSHA256: approval.HandoffSHA256, ProposalSHA256: req.ProposalSHA256,
		EvidenceSHA256: req.EvidenceSHA256, QualificationSHA256: approval.QualificationSHA256, NativeSnapshotSHA256: approval.Qualification.NativeSnapshotSHA256,
		ApprovalSHA256: approvalSHA, Pairs: req.Proposal.Pairs}
	if err == nil {
		existing, err := decodeMySQLMongoInsightAliasApprovalRecord(raw)
		if err != nil {
			return zero, err
		}
		want.ApprovedAt = existing.ApprovedAt
		digest, err := hashMySQLMongoReport(existing.MySQLMongoInsightAliasApprovalReceipt)
		if err != nil || existing.ApprovedAt.IsZero() || existing.ApprovedAt.Before(approval.Handoff.DecidedAt) ||
			!matchesInsightAliasArtifact(want, digest) {
			return zero, errors.New("candidate already has a different or invalid Insight alias approval")
		}
		return want, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return zero, err
	}
	if !write {
		return zero, errors.New("Insight alias approval was not committed")
	}
	want.ApprovedAt = time.Now().UTC().Truncate(time.Millisecond)
	if want.ApprovedAt.Before(approval.Handoff.DecidedAt) {
		return zero, errors.New("Insight alias approval clock predates the authorized handoff")
	}
	if _, err := journal.InsertOne(ctx, mysqlMongoInsightAliasApprovalRecord{
		ID: mysqlMongoInsightAliasApprovalID, MySQLMongoInsightAliasApprovalReceipt: want,
	}); err != nil {
		return zero, classifyMySQLMongoWrite(err)
	}
	return want, checkSource(ctx)
}
