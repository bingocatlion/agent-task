// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	mysqlMongoInsightApprovalKind   = "mysql-mongodb-insight-source-approval"
	mysqlMongoInsightProvisionKind  = "mysql-mongodb-insight-source-provision"
	mysqlMongoInsightProvisionLimit = 100
)

// MySQLMongoInsightSourceApproval is the exact out-of-band owner approval for
// one original-to-target identity and a newly supplied credential digest.
type MySQLMongoInsightSourceApproval struct {
	Kind                   string    `json:"kind"`
	Version                int       `json:"version"`
	ProjectID              string    `json:"projectId"`
	OwnerUserID            int64     `json:"ownerUserId"`
	HandoffSHA256          string    `json:"handoffSha256"`
	FrozenInsightSHA256    string    `json:"frozenInsightSha256"`
	ArchivedSourceID       string    `json:"archivedSourceId"`
	TargetSourceID         string    `json:"targetSourceId"`
	Name                   string    `json:"name"`
	ExpiresAt              time.Time `json:"expiresAt"`
	TargetCredentialSHA256 string    `json:"targetCredentialSha256"`
}

type MySQLMongoInsightProvisionIntent struct {
	Handoff        MySQLMongoHandoffReceipt
	HandoffSHA256  string
	Coverage       MySQLMongoFrozenInsightVerification
	Approval       MySQLMongoInsightSourceApproval
	ApprovalSHA256 string
}

// MySQLMongoInsightProvisionReceipt deliberately excludes credential material.
type MySQLMongoInsightProvisionReceipt struct {
	Kind                string    `json:"kind"`
	Version             int       `json:"version"`
	ProjectID           string    `json:"projectId"`
	ArchivedSourceID    string    `json:"archivedSourceId"`
	TargetSourceID      string    `json:"targetSourceId"`
	HandoffSHA256       string    `json:"handoffSha256"`
	FrozenInsightSHA256 string    `json:"frozenInsightSha256"`
	ApprovalSHA256      string    `json:"approvalSha256"`
	CreatedAt           time.Time `json:"createdAt"`
	ExpiresAt           time.Time `json:"expiresAt"`
}

type mysqlMongoInsightSourceProof struct {
	Version             int    `bson:"version"`
	HandoffSHA256       string `bson:"handoff_sha256"`
	FrozenInsightSHA256 string `bson:"frozen_insight_sha256"`
	ApprovalSHA256      string `bson:"approval_sha256"`
	ArchivedSourceID    string `bson:"archived_source_id"`
}

// MySQLMongoInsightTargetSourceID derives one native key per authenticated
// handoff and archived source. Native uniqueness serializes concurrent inserts
// without writing an extra record to the migration journal.
func MySQLMongoInsightTargetSourceID(handoffSHA, projectID, archivedSourceID string) string {
	return "src-" + digestBytes([]byte("mantis-mysql-mongodb-insight-source-v1\x00" + handoffSHA + "\x00" + projectID + "\x00" + archivedSourceID))[:48]
}

func preciseInsightProvisionID(value string) bool {
	return validFrozenInsightIdentity(value) && strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}

func (i MySQLMongoInsightProvisionIntent) Validate() error {
	approved := i.Approval
	handoff := i.Handoff
	if err := handoff.Intent.Validate(); err != nil {
		return err
	}
	if handoff.Kind != mysqlMongoHandoffKind || handoff.Version != 1 || handoff.Scope != mysqlMongoHandoffScope ||
		handoff.State != "authorized" || !handoff.RuntimeWriterAuthorized || handoff.DecidedAt.IsZero() ||
		handoff.Intent.FrozenInsightSHA256 == "" {
		return errors.New("Insight provisioning requires the independently verified authorized Insight handoff")
	}
	digest, err := hashMySQLMongoReport(handoff)
	if err != nil || digest != i.HandoffSHA256 {
		return errors.New("Insight provisioning handoff differs from its independently verified receipt SHA-256")
	}
	if err := validateMySQLMongoHandoffInsightApproval(handoff.Intent, &i.Coverage); err != nil {
		return err
	}
	digest, err = hashMySQLMongoReport(approved)
	if err != nil || digest != i.ApprovalSHA256 {
		return errors.New("Insight provisioning mapping differs from its exact owner-approved SHA-256")
	}
	if approved.Kind != mysqlMongoInsightApprovalKind || approved.Version != 1 ||
		approved.ProjectID != handoff.Intent.Stage.ProjectID || !preciseInsightProvisionID(approved.ProjectID) || approved.OwnerUserID <= 0 ||
		approved.HandoffSHA256 != i.HandoffSHA256 || approved.FrozenInsightSHA256 != handoff.Intent.FrozenInsightSHA256 ||
		!preciseInsightProvisionID(approved.ArchivedSourceID) ||
		approved.TargetSourceID != MySQLMongoInsightTargetSourceID(i.HandoffSHA256, approved.ProjectID, approved.ArchivedSourceID) ||
		approved.TargetSourceID == approved.ArchivedSourceID ||
		!preciseInsightProvisionID(approved.Name) || !mongoMigrationSHA(approved.TargetCredentialSHA256) ||
		approved.ExpiresAt.IsZero() || !time.Unix(0, approved.ExpiresAt.UnixNano()).Equal(approved.ExpiresAt) {
		return errors.New("Insight provisioning requires the exact approved project, original source, target identity, owner and credential digest")
	}
	return nil
}

// ProvisionMySQLMongoInsightSource creates one native source and its proof
// atomically, or returns the byte-stable receipt for the same approved source.
func ProvisionMySQLMongoInsightSource(ctx context.Context, db *mongo.Database, intent MySQLMongoInsightProvisionIntent,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoInsightProvisionReceipt, error) {
	return runMySQLMongoInsightProvision(ctx, db, intent, openSource, true)
}

// VerifyMySQLMongoInsightProvision reads the same receipt via the separately
// authenticated independent verifier. It requires an already committed source.
func VerifyMySQLMongoInsightProvision(ctx context.Context, db *mongo.Database, intent MySQLMongoInsightProvisionIntent,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoInsightProvisionReceipt, error) {
	return runMySQLMongoInsightProvision(ctx, db, intent, openSource, false)
}

func runMySQLMongoInsightProvision(ctx context.Context, db *mongo.Database, intent MySQLMongoInsightProvisionIntent,
	openSource func(context.Context) (*sql.DB, error), write bool,
) (MySQLMongoInsightProvisionReceipt, error) {
	var zero MySQLMongoInsightProvisionReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if openSource == nil {
		return zero, errors.New("Insight provisioning requires the original frozen MySQL reader")
	}
	handoff := intent.Handoff.Intent
	candidate := handoff.Candidate
	account := candidate.Reader
	if write {
		account = handoff.RuntimeAccount
	}
	hasSourceInsert := false
	allowed := func(resource bson.Raw, action string) bool {
		if allowedMySQLMongoPrivilege(candidate, resource, action, false) {
			return true
		}
		db, _ := resource.Lookup("db").StringValueOK()
		collection, _ := resource.Lookup("collection").StringValueOK()
		if write && db == candidate.Database && collection == insightSources && action == "insert" {
			hasSourceInsert = true
			return true
		}
		return false
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, account, allowed)
	if err != nil {
		return zero, err
	}
	if write && !hasSourceInsert {
		return zero, errors.New("Insight provisioner lacks its exact native source insert privilege")
	}
	if err := checkMySQLMongoDecisionIsolation(ctx, target.execution, intent.Handoff, write); err != nil {
		return zero, err
	}
	for _, name := range []string{insightSources, insightExecutions} {
		if _, err := mysqlMongoCollectionUUID(ctx, target.execution, name); err != nil {
			return zero, errors.New("Insight provisioning requires the audited native Insight collections")
		}
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("Insight provisioning could not connect to the original frozen MySQL reader")
	}
	defer source.Close()

	readHandoff := func(tx context.Context) (mysqlMongoVerifiedStage, error) {
		if err := checkMySQLMongoRuntimeStopped(tx, target.execution); err != nil {
			return mysqlMongoVerifiedStage{}, err
		}
		if err := rejectMySQLMongoReverseFence(tx, target.execution); err != nil {
			return mysqlMongoVerifiedStage{}, err
		}
		receipt, stage, err := readExactMySQLMongoHandoffWithStage(tx, target, handoff, "authorized")
		if err != nil {
			return mysqlMongoVerifiedStage{}, err
		}
		digest, err := hashMySQLMongoReport(receipt)
		if err != nil || digest != intent.HandoffSHA256 {
			return mysqlMongoVerifiedStage{}, errors.New("Insight provisioning differs from the independently verified candidate handoff")
		}
		return stage, nil
	}
	readHistory := func(ctx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
		stage, err := transaction(ctx, target.execution.Client(), readHandoff)
		return stage.frozenSourceHistory(), err
	}
	binding := executionstorage.MySQLMongoHandoffSource{
		ProjectID: handoff.Stage.ProjectID, BatchID: handoff.Stage.BatchID, IdentitySHA256: handoff.Stage.SourceIdentitySHA256,
		ExportSHA256: handoff.Stage.SourceSHA256, CandidateSHA256: handoff.Stage.TargetIdentitySHA256,
	}
	var receipt MySQLMongoInsightProvisionReceipt
	err = executionstorage.WithMySQLMongoInsightProvisionSource(ctx, source, binding, readHistory, intent.Coverage.Coverage,
		intent.Approval.TargetCredentialSHA256, func(snapshot executionstorage.MySQLMongoProjectSnapshot,
			roster []executionstorage.MySQLMongoFrozenInsightSource, checkFence func(context.Context) error,
		) error {
			if snapshot.Project.ID != intent.Approval.ProjectID || snapshot.Project.Archived ||
				snapshot.Project.OwnerUserID == nil || *snapshot.Project.OwnerUserID != intent.Approval.OwnerUserID {
				return errors.New("frozen Insight project does not have the exact approved owner")
			}
			original := make(map[string]bool, len(roster))
			for _, item := range roster {
				original[item.ID] = true
			}
			if !original[intent.Approval.ArchivedSourceID] || original[intent.Approval.TargetSourceID] {
				return errors.New("approved Insight target collides with or lacks an exact original source in the frozen roster")
			}
			identity, err := IdentifyMySQLMongoCandidate(ctx, target.execution, candidate.JournalDatabase)
			if err != nil || identity != candidate.IdentitySHA256 {
				return errors.New("candidate identity changed during frozen Insight provisioning")
			}
			if err := checkMySQLMongoDecisionIsolation(ctx, target.execution, intent.Handoff, write); err != nil {
				return err
			}
			// Recheck the effective operation privileges immediately before
			// entering the majority transaction. A Worker role cannot provision.
			hasSourceInsert = false
			if err := checkMySQLMongoAccount(ctx, target.execution, account, allowed); err != nil {
				return err
			}
			if write && !hasSourceInsert {
				return errors.New("Insight provisioner lacks its exact native source insert privilege")
			}
			journal := true
			concern := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
			receipt, err = transactionWithWriteConcern(ctx, target.execution.Client(), concern,
				func(tx context.Context) (MySQLMongoInsightProvisionReceipt, error) {
					current, err := readHandoff(tx)
					if err != nil {
						return zero, err
					}
					if !current.matchesFrozenSourceHistory(snapshot.Plan) {
						return zero, errors.New("Insight provisioning source proof changed under the original fence")
					}
					if err := checkMySQLMongoInsightProvisionOwner(tx, target.execution, intent.Approval); err != nil {
						return zero, err
					}
					if err := requireEmptyMySQLMongoCollection(tx, target.execution.Collection(insightExecutions)); err != nil {
						return zero, errors.New("Insight source provisioning requires an empty native execution ledger")
					}
					result, err := resolveMySQLMongoInsightProvision(tx, target.execution.Collection(insightSources), original, intent, write)
					if err != nil {
						return zero, err
					}
					return result, checkFence(tx)
				})
			return err
		})
	if err != nil {
		return zero, err
	}
	return receipt, nil
}

func checkMySQLMongoInsightProvisionOwner(ctx context.Context, db *mongo.Database, approved MySQLMongoInsightSourceApproval) error {
	var doc projectDoc
	if err := db.Collection(projectEntries).FindOne(ctx, idFilter(approved.ProjectID)).Decode(&doc); err != nil {
		return errors.New("candidate is missing the exact approved Insight project")
	}
	project, err := doc.fullProject()
	if err != nil || project.ID != approved.ProjectID || project.OwnerID != approved.OwnerUserID || project.ArchivedAt != nil {
		return errors.New("candidate Insight project does not have the exact active approved owner")
	}
	accounts := AccountsRepo{db: db}
	if _, exists, err := accounts.readIdentity(ctx, idFilter(approved.OwnerUserID)); err != nil || !exists {
		return errors.New("candidate Insight project does not have the exact active approved owner")
	}
	return nil
}

func resolveMySQLMongoInsightProvision(ctx context.Context, collection *mongo.Collection, original map[string]bool,
	intent MySQLMongoInsightProvisionIntent, write bool,
) (MySQLMongoInsightProvisionReceipt, error) {
	var zero MySQLMongoInsightProvisionReceipt
	approved := intent.Approval
	cursor, err := collection.Find(ctx, bson.D{}, options.Find().SetLimit(mysqlMongoInsightProvisionLimit+1))
	if err != nil {
		return zero, err
	}
	defer cursor.Close(ctx)
	proof := mysqlMongoInsightSourceProof{
		Version: 1, HandoffSHA256: intent.HandoffSHA256, FrozenInsightSHA256: approved.FrozenInsightSHA256,
		ApprovalSHA256: intent.ApprovalSHA256, ArchivedSourceID: approved.ArchivedSourceID,
	}
	var existing domain.InsightSource
	count := 0
	for cursor.Next(ctx) {
		count++
		if count > mysqlMongoInsightProvisionLimit {
			return zero, errors.New("Insight provisioning exceeds the supported candidate source limit")
		}
		var row insightSourceDoc
		if err := cursor.Decode(&row); err != nil {
			return zero, errors.New("could not read the exact native Insight source")
		}
		source, err := row.source()
		if err != nil || original[row.ID] || row.ProjectID != approved.ProjectID || !mongoMigrationSHA(row.TokenHash) ||
			row.Provision == nil || row.Provision.Version != 1 || row.Provision.HandoffSHA256 != intent.HandoffSHA256 ||
			row.Provision.FrozenInsightSHA256 != approved.FrozenInsightSHA256 || !mongoMigrationSHA(row.Provision.ApprovalSHA256) ||
			!original[row.Provision.ArchivedSourceID] ||
			row.ID != MySQLMongoInsightTargetSourceID(intent.HandoffSHA256, approved.ProjectID, row.Provision.ArchivedSourceID) {
			return zero, errors.New("candidate has an ambiguous, foreign or unapproved native Insight source")
		}
		if row.ID == approved.TargetSourceID {
			if *row.Provision != proof || row.TokenHash != approved.TargetCredentialSHA256 || source.Name != approved.Name ||
				!source.ExpiresAt.Equal(approved.ExpiresAt) || source.CreatedAt.IsZero() ||
				source.RevokedAt != nil || len(source.UserMappings) != 0 || source.TokenPrefix != "" {
				return zero, errors.New("existing target Insight source differs from its exact owner approval")
			}
			existing = source
		} else if row.TokenHash == approved.TargetCredentialSHA256 {
			return zero, errors.New("approved target credential already belongs to another native Insight source")
		}
	}
	if err := cursor.Err(); err != nil {
		return zero, err
	}
	if existing.ID == "" {
		if !write {
			return zero, errors.New("approved target Insight source was not provisioned")
		}
		if count == mysqlMongoInsightProvisionLimit {
			return zero, errors.New("Insight provisioning exceeds the supported candidate source limit")
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		if !approved.ExpiresAt.After(now) || approved.ExpiresAt.After(now.Add(365*24*time.Hour)) {
			return zero, errors.New("approved native Insight source expiration must be within the following 365 days")
		}
		existing = domain.InsightSource{ID: approved.TargetSourceID, ProjectID: approved.ProjectID, Name: approved.Name,
			CreatedAt: now, ExpiresAt: approved.ExpiresAt.UTC(), UserMappings: map[string]int64{}}
		payload, err := json.Marshal(existing)
		if err != nil {
			return zero, errors.New("could not encode the approved native Insight source")
		}
		if _, err := collection.InsertOne(ctx, insightSourceDoc{ID: existing.ID, ProjectID: existing.ProjectID,
			TokenHash: approved.TargetCredentialSHA256, Payload: payload, ExpiresAtNS: existing.ExpiresAt.UnixNano(), Provision: &proof}); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return zero, errWriteRace
			}
			// A competing insert can abort this snapshot before uniqueness is
			// checked. Preserve the server label so the whole transaction rereads.
			if mongoErrorLabel(err, "TransientTransactionError") {
				return zero, err
			}
			return zero, errors.New("could not provision the approved native Insight source")
		}
	}
	return MySQLMongoInsightProvisionReceipt{Kind: mysqlMongoInsightProvisionKind, Version: 1,
		ProjectID: approved.ProjectID, ArchivedSourceID: approved.ArchivedSourceID, TargetSourceID: existing.ID,
		HandoffSHA256: intent.HandoffSHA256, FrozenInsightSHA256: approved.FrozenInsightSHA256,
		ApprovalSHA256: intent.ApprovalSHA256, CreatedAt: existing.CreatedAt, ExpiresAt: existing.ExpiresAt}, nil
}
