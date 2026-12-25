// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MySQLMongoInsightAliasPair struct {
	ArchivedSourceID string `json:"archivedSourceId" bson:"archived_source_id"`
	LiveSourceID     string `json:"liveSourceId" bson:"live_source_id"`
}

type MySQLMongoInsightAliasProposal struct {
	Version       int                          `json:"version"`
	ProjectID     string                       `json:"projectId"`
	HandoffSHA256 string                       `json:"handoffSha256"`
	Pairs         []MySQLMongoInsightAliasPair `json:"pairs"`
}

type MySQLMongoInsightAliasProvisionProof struct {
	Receipt       MySQLMongoInsightProvisionReceipt `json:"receipt"`
	ReceiptSHA256 string                            `json:"receiptSha256"`
}

// MySQLMongoInsightAliasEvidence binds credential-free independent receipts
// without altering the migration journal or accessing an unfrozen MySQL source.
type MySQLMongoInsightAliasEvidence struct {
	Version            int                                    `json:"version"`
	Coverage           MySQLMongoFrozenInsightVerification    `json:"coverage"`
	OriginalIdentities MySQLMongoFrozenInsightIdentityExport  `json:"originalIdentities"`
	Provisions         []MySQLMongoInsightAliasProvisionProof `json:"provisions"`
}

type MySQLMongoInsightAliasMapping struct {
	MySQLMongoInsightAliasPair
	OverlapCount int `json:"overlapCount"`
}

type MySQLMongoInsightAliasReceipt struct {
	Kind                  string                              `json:"kind"`
	Version               int                                 `json:"version"`
	Status                string                              `json:"status"`
	ProjectID             string                              `json:"projectId"`
	HandoffSHA256         string                              `json:"handoffSha256"`
	ProposalSHA256        string                              `json:"proposalSha256"`
	EvidenceSHA256        string                              `json:"evidenceSha256"`
	Mappings              []MySQLMongoInsightAliasMapping     `json:"mappings"`
	Reconciled            *MySQLMongoInsightReconciledMetrics `json:"reconciled,omitempty"`
	TargetWriteAuthorized bool                                `json:"targetWriteAuthorized"`
}

type MySQLMongoInsightAliasRequest struct {
	Proposal       MySQLMongoInsightAliasProposal
	ProposalSHA256 string
	Evidence       MySQLMongoInsightAliasEvidence
	EvidenceSHA256 string
}

// The qualification is the independently read proof for a detached approval.
// The ordinary candidate reconciliation receipt keeps its existing format.
type MySQLMongoInsightAliasQualification struct {
	Kind                 string                        `json:"kind"`
	Version              int                           `json:"version"`
	Stage                MySQLMongoProjectMigration    `json:"stage"`
	VerifiedStageSHA256  string                        `json:"verifiedStageSha256"`
	NativeSnapshotSHA256 string                        `json:"nativeSnapshotSha256"`
	Reconciliation       MySQLMongoInsightAliasReceipt `json:"reconciliation"`
}

const mysqlMongoInsightQualificationKind = "mysql-mongodb-insight-alias-qualification"

type insightAliasObservation struct {
	leases, nativeSHA string
	handoff           MySQLMongoHandoffReceipt
	receipt           MySQLMongoInsightAliasReceipt
}

// VerifyMySQLMongoInsightAliases qualifies a candidate alias relation from the
// independent login. The result describes only the verified read snapshot.
func VerifyMySQLMongoInsightAliases(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	proposal MySQLMongoInsightAliasProposal, proposalSHA string, evidence MySQLMongoInsightAliasEvidence, evidenceSHA string,
) (MySQLMongoInsightAliasReceipt, error) {
	req := MySQLMongoInsightAliasRequest{Proposal: proposal, ProposalSHA256: proposalSHA, Evidence: evidence, EvidenceSHA256: evidenceSHA}
	read, err := readMySQLMongoInsightAlias(ctx, db, intent, req, false, false)
	return read.receipt, err
}

// ReconcileMySQLMongoInsight includes the mixed project totals from the same
// authenticated snapshot that qualifies every overlap.
func ReconcileMySQLMongoInsight(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	proposal MySQLMongoInsightAliasProposal, proposalSHA string, evidence MySQLMongoInsightAliasEvidence, evidenceSHA string,
) (MySQLMongoInsightAliasReceipt, error) {
	req := MySQLMongoInsightAliasRequest{Proposal: proposal, ProposalSHA256: proposalSHA, Evidence: evidence, EvidenceSHA256: evidenceSHA}
	read, err := readMySQLMongoInsightAlias(ctx, db, intent, req, true, false)
	return read.receipt, err
}

func QualifyMySQLMongoInsightAlias(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest,
) (MySQLMongoInsightAliasQualification, error) {
	read, err := readMySQLMongoInsightAlias(ctx, db, intent, req, true, true)
	if err != nil {
		return MySQLMongoInsightAliasQualification{}, err
	}
	return read.qualification(intent), nil
}

func (read insightAliasObservation) qualification(intent MySQLMongoHandoffIntent) MySQLMongoInsightAliasQualification {
	return MySQLMongoInsightAliasQualification{Kind: mysqlMongoInsightQualificationKind, Version: 1, Stage: intent.Stage,
		VerifiedStageSHA256: intent.VerifiedStageSHA256, NativeSnapshotSHA256: read.nativeSHA, Reconciliation: read.receipt}
}

func validateInsightAliasRequest(intent MySQLMongoHandoffIntent, req MySQLMongoInsightAliasRequest) (map[string]MySQLMongoInsightProvisionReceipt, error) {
	if err := intent.Validate(); err != nil {
		return nil, err
	}
	proposal := req.Proposal
	if proposal.Version != 1 || proposal.ProjectID != intent.Stage.ProjectID ||
		!preciseInsightProvisionID(proposal.ProjectID) || !mongoMigrationSHA(proposal.HandoffSHA256) ||
		!mongoMigrationSHA(req.ProposalSHA256) || len(proposal.Pairs) == 0 || len(proposal.Pairs) > mysqlMongoInsightProvisionLimit {
		return nil, errors.New("Insight alias requires one exact project, handoff and 1 to 100 source pairs")
	}
	if err := validateMySQLMongoHandoffInsightApproval(intent, &req.Evidence.Coverage); err != nil {
		return nil, err
	}
	digest, err := hashMySQLMongoReport(req.Evidence)
	if err != nil || req.Evidence.Version != 1 || !mongoMigrationSHA(req.EvidenceSHA256) || digest != req.EvidenceSHA256 {
		return nil, errors.New("Insight alias evidence differs from its independently approved SHA-256")
	}
	return validateInsightAliasSources(intent, proposal, req.Evidence)
}

func readMySQLMongoInsightAlias(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, reconcile, qualify bool,
) (insightAliasObservation, error) {
	var zero insightAliasObservation
	proofs, err := validateInsightAliasRequest(intent, req)
	if err != nil {
		return zero, err
	}
	candidate := intent.Candidate
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, candidate.Reader, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoPrivilege(candidate, resource, action, false)
	})
	if err != nil {
		return zero, err
	}
	collections, err := insightAliasCollectionIdentities(ctx, target.execution)
	if err != nil {
		return zero, err
	}
	var snapshot *[2]string
	if qualify {
		snapshot = &collections
	}
	result, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (insightAliasObservation, error) {
		return observeMySQLMongoInsightAlias(tx, target, intent, req, proofs, reconcile, snapshot)
	})
	if err != nil {
		return zero, err
	}
	if err := checkInsightAliasBoundary(ctx, target, intent, collections, result.leases); err != nil {
		return zero, err
	}
	return result, nil
}

func observeMySQLMongoInsightAlias(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent,
	req MySQLMongoInsightAliasRequest, proofs map[string]MySQLMongoInsightProvisionReceipt, reconcile bool, collections *[2]string,
) (insightAliasObservation, error) {
	var zero insightAliasObservation
	leases, err := readInsightAliasLeases(ctx, target.execution)
	if err != nil {
		return zero, err
	}
	if err := rejectMySQLMongoReverseFence(ctx, target.execution); err != nil {
		return zero, err
	}
	handoff, stage, err := readExactMySQLMongoHandoffWithStage(ctx, target, intent, "authorized")
	if err != nil {
		return zero, err
	}
	proposal := req.Proposal
	digest, err := hashMySQLMongoReport(handoff)
	if err != nil || handoff.Kind == "" || digest != proposal.HandoffSHA256 {
		return zero, errors.New("Insight alias proposal differs from the exact authorized handoff")
	}
	if err := checkInsightAliasProject(ctx, target.execution, proposal.ProjectID); err != nil {
		return zero, err
	}
	archived := stage.proof.history.Insight
	original := req.Evidence.OriginalIdentities
	identities, err := executionstorage.ProjectFrozenInsightExecutionIdentities(proposal.ProjectID, original.Sources, archived, req.Evidence.Coverage.Coverage, true)
	if err != nil || !slices.Equal(identities, original.Executions) {
		return zero, errors.New("Insight alias evidence does not cover the complete original execution archive")
	}
	if err := readInsightAliasNativeSources(ctx, target.execution.Collection(insightSources), proposal, proofs); err != nil {
		return zero, err
	}
	executions := target.execution.Collection(insightExecutions)
	mappings, err := qualifyInsightAliasExecutions(ctx, executions, proposal, identities, proofs)
	if err != nil {
		return zero, err
	}
	result := insightAliasObservation{leases: leases, handoff: handoff, receipt: MySQLMongoInsightAliasReceipt{
		Kind: "mysql-mongodb-insight-alias-candidate", Version: 1, Status: "candidate", ProjectID: proposal.ProjectID,
		HandoffSHA256: proposal.HandoffSHA256, ProposalSHA256: req.ProposalSHA256, EvidenceSHA256: req.EvidenceSHA256, Mappings: mappings,
	}}
	if reconcile {
		nativeDigest := sha256.New()
		var writer *json.Encoder
		if collections != nil {
			writer = json.NewEncoder(nativeDigest)
			if err := writer.Encode([]any{"mysql-mongodb-insight-native-qualification-v1", intent.Stage, *collections}); err != nil {
				return zero, err
			}
		}
		metrics, err := reconcileInsightAliasSnapshot(ctx, executions, proposal, stage, original, mappings, proofs, writer)
		if err != nil {
			return zero, err
		}
		result.receipt.Reconciled = &metrics
		if writer != nil {
			result.nativeSHA = hex.EncodeToString(nativeDigest.Sum(nil))
		}
	}
	return result, nil
}

func checkInsightAliasBoundary(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent, collections [2]string, expectedLeases string) error {
	candidate := intent.Candidate
	if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, &intent.RuntimeAccount, false); err != nil {
		return err
	}
	identity, err := IdentifyMySQLMongoCandidate(ctx, target.execution, candidate.JournalDatabase)
	if err != nil || identity != candidate.IdentitySHA256 {
		return errors.New("Insight alias candidate identity changed")
	}
	currentCollections, err := insightAliasCollectionIdentities(ctx, target.execution)
	if err != nil || currentCollections != collections {
		return errors.New("Insight alias native collection identity changed")
	}
	leases, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (string, error) {
		if err := rejectMySQLMongoReverseFence(tx, target.execution); err != nil {
			return "", err
		}
		return readInsightAliasLeases(tx, target.execution)
	})
	if err != nil || leases != expectedLeases {
		return errors.New("Insight alias candidate lease state changed during verification")
	}
	return nil
}

func validateInsightAliasSources(intent MySQLMongoHandoffIntent, proposal MySQLMongoInsightAliasProposal,
	evidence MySQLMongoInsightAliasEvidence,
) (map[string]MySQLMongoInsightProvisionReceipt, error) {
	original := evidence.OriginalIdentities
	if original.Kind != "mysql-mongodb-frozen-insight-identities" || original.Version != 2 || original.TargetWriteAuthorized ||
		original.MySQLMongoProjectMigration != intent.Stage || original.ApprovedCoverageSHA256 != intent.FrozenInsightSHA256 ||
		original.Coverage != evidence.Coverage.Coverage || original.Executions == nil ||
		len(original.Executions) != original.Coverage.ExecutionCount {
		return nil, errors.New("Insight alias requires the exact original v2 identity evidence for the approved coverage")
	}
	if err := executionstorage.VerifyMySQLMongoFrozenInsightSourceRoster(proposal.ProjectID, intent.Stage.SourceSHA256,
		evidence.Coverage.Coverage, original.Sources); err != nil {
		return nil, err
	}
	archived := make(map[string]bool, len(original.Sources))
	for _, source := range original.Sources {
		archived[source.ID] = true
	}
	pairs := make(map[string]string, len(proposal.Pairs))
	usedOriginal := make(map[string]bool, len(proposal.Pairs))
	for _, pair := range proposal.Pairs {
		_, liveUsed := pairs[pair.LiveSourceID]
		if !preciseInsightProvisionID(pair.ArchivedSourceID) || !archived[pair.ArchivedSourceID] || usedOriginal[pair.ArchivedSourceID] ||
			!preciseInsightProvisionID(pair.LiveSourceID) || archived[pair.LiveSourceID] || liveUsed ||
			pair.LiveSourceID != MySQLMongoInsightTargetSourceID(proposal.HandoffSHA256, proposal.ProjectID, pair.ArchivedSourceID) {
			return nil, errors.New("Insight alias proposal has missing, duplicated or ambiguous source identities")
		}
		pairs[pair.LiveSourceID] = pair.ArchivedSourceID
		usedOriginal[pair.ArchivedSourceID] = true
	}
	if len(evidence.Provisions) != len(pairs) {
		return nil, errors.New("Insight alias requires an independent provision receipt for every target source")
	}
	out := make(map[string]MySQLMongoInsightProvisionReceipt, len(pairs))
	for _, proof := range evidence.Provisions {
		receipt := proof.Receipt
		previous := out[receipt.TargetSourceID]
		digest, err := hashMySQLMongoReport(receipt)
		if err != nil || !mongoMigrationSHA(proof.ReceiptSHA256) || digest != proof.ReceiptSHA256 ||
			receipt.Kind != mysqlMongoInsightProvisionKind || receipt.Version != 1 || receipt.ProjectID != proposal.ProjectID ||
			receipt.HandoffSHA256 != proposal.HandoffSHA256 || receipt.FrozenInsightSHA256 != intent.FrozenInsightSHA256 ||
			!mongoMigrationSHA(receipt.ApprovalSHA256) || receipt.ArchivedSourceID == "" ||
			pairs[receipt.TargetSourceID] != receipt.ArchivedSourceID || previous.Kind != "" ||
			receipt.CreatedAt.IsZero() || !receipt.ExpiresAt.After(receipt.CreatedAt) {
			return nil, errors.New("Insight alias has an invalid or mismatched independent provision receipt")
		}
		out[receipt.TargetSourceID] = receipt
	}
	return out, nil
}

func checkInsightAliasProject(ctx context.Context, db *mongo.Database, projectID string) error {
	var doc projectDoc
	if err := db.Collection(projectEntries).FindOne(ctx, idFilter(projectID)).Decode(&doc); err != nil {
		return errors.New("Insight alias is missing the authorized target project")
	}
	project, err := doc.fullProject()
	if err != nil || project.ID != projectID || project.ArchivedAt != nil {
		return errors.New("Insight alias target project differs from the authorized project")
	}
	return nil
}

func insightAliasCollectionIdentities(ctx context.Context, db *mongo.Database) ([2]string, error) {
	var identities [2]string
	for i, name := range []string{insightSources, insightExecutions} {
		uuid, err := mysqlMongoCollectionUUID(ctx, db, name)
		if err != nil {
			return identities, errors.New("Insight alias requires both audited native collections")
		}
		identities[i] = hex.EncodeToString(uuid)
	}
	return identities, nil
}

func readInsightAliasLeases(ctx context.Context, db *mongo.Database) (string, error) {
	if err := checkMySQLMongoRuntimeStopped(ctx, db); err != nil {
		return "", err
	}
	const limit = 10000
	filter := options.Find().SetProjection(bson.M{"_id": 1, "role": 1, "lease_until": 1}).
		SetSort(bson.M{"_id": 1}).SetLimit(limit + 1)
	cursor, err := db.Collection(engineInstances).Find(ctx, bson.D{}, filter)
	if err != nil {
		return "", err
	}
	defer cursor.Close(ctx)
	digest := sha256.New()
	count := 0
	for cursor.Next(ctx) {
		count++
		if count > limit {
			return "", errors.New("Insight alias cannot completely check the candidate lease roster")
		}
		if _, err := digest.Write(cursor.Current); err != nil {
			return "", err
		}
	}
	if err := cursor.Err(); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func readInsightAliasNativeSources(ctx context.Context, collection *mongo.Collection, proposal MySQLMongoInsightAliasProposal,
	proofs map[string]MySQLMongoInsightProvisionReceipt,
) error {
	// Token hashes are deliberately omitted. They neither qualify the alias
	// relation nor participate in execution equivalence.
	find := options.Find().SetProjection(bson.M{"token_hash": 0}).SetLimit(int64(len(proofs) + 1))
	cursor, err := collection.Find(ctx, bson.D{}, find)
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	seen := make(map[string]bool, len(proofs))
	for cursor.Next(ctx) {
		var row insightSourceDoc
		if err := cursor.Decode(&row); err != nil {
			return errors.New("Insight alias could not read the native source projection")
		}
		receipt, ok := proofs[row.ID]
		if !ok || seen[row.ID] || row.ProjectID != proposal.ProjectID || row.Provision == nil ||
			row.Provision.Version != 1 || row.Provision.HandoffSHA256 != receipt.HandoffSHA256 ||
			row.Provision.FrozenInsightSHA256 != receipt.FrozenInsightSHA256 ||
			row.Provision.ApprovalSHA256 != receipt.ApprovalSHA256 || row.Provision.ArchivedSourceID != receipt.ArchivedSourceID {
			return errors.New("Insight alias has a foreign, undisclosed or ambiguous native source")
		}
		source, err := row.source()
		if err != nil || !source.CreatedAt.Equal(receipt.CreatedAt) || !source.ExpiresAt.Equal(receipt.ExpiresAt) ||
			source.RevokedAt != nil || len(source.UserMappings) != 0 || source.TokenPrefix != "" {
			return errors.New("native Insight source differs from the independently read provision receipt")
		}
		seen[row.ID] = true
	}
	if err := cursor.Err(); err != nil {
		return err
	}
	if len(seen) != len(proofs) {
		return errors.New("Insight alias target source is missing from the verified candidate")
	}
	return nil
}

type insightAliasExecutionKeys struct {
	record, execution string
	identityIndex     int
	mappingIndex      int
	archived          bool
}

func qualifyInsightAliasExecutions(ctx context.Context, collection *mongo.Collection, proposal MySQLMongoInsightAliasProposal,
	identities []MySQLMongoFrozenInsightExecutionIdentity, proofs map[string]MySQLMongoInsightProvisionReceipt,
) ([]MySQLMongoInsightAliasMapping, error) {
	mappings := make([]MySQLMongoInsightAliasMapping, len(proposal.Pairs))
	mappingBySource := make(map[string]int, len(mappings))
	for i, pair := range proposal.Pairs {
		mappings[i].MySQLMongoInsightAliasPair = pair
		mappingBySource[pair.ArchivedSourceID] = i
	}
	// Also check the old keys of unmapped sources. An old-key native row
	// would make the archive ambiguous even without a native source row.
	keys := make([]insightAliasExecutionKeys, 0, 2*len(identities))
	for i, identity := range identities {
		keys = append(keys, insightAliasExecutionKeys{record: identity.RecordKey, execution: identity.ExecutionKey, identityIndex: i, archived: true})
		if mapping, ok := mappingBySource[identity.SourceID]; ok {
			source := mappings[mapping].LiveSourceID
			keys = append(keys, insightAliasExecutionKeys{record: insightKey(source, identity.RecordID),
				execution: insightKey(source, identity.ExternalExecutionID), identityIndex: i, mappingIndex: mapping})
		}
	}
	records, executions := make(map[string]int, len(keys)), make(map[string]int, len(keys))
	for i, key := range keys {
		_, recordExists := records[key.record]
		_, executionExists := executions[key.execution]
		if recordExists || executionExists {
			return nil, errors.New("Insight alias has ambiguous immutable execution keys")
		}
		records[key.record], executions[key.execution] = i, i
	}
	seen := make(map[int]bool, len(keys)/2)
	for batch := range slices.Chunk(keys, 128) {
		recordKeys, executionKeys := make([]string, 0, len(batch)), make([]string, 0, len(batch))
		for _, key := range batch {
			recordKeys = append(recordKeys, key.record)
			executionKeys = append(executionKeys, key.execution)
		}
		// Do not scope by the indexed project/source columns. A key claimed
		// by a different project or source is a conflict and must be visible.
		filter := bson.M{"$or": bson.A{bson.M{"_id": bson.M{"$in": recordKeys}}, bson.M{"execution_key": bson.M{"$in": executionKeys}}}}
		cursor, err := collection.Find(ctx, filter)
		if err != nil {
			return nil, err
		}
		for cursor.Next(ctx) {
			var doc insightExecutionDoc
			if err := cursor.Decode(&doc); err != nil {
				_ = cursor.Close(ctx)
				return nil, errors.New("Insight alias could not read the native execution projection")
			}
			record, recordFound := records[doc.ID]
			execution, executionFound := executions[doc.ExecutionKey]
			if !recordFound || !executionFound || record != execution || keys[record].archived || seen[record] {
				_ = cursor.Close(ctx)
				return nil, errors.New("Insight alias found an old, one-sided or ambiguous native execution key")
			}
			key := keys[record]
			mapping := &mappings[key.mappingIndex]
			if err := verifyInsightAliasExecution(doc, identities[key.identityIndex], proofs[mapping.LiveSourceID]); err != nil {
				_ = cursor.Close(ctx)
				return nil, err
			}
			seen[record] = true
			mapping.OverlapCount++
		}
		err = cursor.Err()
		_ = cursor.Close(ctx)
		if err != nil {
			return nil, err
		}
	}
	return mappings, nil
}

func verifyInsightAliasExecution(doc insightExecutionDoc, original MySQLMongoFrozenInsightExecutionIdentity,
	proof MySQLMongoInsightProvisionReceipt,
) error {
	v, err := readInsightAliasExecution(doc, proof)
	if err != nil {
		return err
	}
	if v.ID != original.RecordID || v.ExternalExecutionID != original.ExternalExecutionID {
		return errors.New("Insight alias found inconsistent native execution evidence")
	}
	facts, err := executionstorage.FrozenInsightReplayFactsDigest(insightstore.Execution{ID: doc.ID, SourceID: doc.SourceID,
		ProjectID: doc.ProjectID, UserID: doc.UserID, Value: v})
	if err != nil || facts != original.ReplayFactsSHA256 {
		return errors.New("Insight alias found conflicting archived and native execution facts")
	}
	return nil
}

func readInsightAliasExecution(doc insightExecutionDoc, proof MySQLMongoInsightProvisionReceipt) (domain.InsightExecution, error) {
	var v domain.InsightExecution
	if doc.SourceID != proof.TargetSourceID || doc.ProjectID != proof.ProjectID {
		return v, errors.New("Insight alias found a native execution outside the exact project and source")
	}
	received := time.Unix(0, doc.ReceivedAtNS)
	if doc.ReceivedAtNS <= 0 || received.Before(proof.CreatedAt) || !received.Before(proof.ExpiresAt) ||
		json.Unmarshal(doc.Payload, &v) != nil || digestBytes(doc.Payload) != doc.ContentHash || v.FinishedAt.UnixNano() != doc.FinishedAtNS ||
		doc.ID != insightKey(doc.SourceID, v.ID) || doc.ExecutionKey != insightKey(doc.SourceID, v.ExternalExecutionID) {
		return v, errors.New("Insight alias found inconsistent native execution evidence")
	}
	exact, err := json.Marshal(v)
	if err != nil || !bytes.Equal(exact, doc.Payload) {
		return v, errors.New("Insight alias found noncanonical native execution evidence")
	}
	// Approved provisioning installs an empty attribution map. Native
	// observations must match this source authority as well as archived facts.
	if v.ExternalUserID != "" || doc.UserID != 0 {
		return v, errors.New("Insight alias found a native execution without independently approved attribution")
	}
	return v, nil
}
