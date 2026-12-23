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
	ArchivedSourceID string `json:"archivedSourceId"`
	LiveSourceID     string `json:"liveSourceId"`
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

// VerifyMySQLMongoInsightAliases qualifies a candidate alias relation from the
// independent login. The result describes only the verified read snapshot.
func VerifyMySQLMongoInsightAliases(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	proposal MySQLMongoInsightAliasProposal, proposalSHA string, evidence MySQLMongoInsightAliasEvidence, evidenceSHA string,
) (MySQLMongoInsightAliasReceipt, error) {
	return verifyMySQLMongoInsightAliases(ctx, db, intent, proposal, proposalSHA, evidence, evidenceSHA, false)
}

// ReconcileMySQLMongoInsight includes the mixed project totals from the same
// authenticated snapshot that qualifies every overlap.
func ReconcileMySQLMongoInsight(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	proposal MySQLMongoInsightAliasProposal, proposalSHA string, evidence MySQLMongoInsightAliasEvidence, evidenceSHA string,
) (MySQLMongoInsightAliasReceipt, error) {
	return verifyMySQLMongoInsightAliases(ctx, db, intent, proposal, proposalSHA, evidence, evidenceSHA, true)
}

func verifyMySQLMongoInsightAliases(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent,
	proposal MySQLMongoInsightAliasProposal, proposalSHA string, evidence MySQLMongoInsightAliasEvidence, evidenceSHA string,
	reconcile bool,
) (MySQLMongoInsightAliasReceipt, error) {
	var zero MySQLMongoInsightAliasReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if proposal.Version != 1 || proposal.ProjectID != intent.Stage.ProjectID ||
		!preciseInsightProvisionID(proposal.ProjectID) || !mongoMigrationSHA(proposal.HandoffSHA256) ||
		!mongoMigrationSHA(proposalSHA) || len(proposal.Pairs) == 0 || len(proposal.Pairs) > mysqlMongoInsightProvisionLimit {
		return zero, errors.New("Insight alias requires one exact project, handoff and 1 to 100 source pairs")
	}
	if err := validateMySQLMongoHandoffInsightApproval(intent, &evidence.Coverage); err != nil {
		return zero, err
	}
	digest, err := hashMySQLMongoReport(evidence)
	if err != nil || evidence.Version != 1 || !mongoMigrationSHA(evidenceSHA) || digest != evidenceSHA {
		return zero, errors.New("Insight alias evidence differs from its independently approved SHA-256")
	}
	proofs, err := validateInsightAliasSources(intent, proposal, evidence)
	if err != nil {
		return zero, err
	}
	candidate := intent.Candidate
	allowed := func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoPrivilege(candidate, resource, action, false)
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, candidate.Reader, allowed)
	if err != nil {
		return zero, err
	}
	collections, err := insightAliasCollectionIdentities(ctx, target.execution)
	if err != nil {
		return zero, err
	}

	type observation struct {
		leases     string
		mappings   []MySQLMongoInsightAliasMapping
		reconciled *MySQLMongoInsightReconciledMetrics
	}
	result, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (observation, error) {
		var zero observation
		leases, err := readInsightAliasLeases(tx, target.execution)
		if err != nil {
			return zero, err
		}
		if err := rejectMySQLMongoReverseFence(tx, target.execution); err != nil {
			return zero, err
		}
		handoff, stage, err := readExactMySQLMongoHandoffWithStage(tx, target, intent, "authorized")
		if err != nil {
			return zero, err
		}
		digest, err := hashMySQLMongoReport(handoff)
		if err != nil || digest != proposal.HandoffSHA256 {
			return zero, errors.New("Insight alias proposal differs from the exact authorized handoff")
		}
		if err := checkInsightAliasProject(tx, target.execution, proposal.ProjectID); err != nil {
			return zero, err
		}
		// Validate every archived key and fact against the independently
		// approved stage, including observations outside any report window.
		archived := stage.proof.history.Insight
		original := evidence.OriginalIdentities
		identities, err := frozenInsightExecutionIdentities(proposal.ProjectID, original.Sources, archived, evidence.Coverage.Coverage, true)
		if err != nil || !slices.Equal(identities, original.Executions) {
			return zero, errors.New("Insight alias evidence does not cover the complete original execution archive")
		}
		if err := readInsightAliasNativeSources(tx, target.execution.Collection(insightSources), proposal, proofs); err != nil {
			return zero, err
		}
		executions := target.execution.Collection(insightExecutions)
		mappings, err := qualifyInsightAliasExecutions(tx, executions, proposal, identities, proofs)
		if err != nil {
			return zero, err
		}
		result := observation{leases: leases, mappings: mappings}
		if reconcile {
			metrics, err := reconcileInsightAliasSnapshot(tx, executions, proposal, stage, original, mappings, proofs)
			if err != nil {
				return zero, err
			}
			result.reconciled = &metrics
		}
		return result, nil
	})
	if err != nil {
		return zero, err
	}
	if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, &intent.RuntimeAccount, false); err != nil {
		return zero, err
	}
	identity, err := IdentifyMySQLMongoCandidate(ctx, target.execution, candidate.JournalDatabase)
	if err != nil || identity != candidate.IdentitySHA256 {
		return zero, errors.New("Insight alias candidate identity changed")
	}
	currentCollections, err := insightAliasCollectionIdentities(ctx, target.execution)
	if err != nil || currentCollections != collections {
		return zero, errors.New("Insight alias native collection identity changed")
	}
	leases, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (string, error) {
		if err := rejectMySQLMongoReverseFence(tx, target.execution); err != nil {
			return "", err
		}
		return readInsightAliasLeases(tx, target.execution)
	})
	if err != nil || leases != result.leases {
		return zero, errors.New("Insight alias candidate lease state changed during verification")
	}
	return MySQLMongoInsightAliasReceipt{Kind: "mysql-mongodb-insight-alias-candidate", Version: 1,
		Status: "candidate", ProjectID: proposal.ProjectID, HandoffSHA256: proposal.HandoffSHA256,
		ProposalSHA256: proposalSHA, EvidenceSHA256: evidenceSHA, Mappings: result.mappings, Reconciled: result.reconciled}, nil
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
	facts, err := frozenInsightReplayFactsDigest(insightstore.Execution{ID: doc.ID, SourceID: doc.SourceID,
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
