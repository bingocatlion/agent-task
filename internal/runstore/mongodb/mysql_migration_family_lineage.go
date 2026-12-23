// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mongoFamilyLineageMaxRuns  = 2048
	mongoFamilyLineageMaxNodes = 10000
	mongoFamilyLineageMaxBytes = 32 << 20
)

// MySQLMongoFamilyLineageReceipt binds a read-only observation of native
// child attempts to the exact immutable v3 stage. It carries no write authority.
type MySQLMongoFamilyLineageReceipt struct {
	Kind                     string `json:"kind"`
	Version                  int    `json:"version"`
	ProjectID                string `json:"projectId"`
	VerifiedStageSHA256      string `json:"verifiedStageSha256"`
	OriginalNativeSHA256     string `json:"originalNativeSha256"`
	NativeLineageSHA256      string `json:"nativeLineageSha256"`
	OriginalRoots            int    `json:"originalRoots"`
	OriginalChildren         int    `json:"originalChildren"`
	NativeCurrentChildren    int    `json:"nativeCurrentChildren"`
	NativeHistoricalChildren int    `json:"nativeHistoricalChildren"`
}

func VerifyMySQLMongoFamilyLineage(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, verifiedStage string,
) (MySQLMongoFamilyLineageReceipt, error) {
	var zero MySQLMongoFamilyLineageReceipt
	if err := intent.Validate(candidate); err != nil {
		return zero, err
	}
	if !mongoMigrationSHA(verifiedStage) {
		return zero, errors.New("MongoDB settled family lineage requires the exact verified v3 stage SHA-256")
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, false)
	if err != nil {
		return zero, err
	}
	return transaction(ctx, target.execution.Client(), func(tx context.Context) (MySQLMongoFamilyLineageReceipt, error) {
		if err := checkMySQLMongoRuntimeFence(tx, target.execution, candidate.IdentitySHA256, candidate.JournalDatabase); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoRuntimeStopped(tx, target.execution); err != nil {
			return zero, err
		}
		stage, err := validateMySQLMongoProjectReceipt(tx, target, intent, false)
		if err != nil {
			return zero, err
		}
		digest, err := hashMySQLMongoReport(stage.MySQLMongoProjectReceipt)
		if err != nil || stage.Version != executionstorage.MySQLMongoSettledFamilyExportVersion || digest != verifiedStage {
			return zero, errors.New("MongoDB settled family lineage differs from the exact independently verified v3 stage")
		}
		return verifyMySQLMongoFamilyLineage(tx, target.execution, stage, verifiedStage)
	})
}

func verifyMySQLMongoFamilyLineage(ctx context.Context, db *mongo.Database, stage mysqlMongoVerifiedStage,
	verifiedStage string,
) (MySQLMongoFamilyLineageReceipt, error) {
	lineage, err := readMySQLMongoFamilyLineage(ctx, db, stage, verifiedStage)
	return lineage.receipt, err
}

type mysqlMongoNativeFamilyLineage struct {
	receipt  MySQLMongoFamilyLineageReceipt
	runs     map[string]mongoFamilyNativeRun
	attempts map[string]childRunReceipt
}

func readMySQLMongoFamilyLineage(ctx context.Context, db *mongo.Database, stage mysqlMongoVerifiedStage,
	verifiedStage string,
) (mysqlMongoNativeFamilyLineage, error) {
	var zero mysqlMongoNativeFamilyLineage
	proof := stage.proof.families
	keys := make([]dispatchID, 0, len(proof.dispatches))
	for _, command := range proof.dispatches {
		keys = append(keys, dispatchID{ProjectID: stage.ProjectID, Key: command.Key})
	}
	selectOriginal := func(name string) bson.D {
		switch name {
		case runSnapshots:
			return bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: stage.proof.runIDs}}}}
		case runEntries, artifactChunks:
			return bson.D{{Key: "run_id", Value: bson.D{{Key: "$in", Value: stage.proof.runIDs}}}}
		case artifactBlobs:
			return bson.D{{Key: "_id.run_id", Value: bson.D{{Key: "$in", Value: stage.proof.runIDs}}}}
		case dispatchCommands, dispatchKeys:
			return bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: keys}}}}
		default:
			return bson.D{}
		}
	}
	originalSHA, err := digestFilteredMySQLMongoNative(ctx, db, stage.Version, selectOriginal, omitMongoFamilyWriteGuards)
	if err != nil || originalSHA != stage.NativeSHA256 {
		return zero, errors.New("MongoDB settled family original native bytes differ from the verified stage")
	}
	runs, graphSHA, err := readMongoFamilyNativeRuns(ctx, db, stage)
	if err != nil {
		return zero, err
	}
	attempts, err := readMongoFamilyNativeAttempts(ctx, db, proof, runs)
	if err != nil {
		return zero, err
	}
	dispatches, err := readMongoFamilyNativeDispatches(ctx, db, stage, keys, attempts)
	if err != nil {
		return zero, err
	}
	receipt, err := witnessMongoFamilyNativeAttempts(stage, verifiedStage, graphSHA, runs, attempts, dispatches)
	if err != nil {
		return zero, err
	}
	return mysqlMongoNativeFamilyLineage{receipt: receipt, runs: runs, attempts: attempts}, nil
}

// Dispatch and child publication increment database-local locks on the
// project and workflow heads. Only a stage whose exact original digest is
// reproduced without those counters qualifies for this lineage witness.
func omitMongoFamilyWriteGuards(name string, raw bson.Raw) (bson.Raw, error) {
	if name != projectEntries && name != workflowEntries {
		return raw, nil
	}
	guard, err := raw.LookupErr("write_guard")
	if err != nil {
		return raw, nil
	}
	if counter, ok := guard.AsInt64OK(); !ok || counter <= 0 {
		return nil, errors.New("MongoDB settled family anchor has an invalid local write guard")
	}
	fields, err := raw.Elements()
	if err != nil {
		return nil, err
	}
	var original bson.D
	removed := false
	for _, field := range fields {
		if field.Key() == "write_guard" {
			if removed {
				return nil, errors.New("MongoDB settled family anchor has duplicate local write guards")
			}
			removed = true
			continue
		}
		original = append(original, bson.E{Key: field.Key(), Value: field.Value()})
	}
	return bson.Marshal(original)
}

type mongoFamilyNativeRun struct {
	run    domain.Run
	bucket string
}

func readMongoFamilyNativeRuns(ctx context.Context, db *mongo.Database, stage mysqlMongoVerifiedStage) (map[string]mongoFamilyNativeRun, string, error) {
	runs := make(map[string]mongoFamilyNativeRun)
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$nin", Value: stage.proof.runIDs}}}}
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	budget, nodes := mongoFamilyLineageMaxBytes, 0
	err := walkMongoReverseDocuments(ctx, db, runSnapshots, filter, func(raw bson.Raw) error {
		if len(runs) == mongoFamilyLineageMaxRuns || len(raw) > budget {
			return errors.New("MongoDB settled family native Run witness exceeds its limits")
		}
		var snapshot runSnapshot
		if err := bson.Unmarshal(raw, &snapshot); err != nil || snapshot.NodeCount < 0 || snapshot.NodeCount > mongoFamilyLineageMaxNodes-nodes {
			return errors.New("MongoDB settled family native Run has invalid node coverage")
		}
		run, err := snapshot.decodeHeader()
		scope := run.ExecutionContext
		if err != nil || run.ID == "" || run.ID != snapshot.ID || snapshot.ProjectID != stage.ProjectID || scope.ProjectID != stage.ProjectID ||
			scope.ParentRunID != snapshot.ParentRunID || scope.WorkspaceRunID != snapshot.WorkspaceRunID ||
			(scope.ParentRunID != "") != isNestedRunID(run.ID) ||
			(scope.ParentRunID == "") != (scope.ParentNodeID == "") || (scope.ParentRunID == "") != (scope.WorkspaceRunID == "") {
			return errors.New("MongoDB settled family native Run has foreign or inconsistent physical lineage")
		}
		if err := writer.Encode([]byte(raw)); err != nil {
			return err
		}
		budget -= len(raw)
		if err := readMongoFamilyNativeNodes(ctx, db, &run, snapshot, &budget, writer); err != nil {
			return err
		}
		runs[run.ID] = mongoFamilyNativeRun{run: run, bucket: snapshot.AdmissionBucket}
		nodes += snapshot.NodeCount
		return nil
	})
	return runs, hex.EncodeToString(digest.Sum(nil)), err
}

func readMongoFamilyNativeNodes(ctx context.Context, db *mongo.Database, run *domain.Run, snapshot runSnapshot,
	budget *int, writer *json.Encoder,
) error {
	if len(run.Nodes) != 0 || snapshot.NodeCount > 0 && !snapshot.HasNodeMap {
		return errors.New("MongoDB settled family native Run has embedded or invalid node evidence")
	}
	if snapshot.HasNodeMap {
		run.Nodes = make(map[string]*domain.NodeRun, snapshot.NodeCount)
	}
	query := options.Find().SetSort(bson.D{{Key: "position", Value: 1}}).SetLimit(int64(snapshot.NodeCount) + 1)
	rows, err := db.Collection(runEntries).Find(ctx, runKindFilter(run.ID, nodeEntry), query)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var node runEntry
		if len(rows.Current) > *budget || len(run.Nodes) == snapshot.NodeCount || rows.Decode(&node) != nil || decodeEntry(run, node) != nil {
			return errors.New("MongoDB settled family native Run nodes failed bounded readback")
		}
		*budget -= len(rows.Current)
		if err := writer.Encode([]byte(rows.Current)); err != nil {
			return err
		}
	}
	if rows.Err() != nil || len(run.Nodes) != snapshot.NodeCount {
		return errors.New("MongoDB settled family native Run has incomplete node evidence")
	}
	return nil
}

func readMongoFamilyNativeAttempts(ctx context.Context, db *mongo.Database, proof mysqlMongoFamilyProof,
	runs map[string]mongoFamilyNativeRun,
) (map[string]childRunReceipt, error) {
	attempts := make(map[string]childRunReceipt)
	err := walkMongoReverseDocuments(ctx, db, runChildren, bson.D{}, func(raw bson.Raw) error {
		var receipt childRunReceipt
		if err := bson.Unmarshal(raw, &receipt); err != nil {
			return errors.New("MongoDB settled family has an invalid native child attempt")
		}
		if proof.members[receipt.ChildID].RunID != "" || proof.members[receipt.ID.ParentID].RunID != "" || proof.members[receipt.WorkspaceID].RunID != "" {
			return errors.New("MongoDB settled family native attempt crosses the original archive boundary")
		}
		child := runs[receipt.ChildID]
		if child.run.ID == "" || child.bucket != "" || attempts[receipt.ChildID].ChildID != "" || !receipt.matchesNativeChild(child.run) {
			return errors.New("MongoDB settled family native child attempt has no exact Run identity")
		}
		if err := requireMongoReverseFields(raw, "native child attempt", "_id", "child_run_id", "workflow_id", "workspace_run_id", "project_id", "created_at"); err != nil {
			return err
		}
		id, ok := raw.Lookup("_id").DocumentOK()
		if !ok || requireMongoReverseFields(id, "native child attempt ID", "parent_run_id", "parent_node_id", "attempt") != nil {
			return errors.New("MongoDB settled family native child attempt has an invalid receipt key")
		}
		attempts[receipt.ChildID] = receipt
		return nil
	})
	return attempts, err
}

func readMongoFamilyNativeDispatches(ctx context.Context, db *mongo.Database, stage mysqlMongoVerifiedStage,
	originalKeys []dispatchID, attempts map[string]childRunReceipt,
) ([]dispatchCommand, error) {
	protected := slices.Concat(stage.proof.runIDs, slices.Collect(maps.Keys(attempts)))
	for _, dispatch := range stage.proof.families.dispatches {
		if dispatch.Disposition == "deleted" {
			protected = append(protected, dispatch.RunID)
		}
	}
	for _, name := range []string{dispatchCommands, dispatchKeys} {
		filter := bson.D{{Key: "run_id", Value: bson.D{{Key: "$in", Value: protected}}},
			{Key: "_id", Value: bson.D{{Key: "$nin", Value: originalKeys}}}}
		if err := db.Collection(name).FindOne(ctx, filter, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errors.New("MongoDB settled family has a foreign dispatch for an archived Run or native child")
		}
	}
	roots := make(map[string]bool)
	for _, receipt := range attempts {
		roots[receipt.WorkspaceID] = true
	}
	dispatches := make([]dispatchCommand, 0, len(roots))
	for _, rootID := range slices.Sorted(maps.Keys(roots)) {
		filter := bson.D{{Key: "run_id", Value: rootID}}
		var command, key dispatchCommand
		if db.Collection(dispatchCommands).FindOne(ctx, filter).Decode(&command) != nil ||
			db.Collection(dispatchKeys).FindOne(ctx, filter).Decode(&key) != nil || command != key ||
			command.RunID != rootID || command.ID.ProjectID != stage.ProjectID || command.ID.Key == "" ||
			!mongoMigrationSHA(command.Fingerprint) || command.AppliedAt.IsZero() {
			return nil, errors.New("MongoDB settled family native root lacks its exact dispatch command and key")
		}
		for _, name := range []string{dispatchCommands, dispatchKeys} {
			if count, err := db.Collection(name).CountDocuments(ctx, filter, options.Count().SetLimit(2)); err != nil || count != 1 {
				return nil, errors.New("MongoDB settled family native root has ambiguous dispatch ownership")
			}
		}
		dispatches = append(dispatches, command)
	}
	return dispatches, nil
}

func witnessMongoFamilyNativeAttempts(stage mysqlMongoVerifiedStage, verifiedStage, graphSHA string, runs map[string]mongoFamilyNativeRun,
	attempts map[string]childRunReceipt, dispatches []dispatchCommand,
) (MySQLMongoFamilyLineageReceipt, error) {
	var zero MySQLMongoFamilyLineageReceipt
	for _, item := range runs {
		run := item.run
		if run.ExecutionContext.ParentRunID != "" && attempts[run.ID].ChildID == "" {
			return zero, errors.New("MongoDB settled family native child is missing its attempt receipt")
		}
	}
	for _, item := range runs {
		run := item.run
		for nodeID, node := range run.Nodes {
			if node == nil || node.NodeID != nodeID {
				return zero, errors.New("MongoDB settled family native Run node has an invalid identity")
			}
			if node.ChildRunID != "" {
				attempt := attempts[node.ChildRunID]
				if attempt.ID.ParentID != run.ID || attempt.ID.NodeID != nodeID {
					return zero, errors.New("MongoDB settled family native Run has an unbound current child pointer")
				}
			}
		}
	}
	result := MySQLMongoFamilyLineageReceipt{Kind: "mysql-mongodb-settled-family-lineage", Version: 1, ProjectID: stage.ProjectID,
		VerifiedStageSHA256: verifiedStage, OriginalNativeSHA256: stage.NativeSHA256,
		OriginalRoots: stage.RootCount, OriginalChildren: stage.ChildCount}
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode([]string{verifiedStage, graphSHA}); err != nil {
		return zero, err
	}
	if err := writer.Encode(dispatches); err != nil {
		return zero, err
	}
	for _, childID := range slices.Sorted(maps.Keys(attempts)) {
		attempt := attempts[childID]
		child, parent := runs[childID].run, runs[attempt.ID.ParentID].run
		node := parent.Nodes[attempt.ID.NodeID]
		if node == nil || node.Attempt < attempt.ID.Attempt || !slices.ContainsFunc(parent.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
			return definition.ID == attempt.ID.NodeID && definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) == child.WorkflowID
		}) || !validMongoFamilyNativeAncestry(child, runs) {
			return zero, errors.New("MongoDB settled family native child attempt disagrees with its parent or workspace")
		}
		current := node.ChildRunID == childID
		if current {
			result.NativeCurrentChildren++
		} else {
			if !domain.TerminalRunStatus(child.Status) || node.ChildRunID != "" && attempts[node.ChildRunID].ID.Attempt <= attempt.ID.Attempt {
				return zero, errors.New("MongoDB settled family native detached child is live or not an earlier attempt")
			}
			result.NativeHistoricalChildren++
		}
		if err := writer.Encode(struct {
			Receipt       childRunReceipt
			ParentAttempt int
			Current       bool
		}{attempt, node.Attempt, current}); err != nil {
			return zero, err
		}
	}
	result.NativeLineageSHA256 = hex.EncodeToString(digest.Sum(nil))
	return result, nil
}

func validMongoFamilyNativeAncestry(child domain.Run, runs map[string]mongoFamilyNativeRun) bool {
	workflows := map[string]bool{child.WorkflowID: true}
	live := liveStatus(child.Status)
	for parentID := child.ExecutionContext.ParentRunID; parentID != ""; {
		ancestor := runs[parentID]
		run, scope := ancestor.run, ancestor.run.ExecutionContext
		if run.ID == "" || run.WorkflowID == "" || workflows[run.WorkflowID] || len(workflows) == maxSOPLineage ||
			run.IsWorkspace() || scope.ProjectID != child.ExecutionContext.ProjectID || live && !liveStatus(run.Status) {
			return false
		}
		if scope.ParentRunID == "" {
			return scope.ExecutionPinned && scope.ExecutionMode == domain.ExecutionModeRunner && scope.ExecutionRunnerID != "" &&
				scope.RunnerWorkspaceLayout == domain.RunnerWorkspaceLayoutShared && validFixedBucket(ancestor.bucket) &&
				(!live || run.AdmissionState == "held") && childMatchesWorkspace(run, child)
		}
		workflows[run.WorkflowID] = true
		parentID = scope.ParentRunID
	}
	return false
}
