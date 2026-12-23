// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type mysqlMongoFamilyProof struct {
	members    map[string]executionstorage.MySQLMongoFamilyMember
	dispatches []executionstorage.MySQLMongoDispatch
	issues     []string
}

func (proof *mysqlMongoFamilyProof) addMember(row executionstorage.MySQLMongoProofRow, version int) error {
	var fields []json.RawMessage
	var member executionstorage.MySQLMongoFamilyMember
	id, err := mysqlMongoProofRunID(row, version)
	if err != nil || json.Unmarshal(row.Encoded, &fields) != nil || len(fields) != 2 ||
		json.Unmarshal(fields[1], &member) != nil || member.RunID != id || member.RootID == "" ||
		(member.ParentRunID == "") != (member.ParentNodeID == "") ||
		member.QuotaParentRunID.Valid && member.QuotaParentRunID.String != member.ParentRunID {
		return errors.New("invalid original MySQL family member")
	}
	if proof.members == nil {
		proof.members = make(map[string]executionstorage.MySQLMongoFamilyMember)
	}
	if _, exists := proof.members[id]; exists {
		return errors.New("duplicate original MySQL family member")
	}
	proof.members[id] = member
	return nil
}

func (proof *mysqlMongoFamilyProof) addDispatch(row executionstorage.MySQLMongoProofRow) error {
	var fields []executionstorage.MySQLMongoDispatch
	if err := json.Unmarshal(row.Encoded, &fields); err != nil || len(fields) != 1 || fields[0].Key == "" || fields[0].Key != row.ID ||
		fields[0].CreatedAt.IsZero() || len(proof.dispatches) > 0 && fields[0].Key <= proof.dispatches[len(proof.dispatches)-1].Key {
		return errors.New("invalid original MySQL family dispatch")
	}
	proof.dispatches = append(proof.dispatches, fields[0])
	return nil
}

func (proof mysqlMongoFamilyProof) validate(receipt MySQLMongoProjectReceipt, runIDs []string) error {
	if len(proof.members) != len(runIDs) || len(proof.dispatches) != receipt.DispatchCount {
		return errors.New("MongoDB settled family roster differs from its receipt")
	}
	issues := make(map[string]bool)
	children := make(map[string][]string)
	var roots []string
	for _, id := range runIDs {
		member, ok := proof.members[id]
		if !ok {
			return errors.New("MongoDB settled family proof omits an original Run")
		}
		if member.IssueID != "" {
			issues[member.IssueID] = true
		}
		if member.ParentRunID == "" {
			if member.RootID != id || member.WorkspaceRunID != "" {
				return errors.New("MongoDB settled family root proof has a foreign workspace")
			}
			roots = append(roots, id)
		} else {
			parent := proof.members[member.ParentRunID]
			if parent.RootID != member.RootID || member.WorkspaceRunID != "" && member.WorkspaceRunID != member.RootID {
				return errors.New("MongoDB settled family child proof has a foreign parent or workspace")
			}
			children[member.ParentRunID] = append(children[member.ParentRunID], id)
		}
		for node, childID := range member.CurrentChildren {
			child := proof.members[childID]
			if node == "" || child.ParentRunID != id || child.ParentNodeID != node {
				return errors.New("MongoDB settled family current child proof disagrees with its ancestry")
			}
		}
	}
	if len(roots) != receipt.RootCount || len(runIDs)-len(roots) != receipt.ChildCount ||
		!slices.Equal(slices.Sorted(maps.Keys(issues)), proof.issues) {
		return errors.New("MongoDB settled family proof has inexact root, child or Issue coverage")
	}
	reachable := len(roots)
	for len(roots) > 0 {
		root := roots[len(roots)-1]
		roots = roots[:len(roots)-1]
		roots = append(roots, children[root]...)
		reachable += len(children[root])
	}
	if reachable != len(runIDs) {
		return errors.New("MongoDB settled family proof has detached or cyclic ancestry")
	}
	keyed := make(map[string]bool)
	first := ""
	for _, dispatch := range proof.dispatches {
		switch dispatch.Disposition {
		case "present":
			root := proof.members[dispatch.RunID]
			if root.RunID == "" || root.ParentRunID != "" || keyed[dispatch.RunID] || !mongoMigrationSHA(dispatch.Fingerprint) {
				return errors.New("MongoDB settled family dispatch does not bind one original root")
			}
			if first == "" {
				first = dispatch.RunID
			}
			keyed[dispatch.RunID] = true
		case "sealed":
			if dispatch.RunID != "" || dispatch.Fingerprint != "" {
				return errors.New("MongoDB settled family has invalid sealed dispatch evidence")
			}
		case "deleted":
			if dispatch.RunID == "" || proof.members[dispatch.RunID].RunID != "" || !mongoMigrationSHA(dispatch.Fingerprint) {
				return errors.New("MongoDB settled family has invalid deleted dispatch evidence")
			}
		default:
			return errors.New("MongoDB settled family has unknown dispatch disposition")
		}
	}
	if first != receipt.OriginalRunID {
		return errors.New("MongoDB settled family dispatch differs from its original keyed root")
	}
	return nil
}

func (proof mysqlMongoFamilyProof) verifyNative(ctx context.Context, db *mongo.Database, receipt MySQLMongoProjectReceipt, runIDs []string) error {
	if err := verifyMySQLMongoIssueDispatchRuns(ctx, db, runIDs); err != nil {
		return err
	}
	if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(runChildren)); err != nil {
		return errors.New("MongoDB offline settled family candidate contains native child attempt receipts")
	}
	if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(issueDispatchReceipts)); err != nil {
		return errors.New("MongoDB settled family candidate contains unrelated Issue dispatch commands")
	}
	for _, id := range proof.issues {
		if err := verifyMySQLMongoLinkedIssue(ctx, db, receipt.ProjectID, id); err != nil {
			return err
		}
	}
	repo := RunsRepo{db: db}
	for _, id := range runIDs {
		member := proof.members[id]
		var snapshot runSnapshot
		if err := db.Collection(runSnapshots).FindOne(ctx, idFilter(id)).Decode(&snapshot); err != nil ||
			snapshot.ParentRunID != member.ParentRunID || snapshot.WorkspaceRunID != member.WorkspaceRunID {
			return errors.New("MongoDB settled family native lineage projection differs from its original")
		}
		run, err := snapshot.decodeHeader()
		scope := run.ExecutionContext
		if err != nil || !domain.TerminalRunStatus(run.Status) || scope.ProjectID != receipt.ProjectID ||
			scope.ParentRunID != member.ParentRunID || scope.ParentNodeID != member.ParentNodeID || scope.WorkspaceRunID != member.WorkspaceRunID ||
			scope.ExecutionRunnerID != member.RunnerID || scope.RunnerWorkspaceLayout != member.WorkspaceLayout || scope.IssueID != member.IssueID {
			return errors.New("MongoDB settled family native Run identity differs from its original")
		}
		if err := repo.loadRunEntries(ctx, &run, snapshot, nodesOnly); err != nil {
			return errors.New("MongoDB settled family native nodes failed readback")
		}
		for node, child := range member.CurrentChildren {
			if run.Nodes[node] == nil || run.Nodes[node].ChildRunID != child {
				return errors.New("MongoDB settled family native current child differs from its original")
			}
		}
		for node, state := range run.Nodes {
			if state == nil || state.ChildRunID != member.CurrentChildren[node] {
				return errors.New("MongoDB settled family native Run has inexact current child evidence")
			}
		}
	}
	for _, original := range proof.dispatches {
		if _, err := readMySQLMongoOriginalDispatch(ctx, db, receipt.ProjectID, original); err != nil {
			return err
		}
	}
	for _, name := range []string{dispatchCommands, dispatchKeys} {
		count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
		if err != nil || count != int64(len(proof.dispatches)) {
			return errors.New("MongoDB settled family native dispatch coverage differs from its original")
		}
	}
	return nil
}
