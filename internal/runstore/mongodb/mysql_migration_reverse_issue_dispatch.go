// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func verifyMongoReverseOriginalIssueDispatch(ctx context.Context, target mongoMigrationTarget,
	original executionstorage.MySQLMongoProjectSnapshot, staged MySQLMongoProjectReceipt, nativeIssues *mongoReverseIssueHistory,
) (map[string][]byte, error) {
	if _, err := mysqlMongoProjectRoots(original); err != nil {
		return nil, err
	}
	proof, err := readMySQLMongoProof(ctx, target.journal, staged)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(proof.runIDs, reverseOriginalMongoRunIDs(original)) || staged.DispatchCount != len(original.Dispatches) {
		return nil, errors.New("MongoDB reverse original Run or dispatch roster differs from the exact forward proof")
	}
	if nativeIssues == nil {
		if err := verifyMySQLMongoIssueDispatchAnchors(ctx, target.execution, staged.ProjectID, original.IssueDispatchAnchors); err != nil {
			return nil, err
		}
	} else if staged.NativeIssueArchiveSHA256 == "" {
		return nil, errors.New("MongoDB reverse native Issue history requires its original BSON archive")
	}
	ledger, err := projectMySQLMongoIssueDispatch(staged.ProjectID, original.IssueDispatch)
	if err != nil {
		return nil, err
	}
	if err := checkMySQLMongoIssueDispatchReadback(ctx, target.execution, ledger); err != nil {
		return nil, err
	}
	if staged.NativeIssueArchiveSHA256 == "" {
		return nil, nil
	}
	archive := make(map[string][]byte, len(proof.issueArchive))
	for _, record := range proof.issueArchive {
		archive[record.ID.IssueID] = record.Data
	}
	return archive, nil
}

func mongoReverseOriginalIssue(current bson.Raw, archive map[string][]byte, nativeIssues *mongoReverseIssueHistory) (bson.Raw, error) {
	id, _ := current.Lookup("_id").StringValueOK()
	original, ok := archive[id]
	// The v2 baseline exports the original SQL Issue. Require the complete
	// current BSON to match before using its archived counterpart for hashing.
	changed := nativeIssues != nil && len(nativeIssues.byIssue[id]) != 0
	if id == "" || !ok || !changed && !bytes.Equal(current, original) {
		return nil, errors.New("MongoDB reverse export has an Issue change outside the original archived BSON")
	}
	return original, nil
}
