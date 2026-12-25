// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	issueDispatchAttempts = "execution_issue_dispatch_attempts"
	issueDispatchTasks    = "execution_issue_dispatch_tasks"
)

var mysqlMongoIssueDispatchCollections = []string{issueDispatchAttempts, issueDispatchTasks}

func mysqlMongoIssueDispatchCollection(name string) bool {
	return name == issueDispatchAttempts || name == issueDispatchTasks
}

type issueDispatchAttemptID struct {
	TaskID     string `bson:"task_id"`
	Generation int64  `bson:"generation"`
}

// Historical SQL outcomes and original reservation payloads are append-only.
// Their exact timestamps and JSON bytes must survive BSON Date precision.
type issueDispatchAttemptDoc struct {
	ID            issueDispatchAttemptID `bson:"_id"`
	IssueID       string                 `bson:"issue_id"`
	ProjectID     string                 `bson:"project_id"`
	WorkflowID    string                 `bson:"workflow_id"`
	State         string                 `bson:"state"`
	RunID         string                 `bson:"run_id"`
	Reason        string                 `bson:"reason"`
	FinishedAt    string                 `bson:"finished_at"`
	IssueSequence int64                  `bson:"issue_sequence"`
	ActorID       int64                  `bson:"actor_id"`
	Reservation   []byte                 `bson:"reservation"`
}

type issueDispatchTaskDoc struct {
	ID            string `bson:"_id"`
	IssueID       string `bson:"issue_id"`
	ProjectID     string `bson:"project_id"`
	WorkflowID    string `bson:"workflow_id"`
	RunID         string `bson:"run_id"`
	Status        string `bson:"status"`
	Generation    int64  `bson:"generation"`
	IssueSequence int64  `bson:"issue_sequence"`
	Payload       []byte `bson:"payload"`
	CreatedAt     string `bson:"created_at"`
	UpdatedAt     string `bson:"updated_at"`
}

func (doc issueDispatchTaskDoc) task() (domain.Task, error) {
	var task domain.Task
	if err := json.Unmarshal(doc.Payload, &task); err != nil || doc.ID == "" || doc.IssueID == "" ||
		doc.ProjectID == "" || doc.WorkflowID == "" || task.ID != doc.ID || task.IssueID != doc.IssueID ||
		task.WorkflowID != doc.WorkflowID || task.RunID != doc.RunID || task.Status != doc.Status ||
		task.DispatchGeneration != doc.Generation || task.CreatedAt.IsZero() {
		return domain.Task{}, errors.New("MongoDB historical Issue dispatch Task has inconsistent identity")
	}
	return task, nil
}

type mysqlMongoNativeIssueDispatch struct {
	attempts []issueDispatchAttemptDoc
	tasks    []issueDispatchTaskDoc
}

func projectMySQLMongoIssueDispatch(projectID string, ledger executionstorage.MySQLIssueDispatchLedger) (mysqlMongoNativeIssueDispatch, error) {
	var result mysqlMongoNativeIssueDispatch
	latest := make(map[string]issueDispatchAttemptDoc, len(ledger.Tasks))
	for _, attempt := range ledger.Attempts {
		outcome, err := time.Parse(time.RFC3339Nano, attempt.FinishedAt)
		if err != nil || outcome.IsZero() || attempt.ProjectID != projectID || attempt.State == "reserved" {
			return mysqlMongoNativeIssueDispatch{}, errors.New("MongoDB migration requires a settled Issue dispatch attempt with its exact project and timestamp")
		}
		doc := issueDispatchAttemptDoc{
			ID:      issueDispatchAttemptID{TaskID: attempt.TaskID, Generation: attempt.Generation},
			IssueID: attempt.IssueID, ProjectID: attempt.ProjectID, WorkflowID: attempt.WorkflowID,
			State: attempt.State, RunID: attempt.RunID, Reason: attempt.Reason, FinishedAt: attempt.FinishedAt,
			IssueSequence: attempt.IssueSequence, ActorID: attempt.ActorID, Reservation: attempt.Reservation,
		}
		if previous, ok := latest[attempt.TaskID]; ok && previous.ID.Generation >= attempt.Generation {
			return mysqlMongoNativeIssueDispatch{}, errors.New("MongoDB migration Issue dispatch attempts are out of generation order")
		}
		latest[attempt.TaskID] = doc
		result.attempts = append(result.attempts, doc)
	}
	for _, task := range ledger.Tasks {
		attempt, found := latest[task.ID]
		if !found || task.IssueID != attempt.IssueID || task.RunID != attempt.RunID || task.CreatedAt.IsZero() || task.UpdatedAt.Before(task.CreatedAt) {
			return mysqlMongoNativeIssueDispatch{}, errors.New("MongoDB migration Issue dispatch Task differs from the last attempt")
		}
		doc := issueDispatchTaskDoc{
			ID: task.ID, IssueID: task.IssueID, ProjectID: attempt.ProjectID, WorkflowID: attempt.WorkflowID,
			RunID: task.RunID, Status: task.Status, Generation: attempt.ID.Generation, IssueSequence: attempt.IssueSequence,
			Payload: task.Payload, CreatedAt: task.CreatedAt.UTC().Format(time.RFC3339Nano), UpdatedAt: task.UpdatedAt.UTC().Format(time.RFC3339Nano),
		}
		if _, err := doc.task(); err != nil {
			return mysqlMongoNativeIssueDispatch{}, err
		}
		result.tasks = append(result.tasks, doc)
	}
	return result, nil
}

func verifyMySQLMongoIssueDispatchAnchors(ctx context.Context, db *mongo.Database, projectID string,
	anchors []executionstorage.MySQLIssueDispatchAnchor,
) error {
	maxNumber := 0
	for _, expected := range anchors {
		var doc issueDoc
		err := db.Collection(issueEntries).FindOne(ctx, idFilter(expected.ID)).Decode(&doc)
		if !expected.Exists && errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil || !expected.Exists || doc.Deleting || doc.ProjectID != projectID {
			return errors.New("MongoDB migration candidate Issue scope differs from MySQL")
		}
		issue, err := doc.issue()
		if err != nil || issue.LatestTaskID != expected.LatestTaskID || !sameMySQLMongoJSON(expected.Payload, doc.Payload) ||
			!issueDispatchAnchorMatches(expected, issue) || len(doc.Images) != 0 {
			return errors.New("MongoDB migration candidate Issue authority or current Task differs from MySQL")
		}
		maxNumber = max(maxNumber, issue.Number)
	}
	var counter struct {
		Value int `bson:"value"`
	}
	err := db.Collection(issueCounters).FindOne(ctx, idFilter(projectID)).Decode(&counter)
	if maxNumber == 0 && errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil || maxNumber == 0 || counter.Value != maxNumber {
		return errors.New("MongoDB migration candidate Issue number counter differs from its original scope")
	}
	return nil
}

func issueDispatchAnchorMatches(anchor executionstorage.MySQLIssueDispatchAnchor, issue domain.Issue) bool {
	var original domain.Issue
	return json.Unmarshal(anchor.Payload, &original) == nil && original.ID == anchor.ID && original.ID == issue.ID &&
		original.ProjectID == issue.ProjectID && original.LatestTaskID == issue.LatestTaskID && original.AssigneeUserID == issue.AssigneeUserID
}

type mysqlMongoIssueDispatchProof struct {
	originalIssueID string
	history         executionstorage.MySQLMongoProjectHistory
	issueArchive    []mysqlMongoOriginalIssueBSON
	ledger          executionstorage.MySQLIssueDispatchLedger
	anchors         []executionstorage.MySQLIssueDispatchAnchor
	runIDs          []string
	families        mysqlMongoFamilyProof
}

func verifyMySQLMongoIssueDispatchProof(ctx context.Context, target mongoMigrationTarget, receipt MySQLMongoProjectReceipt,
	proof mysqlMongoIssueDispatchProof,
) error {
	db := target.execution
	families := receipt.Version == executionstorage.MySQLMongoSettledFamilyExportVersion
	if receipt.Version == executionstorage.MySQLMongoProjectExportVersion || families {
		if target.catalogVersion == mysqlMongoLegacyCatalogVersion {
			return nil
		}
		for _, name := range mysqlMongoIssueDispatchCollections {
			if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(name)); err != nil {
				return fmt.Errorf("MongoDB migration v%d candidate has unexpected Issue dispatch history", receipt.Version)
			}
		}
		if families {
			return proof.families.verifyNative(ctx, db, receipt, proof.runIDs)
		}
		return nil
	}
	if err := proof.checkIssueSequences(); err != nil {
		return err
	}
	if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(issueDispatchReceipts)); err != nil {
		return errors.New("MongoDB migration staged Issue history unexpectedly contains a keyed command receipt")
	}
	if err := verifyMySQLMongoIssueDispatchRuns(ctx, db, proof.runIDs); err != nil {
		return err
	}
	if err := verifyMySQLMongoIssueDispatchAnchors(ctx, db, receipt.ProjectID, proof.anchors); err != nil {
		return err
	}
	ledger, err := projectMySQLMongoIssueDispatch(receipt.ProjectID, proof.ledger)
	if err != nil {
		return err
	}
	for _, entry := range []struct {
		collection string
		count      int
	}{{issueDispatchAttempts, len(ledger.attempts)}, {issueDispatchTasks, len(ledger.tasks)}} {
		count, err := db.Collection(entry.collection).CountDocuments(ctx, bson.D{})
		if err != nil || count != int64(entry.count) {
			return errors.New("MongoDB migration native Issue dispatch coverage differs from the source proof")
		}
	}
	return checkMySQLMongoIssueDispatchReadback(ctx, db, ledger)
}

func verifyMySQLMongoIssueDispatchRuns(ctx context.Context, db *mongo.Database, ids []string) error {
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(len(ids)) + 1)
	rows, err := db.Collection(runSnapshots).Find(ctx, bson.D{}, opts)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for _, id := range ids {
		var doc struct {
			ID string `bson:"_id"`
		}
		if !rows.Next(ctx) || rows.Decode(&doc) != nil || doc.ID != id {
			return errors.New("MongoDB migration native Run roster differs from the Issue dispatch source proof")
		}
	}
	if rows.Next(ctx) || rows.Err() != nil {
		return errors.New("MongoDB migration native Run roster differs from the Issue dispatch source proof")
	}
	return nil
}

func (proof mysqlMongoIssueDispatchProof) checkIssueSequences() error {
	sequences := make(map[string]int64)
	for _, attempt := range proof.ledger.Attempts {
		sequences[attempt.IssueID] = max(sequences[attempt.IssueID], attempt.IssueSequence)
	}
	seen := make(map[string]bool, len(proof.anchors))
	for _, anchor := range proof.anchors {
		if seen[anchor.ID] || anchor.IssueSequence != sequences[anchor.ID] {
			return errors.New("MongoDB migration Issue dispatch proof has conflicting Issue sequences")
		}
		seen[anchor.ID] = true
		delete(sequences, anchor.ID)
	}
	if len(sequences) != 0 {
		return errors.New("MongoDB migration Issue dispatch proof lacks an original Issue anchor")
	}
	return nil
}

func (proof *mysqlMongoIssueDispatchProof) collect(row executionstorage.MySQLMongoProofRow) error {
	switch row.Kind {
	case "issue_dispatch_attempt":
		var attempt executionstorage.MySQLIssueDispatchAttempt
		raw, err := readMySQLMongoIssueDispatchProofRow(row, &attempt)
		if err != nil || row.ID != strconv.Itoa(len(attempt.TaskID))+":"+attempt.TaskID+":"+strconv.FormatInt(attempt.Generation, 10) ||
			!sameMySQLMongoJSON(raw, attempt.Reservation) {
			return errors.New("invalid MySQL Issue dispatch attempt proof")
		}
		attempt.Reservation = raw
		proof.ledger.Attempts = append(proof.ledger.Attempts, attempt)
	case "issue_dispatch_task":
		var task executionstorage.MySQLIssueDispatchTask
		raw, err := readMySQLMongoIssueDispatchProofRow(row, &task)
		if err != nil || row.ID != task.ID || !sameMySQLMongoJSON(raw, task.Payload) {
			return errors.New("invalid MySQL Issue dispatch Task proof")
		}
		task.Payload = raw
		proof.ledger.Tasks = append(proof.ledger.Tasks, task)
	case "issue_dispatch_anchor":
		var anchor executionstorage.MySQLIssueDispatchAnchor
		raw, err := readMySQLMongoIssueDispatchProofRow(row, &anchor)
		if err != nil || row.ID != anchor.ID || anchor.ID == "" || anchor.Exists && !sameMySQLMongoJSON(raw, anchor.Payload) ||
			!anchor.Exists && (len(raw) != 0 || len(anchor.Payload) != 0 && string(anchor.Payload) != "null") {
			return errors.New("invalid MySQL Issue dispatch anchor proof")
		}
		anchor.Payload = raw
		proof.anchors = append(proof.anchors, anchor)
	}
	return nil
}

func readMySQLMongoIssueDispatchProofRow(row executionstorage.MySQLMongoProofRow, dest any) ([]byte, error) {
	var values []json.RawMessage
	var raw []byte
	if err := json.Unmarshal(row.Encoded, &values); err != nil || len(values) != 2 ||
		json.Unmarshal(values[0], dest) != nil || json.Unmarshal(values[1], &raw) != nil {
		return nil, errors.New("invalid versioned MySQL Issue dispatch proof tuple")
	}
	return raw, nil
}

func (doc issueDispatchTaskDoc) matchesRun(run domain.Run) bool {
	return doc.RunID != "" && run.ID == doc.RunID && run.WorkflowID == doc.WorkflowID && !run.IsWorkspace() && domain.TerminalRunStatus(run.Status) &&
		run.ExecutionContext.ParentRunID == "" && run.ExecutionContext.IssueID == doc.IssueID &&
		run.ExecutionContext.TaskID == doc.ID && run.ExecutionContext.ProjectID == doc.ProjectID
}

func writeMySQLMongoIssueDispatch(ctx context.Context, db *mongo.Database, ledger mysqlMongoNativeIssueDispatch) error {
	for _, attempt := range ledger.attempts {
		if _, err := db.Collection(issueDispatchAttempts).InsertOne(ctx, attempt); err != nil {
			return classifyMySQLMongoWrite(err)
		}
	}
	for _, task := range ledger.tasks {
		if _, err := db.Collection(issueDispatchTasks).InsertOne(ctx, task); err != nil {
			return classifyMySQLMongoWrite(err)
		}
	}
	return nil
}

func checkMySQLMongoIssueDispatchReadback(ctx context.Context, db *mongo.Database, ledger mysqlMongoNativeIssueDispatch) error {
	for _, attempt := range ledger.attempts {
		if err := checkMySQLMongoIssueDispatchDocument(ctx, db.Collection(issueDispatchAttempts), attempt.ID, attempt); err != nil {
			return err
		}
	}
	for _, task := range ledger.tasks {
		if err := checkMySQLMongoIssueDispatchDocument(ctx, db.Collection(issueDispatchTasks), task.ID, task); err != nil {
			return err
		}
		if task.RunID != "" {
			var snapshot runSnapshot
			if err := db.Collection(runSnapshots).FindOne(ctx, idFilter(task.RunID)).Decode(&snapshot); err != nil {
				return errors.New("MongoDB migration Issue dispatch Run is missing after staging")
			}
			run, err := snapshot.decodeHeader()
			if err != nil || !task.matchesRun(run) || snapshot.ParentRunID != "" || snapshot.WorkspaceRunID != "" ||
				snapshot.Access == nil || *snapshot.Access != *accessFieldsForRun(run.Kind, task.IssueID, run.ExecutionContext.ResponsibleUserID) {
				return errors.New("MongoDB migration Issue dispatch Task and Run differ after staging")
			}
		}
	}
	return nil
}

func checkMySQLMongoIssueDispatchDocument(ctx context.Context, collection *mongo.Collection, id, expected any) error {
	stored, err := collection.FindOne(ctx, idFilter(id)).Raw()
	want, encodeErr := bson.Marshal(expected)
	if err != nil || encodeErr != nil || !bytes.Equal(stored, want) {
		return errors.New("MongoDB migration original Issue dispatch document failed exact readback")
	}
	return nil
}
