// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func (codec *scyllaReverseCodec) collectRunnerEvidence(ctx context.Context) error {
	keyspace := codec.target.candidate.Administrator.Keyspace
	session := codec.target.runs.session
	accounts := &AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable)}
	runners := &RunnersRepo{session: session, registry: qualifiedTable(keyspace, runnerRegistryTable)}
	tasks := &RunnerTasksRepo{session: session, authority: qualifiedTable(keyspace, taskAuthorityTable)}
	queue := &FixedAdmissionQueue{session: session, table: qualifiedTable(keyspace, fixedAdmissionQueueTable)}
	wantRunners := make(map[string]bool)
	authorities := make(map[string]scyllaTaskRow)
	scriptSpans := make(map[string]scyllaReverseScriptSpan)
	for _, id := range codec.runIDs {
		command := codec.runs[id]
		runner := command.fixedAdmission.RunnerID
		wantRunners[runner] = true
		spans, _, err := scyllaReverseScriptSpans(*command.nativeScript)
		if err != nil {
			return err
		}
		cleanup := command.workspaceCleanup
		readTask := func(taskID string) (scyllaTaskRow, error) {
			if _, exists := authorities[taskID]; exists {
				return scyllaTaskRow{}, errors.New("ScyllaDB reverse history has a multiply referenced Runner task")
			}
			row, err := tasks.readTask(ctx, taskID, true)
			if err != nil || row.run != id || row.runner != runner || !row.terminal() || row.leaseExpired || row.completed <= 0 || row.owner != "" || row.lease != 0 {
				return scyllaTaskRow{}, errors.New("ScyllaDB reverse history could not prove a settled Runner task authority")
			}
			codec.requiresTextWidth("runner_tasks.id", row.id, 64)
			codec.requiresTextWidth("runner_tasks.runner_id", row.runner, 64)
			authorities[taskID] = row
			return row, nil
		}
		for _, span := range spans {
			row, err := readTask(span.taskID)
			if err != nil {
				return err
			}
			if !span.matchesTask(row) {
				return errors.New("ScyllaDB reverse history has a changed native Runner script receipt")
			}
			task, err := row.task()
			if err != nil {
				return err
			}
			if cleanup == nil {
				if !row.neverLeasedCancellation() || row.created != span.script.PreparedMS {
					return errors.New("ScyllaDB reverse history found an unproved never-leased Runner task")
				}
			} else if err := span.checkContinuedTask(command.run, row, task, *command.nativeScript, cleanup.WorkspaceIdentity); err != nil {
				return err
			}
			scriptSpans[span.taskID] = span
		}
		for _, past := range command.nativeScript.Reworks {
			actor := past.Decision
			login, _ := accountLogin(actor.Login)
			account, err := accounts.readAccount(ctx, actor.UserID, false)
			if err != nil || !codec.accounts[actor.UserID] || account.state != accountActive || login != account.canonical {
				return errors.New("ScyllaDB reverse history could not bind the rejection actor to the original MySQL account")
			}
		}
		if isChainTask(command.nativeScript.TaskID) {
			for _, gate := range reverseChainApprovals(*command.nativeScript, command.nativeApproval) {
				actor := gate.Decision.Approver
				login, _ := accountLogin(actor.Login)
				account, err := accounts.readAccount(ctx, actor.UserID, false)
				if err != nil || !codec.accounts[actor.UserID] || account.state != accountActive || login != account.canonical {
					return errors.New("ScyllaDB reverse history could not bind the Shell chain approver to the original MySQL account")
				}
			}
		}
		if cleanup != nil {
			if _, err := readTask(cleanup.TaskID); err != nil {
				return err
			}
			receipt, err := tasks.nativeWorkspaceCleanupReceipt(ctx, *cleanup)
			if err != nil || receipt != *cleanup.Receipt {
				return errors.New("ScyllaDB reverse history has a changed Runner workspace cleanup receipt")
			}
		}
		if current, found, err := queue.ReadTicket(ctx, runner, id); err != nil || !found || current != *command.fixedAdmission.Settled {
			return errors.New("ScyllaDB reverse history has an unsettled Runner queue ticket")
		}
	}
	if err := codec.checkRunnerRows(ctx, runners, wantRunners); err != nil {
		return err
	}
	if err := codec.checkAdmissionRows(ctx, queue, wantRunners); err != nil {
		return err
	}
	return codec.checkTaskRows(authorities, scriptSpans)
}

type reverseRunnerScope struct {
	runner, scope string
	bucket        int64
}

func (codec *scyllaReverseCodec) checkRunnerRows(ctx context.Context, runners *RunnersRepo, want map[string]bool) error {
	keyspaceProject := codec.original.Plan.ProjectID
	wantSessions := make(map[string]runnerRow)
	wantScopes := make(map[reverseRunnerScope]bool)
	if len(codec.archive.byTable[runnerRegistryTable]) != len(want) {
		return errors.New("ScyllaDB reverse history has detached Runner registrations")
	}
	for _, native := range codec.archive.byTable[runnerRegistryTable] {
		id := native.text("runner_id")
		row, err := runners.readRunnerRecord(ctx, id, true, true)
		if err != nil || !want[id] || row.state != runnerRegistryActive || row.cleanupPending || len(row.workerClaim) != 0 || !codec.accounts[row.ownerID] ||
			len(row.shares) > 1 || len(row.shares) == 1 && row.shares[0] != keyspaceProject {
			return errors.New("ScyllaDB reverse history found a Runner outside its exact settled project bindings")
		}
		for _, command := range codec.runs {
			if command.fixedAdmission.RunnerID == id && command.run.ExecutionContext.ResponsibleUserID != row.ownerID && len(row.shares) == 0 {
				return errors.New("ScyllaDB reverse history could not bind a Run to a Runner owner or project share")
			}
		}
		codec.requiresTextWidth("runners.id", row.id, 64)
		if row.hash != "" {
			wantSessions[row.hash] = row
		}
		bucket := int64(sha256.Sum256([]byte(id))[0]) % runnerInventoryBuckets
		wantScopes[reverseRunnerScope{id, runnerInventoryScope, bucket}] = true
		wantScopes[reverseRunnerScope{id, runnerOwnerScope(row.ownerID), 0}] = true
		if len(row.shares) == 1 {
			wantScopes[reverseRunnerScope{id, runnerProjectScope(keyspaceProject), 0}] = true
		}
	}
	for _, native := range codec.archive.byTable[runnerSessionTable] {
		hash := native.text("session_hash")
		row, ok := wantSessions[hash]
		if !ok || row.id != native.text("runner_id") || row.sessionGeneration != native.number("session_generation") {
			return errors.New("ScyllaDB reverse history has a detached Runner session authority")
		}
		delete(wantSessions, hash)
	}
	for _, native := range codec.archive.byTable[runnerByScopeTable] {
		key := reverseRunnerScope{native.text("runner_id"), native.text("scope"), native.number("bucket")}
		if !wantScopes[key] {
			return errors.New("ScyllaDB reverse history has a detached Runner scope projection")
		}
		delete(wantScopes, key)
	}
	if len(wantSessions)+len(wantScopes) != 0 {
		return errors.New("ScyllaDB reverse history is missing exact Runner session or scope evidence")
	}
	return nil
}

func (codec *scyllaReverseCodec) checkAdmissionRows(ctx context.Context, queue *FixedAdmissionQueue, runners map[string]bool) error {
	wantTickets := make(map[string]FixedAdmissionTicket)
	wantOperations := make(map[string]fixedAdmissionEvidence)
	queuedPerRunner := make(map[string]int64)
	for id, command := range codec.runs {
		evidence := command.fixedAdmission
		if evidence.Queued == nil || evidence.Held == nil {
			return errors.New("ScyllaDB reverse history has incomplete native admission receipts")
		}
		wantTickets[id] = *evidence.Settled
		queuedPerRunner[evidence.RunnerID]++
		var previous gocql.UUID
		for _, ticket := range []*FixedAdmissionTicket{evidence.Queued, evidence.Held, evidence.Settled} {
			wantOperations[ticket.OperationID.String()] = fixedAdmissionEvidence{Ticket: *ticket, PreviousOperationID: previous}
			previous = ticket.OperationID
		}
	}
	for _, native := range codec.archive.byTable[fixedAdmissionQueueTable] {
		id, runner := native.text("run_id"), native.text("runner_id")
		if !runners[runner] || native.number("sequence") != 0 {
			return errors.New("ScyllaDB reverse history has an unexpected native admission partition")
		}
		switch native.number("kind") {
		case fixedAdmissionHeadKind:
			head, err := queue.readHead(ctx, runner)
			if id != "" || err != nil || head.occupied != 0 || head.queued != 0 || head.sequence != queuedPerRunner[runner] {
				return errors.New("ScyllaDB reverse history has an unsettled Runner admission partition")
			}
			delete(queuedPerRunner, runner)
		case fixedAdmissionTicketKind:
			want, ok := wantTickets[id]
			if !ok || want.RunnerID != runner {
				return errors.New("ScyllaDB reverse history has a detached Runner admission ticket")
			}
			delete(wantTickets, id)
		case fixedAdmissionOperationKind:
			want, ok := wantOperations[id]
			stored, found, err := queue.readOperation(ctx, runner, want.Ticket.OperationID)
			if !ok || err != nil || !found || stored != want {
				return errors.New("ScyllaDB reverse history has an unmatched native admission operation")
			}
			delete(wantOperations, id)
		default:
			return errors.New("ScyllaDB reverse history has live or unsupported Runner queue records")
		}
	}
	if len(wantTickets)+len(wantOperations)+len(queuedPerRunner) != 0 {
		return errors.New("ScyllaDB reverse history is missing native admission receipts")
	}
	return nil
}

func (codec *scyllaReverseCodec) checkTaskRows(authorities map[string]scyllaTaskRow, scriptSpans map[string]scyllaReverseScriptSpan) error {
	taskRows := codec.archive.byTable[taskAuthorityTable]
	seen := make(map[string]bool)
	markers := make(map[string]int)
	events := make(map[string][]ScyllaMySQLReverseNativeRow)
	for _, native := range taskRows {
		id, cursor := native.text("task_id"), native.number("cursor")
		task, exists := authorities[id]
		if !exists {
			return errors.New("ScyllaDB reverse history found an unrecognized native Runner task")
		}
		switch {
		case cursor == 0:
			seen[id] = true
		case cursor < 0:
			if cursor < -int64(task.attempt)*domain.RunnerEventSequenceLimit || slices.ContainsFunc(native.Cells[2:], func(value []byte) bool { return value != nil }) {
				return errors.New("ScyllaDB reverse history found a malformed native Runner event marker")
			}
			markers[id]++
		case cursor > task.eventCursor:
			return errors.New("ScyllaDB reverse history found a task event outside its committed cursor")
		default:
			for i, column := range native.Columns[2:] {
				if column != "\"event_payload\"" && native.Cells[i+2] != nil {
					return errors.New("ScyllaDB reverse history found unsupported values on a Runner event row")
				}
			}
			events[id] = append(events[id], native)
		}
	}
	for id, task := range authorities {
		rows := events[id]
		if !seen[id] || len(rows) != markers[id] {
			return errors.New("ScyllaDB reverse history is missing native Runner authority or idempotency evidence")
		}
		var last int64
		command := codec.runs[task.run]
		span := scriptSpans[id]
		for _, native := range rows {
			cursor := native.number("cursor")
			last = max(last, cursor)
			if err := codec.addRunnerTimeline(command, task, span, cursor, native.cell("event_payload")); err != nil {
				return err
			}
		}
		if last != task.eventCursor {
			return errors.New("ScyllaDB reverse history cannot prove the native Runner event cursor")
		}
	}
	for _, table := range []string{taskByRunTable, taskCatalogTable} {
		indexed := make(map[string]bool)
		for _, row := range codec.archive.byTable[table] {
			id := row.text("task_id")
			task, exists := authorities[id]
			if !exists || indexed[id] || row.number("created_ms") != task.created ||
				table == taskByRunTable && row.text("run_id") != task.run ||
				table == taskCatalogTable && row.number("bucket") != int64(taskBucket(id)) {
				return errors.New("ScyllaDB reverse history has detached Runner task indexes")
			}
			indexed[id] = true
		}
		for id, task := range authorities {
			if indexed[id] {
				continue
			}
			// The preparing INSERT is v1. Cancellation can win the v2 CAS
			// before either concurrent routing hint is durable. A queued
			// task has both hints before its publication CAS.
			span, script := scriptSpans[id]
			if task.version != 2 || !script || !task.neverLeasedCancellation() ||
				!cancelledWithoutWorkspace(codec.runs[task.run]) || !span.matchesTask(task) {
				return errors.New("ScyllaDB reverse history is missing native Runner task indexes")
			}
		}
	}
	return nil
}

func decodeScyllaReverseTaskEvent(cursor int64, body []byte) (domain.RunnerTaskEvent, error) {
	var event domain.RunnerTaskEvent
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&event) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		event.Seq != cursor || event.Type == "" || event.Ts.IsZero() {
		return domain.RunnerTaskEvent{}, errors.New("ScyllaDB reverse history has an invalid native Runner event")
	}
	return event, nil
}

func (codec *scyllaReverseCodec) addRunnerTimeline(command runCommand, task scyllaTaskRow, span scyllaReverseScriptSpan, cursor int64, body []byte) error {
	event, err := decodeScyllaReverseTaskEvent(cursor, body)
	if err != nil {
		return err
	}
	return codec.addRunnerTimelineEvent(command, task, span, event)
}

func (codec *scyllaReverseCodec) addRunnerTimelineEvent(command runCommand, task scyllaTaskRow, span scyllaReverseScriptSpan, event domain.RunnerTaskEvent) error {
	cursor := event.Seq
	codec.requiresTextWidth("runner_task_events.task_id", task.id, 64)
	codec.requiresTextWidth("runner_task_events.type", event.Type, 32)
	if command.workspaceCleanup != nil && task.id == command.workspaceCleanup.TaskID {
		return nil // Cleanup events belong to the mandatory native evidence.
	}
	if span.taskID != task.id || cursor > span.cursor {
		return errors.New("ScyllaDB reverse history found Runner events outside their exact Shell attempt")
	}
	timeline := span.timeline(command.run)
	var table string
	var value any
	if log, ok := nativeRunnerLog(timeline, event); ok {
		table, value = "run_logs", log
	} else if telemetry, ok := nativeRunnerObservation(timeline, event); ok {
		table, value = "run_telemetry", telemetry
	} else {
		return fmt.Errorf("ScyllaDB reverse history has an unsupported Runner timeline event %q", event.Type)
	}
	codec.requiresTextWidth(table+".run_id", task.run, 64)
	codec.requiresTextWidth(table+".payload.id", timelineEventID(task.id, cursor), 0)
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return codec.add(table, map[string]any{"run_id": task.run, "seq": span.offset + cursor, "payload": json.RawMessage(payload)})
}
