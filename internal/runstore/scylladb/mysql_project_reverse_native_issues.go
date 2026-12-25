// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

type scyllaReverseNativeIssueHistory struct {
	byIssue    map[string][]scyllaIssueDispatchReceipt
	byRun      map[string]scyllaIssueDispatchReceipt
	heads      map[string]ScyllaMySQLReverseNativeRow
	allowEmpty bool
}

type scyllaReverseIssueCoordinate struct {
	issue, entry string
	kind         int
}

type scyllaReverseIssueLink struct {
	link issueExecutionLink
	op   gocql.UUID
}

func newScyllaReverseNativeIssueHistory() *scyllaReverseNativeIssueHistory {
	return &scyllaReverseNativeIssueHistory{byIssue: make(map[string][]scyllaIssueDispatchReceipt),
		byRun: make(map[string]scyllaIssueDispatchReceipt), heads: make(map[string]ScyllaMySQLReverseNativeRow)}
}

func (codec *scyllaReverseCodec) readNativeIssueDispatches(anchors map[string]json.RawMessage) error {
	return codec.nativeIssues.readArchive(codec.original.Plan.ProjectID, codec.archive.byTable[issueContentTable], anchors)
}

func (history *scyllaReverseNativeIssueHistory) readArchive(project string, rows []ScyllaMySQLReverseNativeRow, anchors map[string]json.RawMessage) error {
	links := make(map[scyllaReverseIssueCoordinate]scyllaReverseIssueLink)
	for _, row := range rows {
		issue, entry := row.text("issue_id"), row.text("entry_id")
		kind := int(row.number("kind"))
		if anchors != nil && anchors[issue] == nil || row.text("project_id") != project {
			return errors.New("ScyllaDB reverse native Issue history is outside the frozen project anchors")
		}
		if kind == 0 {
			if entry != "" || history.heads[issue].Table != "" {
				return errIssueContentInvalid
			}
			history.heads[issue] = row
			continue
		}
		var op gocql.UUID
		if raw := row.cell("operation_id"); len(raw) == len(op) {
			copy(op[:], raw)
		}
		if op == (gocql.UUID{}) || !emptyScyllaIssueLinkColumns(row) {
			return errIssueContentInvalid
		}
		if kind == issueDispatchReceiptKind {
			receipt, err := decodeScyllaIssueDispatchReceipt(issue, entry, row.cell("payload"), op)
			if err != nil || receipt.State != issueDispatchPublished || receipt.Intent.ProjectID != project ||
				(receipt.Intent.Mode != "primary" && receipt.Intent.Mode != "rerun") ||
				history.byRun[receipt.Task.RunID].Task.ID != "" {
				return errors.New("ScyllaDB reverse history requires exact published manual Issue receipts")
			}
			encoded, err := json.Marshal(receipt)
			if err != nil || !bytes.Equal(encoded, row.cell("payload")) {
				return errors.New("ScyllaDB reverse history cannot account for all native Issue receipt fields")
			}
			history.byRun[receipt.Task.RunID] = receipt
			history.byIssue[issue] = append(history.byIssue[issue], receipt)
			continue
		}
		switch kind {
		case issueExecutionHistoryKind, issueExecutionTaskKind, issueDispatchLaneKind, issueDispatchPublicationKind:
			link, err := decodeIssueExecutionLink(issue, row.cell("payload"))
			key := scyllaReverseIssueCoordinate{issue, entry, kind}
			if err != nil || link.ProjectID != project || links[key].link.RunID != "" {
				return errIssueContentInvalid
			}
			encoded, err := json.Marshal(link)
			if err != nil || !bytes.Equal(encoded, row.cell("payload")) {
				return errIssueContentInvalid
			}
			links[key] = scyllaReverseIssueLink{link, op}
		default:
			return errors.New("ScyllaDB reverse history has unsupported or pending native Issue authority rows")
		}
	}
	if len(history.byRun) == 0 && !history.allowEmpty {
		return errors.New("ScyllaDB native Issue reverse format requires a settled native dispatch")
	}
	return history.verifyLinks(links)
}

func emptyScyllaIssueLinkColumns(row ScyllaMySQLReverseNativeRow) bool {
	for _, name := range []string{"issue_number", "revision", "created_ns", "images", "execution_links", "execution_pending", "dispatch_reservation", "deletion_state"} {
		if row.cell(name) != nil {
			return false
		}
	}
	return true
}

func (history *scyllaReverseNativeIssueHistory) verifyLinks(links map[scyllaReverseIssueCoordinate]scyllaReverseIssueLink) error {
	for issue, receipts := range history.byIssue {
		head := history.heads[issue]
		pending := head.cell("execution_pending")
		if head.Table == "" || head.number("execution_links") != int64(len(receipts)) || pending != nil && head.number("execution_pending") != 0 {
			return errors.New("ScyllaDB reverse history has unsettled or unrepresented native Issue executions")
		}
		slices.SortFunc(receipts, func(a, b scyllaIssueDispatchReceipt) int { return cmp.Compare(a.HeadRevision, b.HeadRevision) })
		var last int64
		for _, receipt := range receipts {
			if receipt.HeadRevision > math.MaxInt64-3 || head.number("revision") < receipt.HeadRevision+3 ||
				last != 0 && receipt.HeadRevision < last+3 {
				return errors.New("ScyllaDB reverse history cannot prove durable Issue dispatch order")
			}
			last = receipt.HeadRevision
			link := receipt.link()
			run := history.takeLink(links, scyllaReverseIssueCoordinate{issue, link.RunID, issueExecutionHistoryKind}, link)
			task := history.takeLink(links, scyllaReverseIssueCoordinate{issue, link.TaskID, issueExecutionTaskKind}, link)
			published := history.takeLink(links, scyllaReverseIssueCoordinate{issue, link.RunID, issueDispatchPublicationKind}, link)
			if run == (gocql.UUID{}) || run != task || published != receipt.operation || published == run {
				return errors.New("ScyllaDB reverse history is missing the exact native Issue Run, Task or publication link")
			}
			if receipt.Intent.Mode == "primary" {
				lane := history.takeLink(links, scyllaReverseIssueCoordinate{issue, receipt.Task.WorkflowID, issueDispatchLaneKind}, link)
				if lane == (gocql.UUID{}) || lane == run || lane == published {
					return errors.New("ScyllaDB reverse history cannot prove the native first-dispatch lane")
				}
			}
		}
	}
	if len(links) != 0 {
		return errors.New("ScyllaDB reverse history contains detached native Issue authority rows")
	}
	return nil
}

func (history *scyllaReverseNativeIssueHistory) takeLink(links map[scyllaReverseIssueCoordinate]scyllaReverseIssueLink,
	key scyllaReverseIssueCoordinate, want issueExecutionLink,
) gocql.UUID {
	row := links[key]
	if row.link != want {
		return gocql.UUID{}
	}
	delete(links, key)
	return row.op
}

func (codec *scyllaReverseCodec) nativeIssueReceipt(runID string) (scyllaIssueDispatchReceipt, bool) {
	if codec.nativeIssues == nil {
		return scyllaIssueDispatchReceipt{}, false
	}
	receipt, found := codec.nativeIssues.byRun[runID]
	return receipt, found
}

func validateScyllaReverseNativeIssueRun(receipt scyllaIssueDispatchReceipt, command runCommand) bool {
	run := command.run
	ctx := run.ExecutionContext
	return receipt.matchesRun(run) && issueExecutionLinkFor(command) == receipt.link() &&
		ctx.ScheduleJobID == "" && ctx.SharedScheduleID == "" && reflect.DeepEqual(receipt.Task.Repository, run.Repository) &&
		settledIssueTaskStatusForScyllaReverse(issuestore.TaskStatusFromRun(run.Status)) &&
		!run.UpdatedAt.Before(receipt.Task.UpdatedAt)
}

func settledIssueTaskStatusForScyllaReverse(status string) bool {
	return status == "completed" || status == "failed" || status == "cancelled"
}

func (codec *scyllaReverseCodec) importedNativeIssueHistory(issueID string) (scyllaImportedIssueHistory, error) {
	var attempts []executionstorage.MySQLIssueDispatchAttempt
	tasks := make(map[string]domain.Task)
	for _, attempt := range codec.original.IssueDispatch.Attempts {
		if attempt.IssueID == issueID {
			attempts = append(attempts, attempt)
		}
	}
	for _, original := range codec.original.IssueDispatch.Tasks {
		if original.IssueID != issueID {
			continue
		}
		var task domain.Task
		if err := json.Unmarshal(original.Payload, &task); err != nil {
			return scyllaImportedIssueHistory{}, err
		}
		tasks[task.ID] = task
	}
	return validateImportedIssueHistory(attempts, tasks)
}

func scyllaReverseManualIssueOperation(receipt scyllaIssueDispatchReceipt, at time.Time) domain.IssueOperation {
	detail := "触发 LOOP"
	if receipt.Intent.Mode == "rerun" {
		detail = "重新运行 LOOP"
	}
	return domain.IssueOperation{At: at, ActorUserID: receipt.Intent.ActorID, Action: "dispatch", Detail: detail}
}
