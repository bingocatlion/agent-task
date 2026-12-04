// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
)

// Task creation limits are shared by transports and native adapters.
const (
	MaxTaskBatch       = 500
	MaxTaskLinks       = 50
	MaxTaskLabels      = 32
	MaxTaskTitle       = 4096
	MaxTaskDescription = 65536
	MaxTaskBatchBytes  = 4 << 20
)

// singleTaskReceiptInput matches the original native PostgreSQL single-task
// command even when a caller now submits it through the batch entry point.
type singleTaskReceiptInput struct {
	TaskAccess
	RequestID, Change, Title, Description string
	Priority                              int
	HumanOnly                             bool
	Labels, DependsOn                     []string
}

func (in RuntimeTaskBatch) CreationReceiptFingerprint() (string, bool, error) {
	if len(in.Drafts) != 1 || in.Drafts[0].Ref != "task" || len(in.Drafts[0].DependsRefs) != 0 {
		return in.InputSHA256, false, nil
	}
	draft := in.Drafts[0]
	payload, err := json.Marshal(singleTaskReceiptInput{TaskAccess: in.TaskAccess, RequestID: in.RequestID, Change: in.Change,
		Title: draft.Title, Description: draft.Description, Priority: draft.Priority, HumanOnly: draft.HumanOnly,
		Labels: draft.Labels, DependsOn: draft.DependsOn})
	if err != nil {
		return "", true, err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), true, nil
}

// CreationInputDigest binds a ScyllaDB receipt to the full original batch.
func (in RuntimeTaskBatch) CreationInputDigest() (string, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func DecodeNativeTaskCreationReceipt(body []byte, single bool) ([]RuntimeTask, error) {
	var tasks []RuntimeTask
	if single {
		tasks = make([]RuntimeTask, 1)
		return tasks, json.Unmarshal(body, &tasks[0])
	}
	err := json.Unmarshal(body, &tasks)
	return tasks, err
}

var runtimeIdentifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

// ValidRuntimeIdentifier checks the identifier format used by native task catalogs.
func ValidRuntimeIdentifier(id string) bool { return runtimeIdentifier.MatchString(id) }

func taskBatchFault(code, message string) error { return &TaskClaimError{Code: code, Message: message} }

// ValidateRuntimeTaskBatch bounds native requests and rejects missing references and cycles.
func ValidateRuntimeTaskBatch(in RuntimeTaskBatch) error {
	if !ValidRuntimeIdentifier(in.Tenant) || !ValidRuntimeIdentifier(in.Project) || !ValidRuntimeIdentifier(in.RequestID) ||
		(in.Change != "" && !ValidRuntimeIdentifier(in.Change)) || len(in.Drafts) == 0 || len(in.Drafts) > MaxTaskBatch || in.Credential == "" {
		return taskBatchFault("VALIDATION", "Supply a valid project, request ID, and 1–500 tasks.")
	}
	if digest, err := hex.DecodeString(in.InputSHA256); err != nil || len(digest) != 32 {
		return taskBatchFault("VALIDATION", "A SHA-256 request fingerprint is required.")
	}
	byRef := make(map[string][]string, len(in.Drafts))
	var payloadBytes int
	for _, draft := range in.Drafts {
		if _, found := byRef[draft.Ref]; found || !ValidRuntimeIdentifier(draft.Ref) || strings.TrimSpace(draft.Title) == "" ||
			len(draft.Title) > MaxTaskTitle || len(draft.Description) > MaxTaskDescription ||
			len(draft.DependsOn)+len(draft.DependsRefs) > MaxTaskLinks || len(draft.Labels) > MaxTaskLabels {
			return taskBatchFault("VALIDATION", "Invalid task batch draft or dependency count.")
		}
		payloadBytes += len(draft.Title) + len(draft.Description) + len(draft.Ref)
		for _, label := range draft.Labels {
			if !ValidRuntimeIdentifier(label) {
				return taskBatchFault("VALIDATION", "Invalid task label.")
			}
			payloadBytes += len(label)
		}
		for _, prerequisite := range draft.DependsOn {
			if !ValidRuntimeIdentifier(prerequisite) {
				return taskBatchFault("VALIDATION", "Invalid prerequisite identifier.")
			}
			payloadBytes += len(prerequisite)
		}
		for _, ref := range draft.DependsRefs {
			payloadBytes += len(ref)
		}
		if payloadBytes > MaxTaskBatchBytes {
			return taskBatchFault("VALIDATION", "Task batch exceeds the size limit.")
		}
		byRef[draft.Ref] = draft.DependsRefs
	}
	active, complete := map[string]bool{}, map[string]bool{}
	var visit func(string) error
	visit = func(ref string) error {
		if active[ref] {
			return taskBatchFault("DEPENDENCY_CYCLE", "The dependency would create a cycle.")
		}
		if complete[ref] {
			return nil
		}
		prerequisites, found := byRef[ref]
		if !found {
			return taskBatchFault("VALIDATION", "A prerequisite reference is missing from the batch.")
		}
		active[ref] = true
		for _, next := range prerequisites {
			if err := visit(next); err != nil {
				return err
			}
		}
		delete(active, ref)
		complete[ref] = true
		return nil
	}
	for _, draft := range in.Drafts {
		if err := visit(draft.Ref); err != nil {
			return err
		}
	}
	return nil
}
