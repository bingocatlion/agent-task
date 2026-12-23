// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	assignmentAuditRecord   = 1
	assignmentReceiptRecord = 2
	assignmentHistoryLimit  = 100
)

func assignmentEventKey(id int64) string { return fmt.Sprintf("%019d", id) }

func (r *BusinessDomainAssignmentsRepo) readAssignmentRecord(ctx context.Context, projectID string, kind int, key string) ([]byte, error) {
	var payload []byte
	query := "SELECT payload FROM " + r.history + " WHERE project_id=? AND entry_kind=? AND entry_key=?"
	err := assignmentRead(r.session, ctx, query, projectID, kind, key).Scan(&payload)
	return payload, err
}

func (r *BusinessDomainAssignmentsRepo) persistAssignmentRecord(ctx context.Context, projectID string, kind int, key string, payload []byte) error {
	query := "INSERT INTO " + r.history + " (project_id,entry_kind,entry_key,payload) VALUES (?,?,?,?) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, projectID, kind, key, payload)
	if applied && err == nil {
		return nil
	}
	observed, readErr := r.readAssignmentRecord(ctx, projectID, kind, key)
	if readErr == nil && bytes.Equal(observed, payload) {
		return nil
	}
	return errors.Join(errBusinessDomainState, err, readErr)
}

func (r *BusinessDomainAssignmentsRepo) assignmentReceipt(ctx context.Context, request BusinessDomainAssignmentRequest) (domain.BusinessDomainAssignment, bool, error) {
	var command businessDomainCommand
	payload, err := r.readAssignmentRecord(ctx, request.ProjectID, assignmentReceiptRecord, request.OperationID)
	if errors.Is(err, gocql.ErrNotFound) {
		return command.Event, false, nil
	}
	if err != nil {
		return command.Event, false, err
	}
	if json.Unmarshal(payload, &command) != nil || !validBusinessDomainCommand(command, request.ProjectID) || command.Phase == assignmentReserved {
		return domain.BusinessDomainAssignment{}, false, errBusinessDomainState
	}
	if command.Request != request || command.Phase == assignmentAborted {
		return domain.BusinessDomainAssignment{}, true, errProjectAssignmentConflict
	}
	return command.Event, true, nil
}

func (r *BusinessDomainAssignmentsRepo) finalizeAssignment(ctx context.Context, row businessDomainProject) error {
	command := row.command
	request := command.Request
	payload, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if command.Phase == assignmentCommitted {
		if err := r.persistAssignmentRecord(ctx, request.ProjectID, assignmentAuditRecord, assignmentEventKey(command.Event.ID), payload); err != nil {
			return err
		}
	}
	if err := r.persistAssignmentRecord(ctx, request.ProjectID, assignmentReceiptRecord, request.OperationID, payload); err != nil {
		return err
	}
	if err := r.domains.finishAssignment(ctx, request); err != nil {
		return err
	}
	_, err = r.writeAssignmentCommand(ctx, request.ProjectID, row, businessDomainCommand{})
	return err
}

// ProjectBusinessDomainHistory includes an acknowledged project change even
// while its append-only audit record is waiting to be archived. The caller
// must authorize the project read before calling this store method.
func (r *BusinessDomainAssignmentsRepo) ProjectBusinessDomainHistory(ctx context.Context, projectID string) ([]domain.BusinessDomainAssignment, error) {
	if !validProjectID(projectID) {
		return nil, apperr.New(apperr.Invalid, "项目标识无效")
	}
	row, err := r.readProject(ctx, projectID)
	if err != nil {
		return nil, err
	}
	query := "SELECT entry_key,payload FROM " + r.history + " WHERE project_id=? AND entry_kind=? LIMIT 100"
	iter := r.session.QueryWithContext(ctx, query, projectID, assignmentAuditRecord).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).Iter()
	result := make([]domain.BusinessDomainAssignment, 0, assignmentHistoryLimit)
	var key string
	var payload []byte
	for iter.Scan(&key, &payload) {
		var command businessDomainCommand
		if json.Unmarshal(payload, &command) != nil || !validBusinessDomainCommand(command, projectID) ||
			command.Phase != assignmentCommitted || assignmentEventKey(command.Event.ID) != key {
			return nil, errors.Join(errBusinessDomainState, iter.Close())
		}
		result = append(result, command.Event)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	if row.command.Phase == assignmentCommitted {
		event := row.command.Event
		index := slices.IndexFunc(result, func(item domain.BusinessDomainAssignment) bool { return item.ID <= event.ID })
		if index >= 0 && result[index].ID == event.ID {
			if !result[index].CreatedAt.Equal(event.CreatedAt) || result[index].FromDomainID != event.FromDomainID ||
				result[index].ToDomainID != event.ToDomainID || result[index].ActorID != event.ActorID || result[index].Reason != event.Reason {
				return nil, errBusinessDomainState
			}
		} else {
			if index < 0 {
				index = len(result)
			}
			result = slices.Insert(result, index, event)
		}
	}
	return result[:min(len(result), assignmentHistoryLimit)], nil
}
