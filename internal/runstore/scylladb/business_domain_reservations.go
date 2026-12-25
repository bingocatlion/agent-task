// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"agentflow/internal/apperr"

	"github.com/gocql/gocql"
)

const businessDomainAssignmentReservation = 3

var errBusinessDomainReservation = apperr.New(apperr.Conflict, "业务域存在其他归属调整或已停用")

func assignmentRead(session *gocql.Session, ctx context.Context, query string, args ...any) *gocql.Query {
	return session.QueryWithContext(ctx, query, args...).Consistency(gocql.LocalSerial).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func assignmentCAS(session *gocql.Session, ctx context.Context, query string, args ...any) (bool, error) {
	return session.QueryWithContext(ctx, query, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
}

func newBusinessCatalogBatch(session *gocql.Session, ctx context.Context) *gocql.Batch {
	batch := session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	return batch
}

func applyBusinessCatalogBatch(session *gocql.Session, batch *gocql.Batch) (bool, error) {
	applied, rows, err := session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	return applied, err
}

func (r *BusinessDomainsRepo) assignmentReservation(ctx context.Context, id string, payload []byte) (held, found bool, err error) {
	var recorded []byte
	query := "SELECT payload,active FROM " + r.table + " WHERE catalog=? AND entry_kind=? AND entry_key=?"
	err = assignmentRead(r.session, ctx, query, businessDomainPartition, businessDomainAssignmentReservation, id).Scan(&recorded, &held)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if !bytes.Equal(recorded, payload) {
		return false, true, errBusinessDomainChanged
	}
	return held, true, nil
}

func (r *BusinessDomainsRepo) reserveAssignment(ctx context.Context, request BusinessDomainAssignmentRequest) error {
	if request.TargetID == "" {
		return nil
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	held, found, err := r.assignmentReservation(ctx, request.reservationID(), payload)
	if err != nil || held {
		return err
	}
	if found {
		return errBusinessDomainReservation
	}
	batch := newBusinessCatalogBatch(r.session, ctx)
	batch.Query("UPDATE "+r.table+" SET assignment_reservation=? WHERE catalog=? AND entry_kind=? AND entry_key=? IF active=true AND assignment_reservation=null",
		payload, businessDomainPartition, businessDomainEntry, request.TargetID)
	batch.Query("INSERT INTO "+r.table+" (catalog,entry_kind,entry_key,payload,active) VALUES (?,?,?,?,true) IF NOT EXISTS",
		businessDomainPartition, businessDomainAssignmentReservation, request.reservationID(), payload)
	applied, err := applyBusinessCatalogBatch(r.session, batch)
	if applied && err == nil {
		return nil
	}
	held, _, readErr := r.assignmentReservation(ctx, request.reservationID(), payload)
	if readErr == nil && held {
		return nil
	}
	if err != nil || readErr != nil {
		return errors.Join(errBusinessDomainState, err, readErr)
	}
	return errBusinessDomainReservation
}

// finishAssignment is only called after the project write is durably terminal.
// A tombstone row also covers abort-before-reserve, so an arbitrarily delayed
// reserve cannot recreate a lock after the project has moved on.
func (r *BusinessDomainsRepo) finishAssignment(ctx context.Context, request BusinessDomainAssignmentRequest) error {
	if request.TargetID == "" {
		return nil
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	for range maxProjectCASAttempts {
		held, found, err := r.assignmentReservation(ctx, request.reservationID(), payload)
		if err != nil || found && !held {
			return err
		}
		var applied bool
		if !found {
			applied, err = assignmentCAS(r.session, ctx, "INSERT INTO "+r.table+" (catalog,entry_kind,entry_key,payload,active) VALUES (?,?,?,?,false) IF NOT EXISTS",
				businessDomainPartition, businessDomainAssignmentReservation, request.reservationID(), payload)
		} else {
			batch := newBusinessCatalogBatch(r.session, ctx)
			batch.Query("UPDATE "+r.table+" SET assignment_reservation=null WHERE catalog=? AND entry_kind=? AND entry_key=? IF assignment_reservation=?",
				businessDomainPartition, businessDomainEntry, request.TargetID, payload)
			batch.Query("UPDATE "+r.table+" SET active=false WHERE catalog=? AND entry_kind=? AND entry_key=? IF payload=? AND active=true",
				businessDomainPartition, businessDomainAssignmentReservation, request.reservationID(), payload)
			applied, err = applyBusinessCatalogBatch(r.session, batch)
		}
		if applied && err == nil {
			return nil
		}
		if err != nil {
			held, found, readErr := r.assignmentReservation(ctx, request.reservationID(), payload)
			if readErr == nil && found && !held {
				return nil
			}
			return errors.Join(errBusinessDomainState, err, readErr)
		}
	}
	return errBusinessDomainState
}
