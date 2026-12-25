// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	assignmentReserved  = "reserved"
	assignmentCommitted = "committed"
	assignmentAborted   = "aborted"
)

var errProjectAssignmentConflict = apperr.New(apperr.Conflict, "项目归属已变化或正在调整，请刷新后重试")

// BusinessDomainAssignmentRequest is an already authenticated execution
// command. OwnerOnly fences self-assignment against the current project row.
// Otherwise the caller must authorize the current platform administrator.
// OperationID is a stable UUID across retries of this exact request.
type BusinessDomainAssignmentRequest struct {
	ProjectID   string
	ExpectedID  string
	TargetID    string
	ActorID     int64
	Reason      string
	OwnerOnly   bool
	OperationID string
}

func (request BusinessDomainAssignmentRequest) reservationID() string {
	return request.ProjectID + ":" + request.OperationID
}

type businessDomainCommand struct {
	Request BusinessDomainAssignmentRequest
	Phase   string
	Event   domain.BusinessDomainAssignment
}

type businessDomainProject struct {
	owner, version     int64
	operation          gocql.UUID
	archived           time.Time
	settings           []byte
	repositoryTransfer string
	name               string
	currentDomain      string
	command            businessDomainCommand
}

type BusinessDomainAssignmentsRepo struct {
	session                       *gocql.Session
	domains                       *BusinessDomainsRepo
	projects, history, candidates string
}

func OpenBusinessDomainAssignmentsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*BusinessDomainAssignmentsRepo, error) {
	domains, err := OpenBusinessDomainsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if !domains.assignments {
		return nil, errors.New("ScyllaDB business domain assignment catalog upgrade has not been applied")
	}
	return &BusinessDomainAssignmentsRepo{session: session, domains: domains, projects: qualifiedTable(keyspace, projectTable),
		history: qualifiedTable(keyspace, businessDomainHistoryTable), candidates: qualifiedTable(keyspace, businessDomainProjectCandidatesTable)}, nil
}

func normalizeBusinessDomainAssignment(request BusinessDomainAssignmentRequest) (BusinessDomainAssignmentRequest, error) {
	id, err := gocql.ParseUUID(request.OperationID)
	request.Reason = strings.TrimSpace(request.Reason)
	if err != nil || id == (gocql.UUID{}) || request.ExpectedID == request.TargetID || !validBusinessDomainAssignmentFields(request) {
		return request, apperr.New(apperr.Invalid, "项目业务域归属请求无效")
	}
	request.OperationID = id.String()
	return request, nil
}

func validBusinessDomainAssignmentFields(request BusinessDomainAssignmentRequest) bool {
	return validProjectID(request.ProjectID) && request.ActorID > 0 && validOptionalBusinessDomainID(request.ExpectedID) &&
		validOptionalBusinessDomainID(request.TargetID) && utf8.ValidString(request.Reason) && utf8.RuneCountInString(request.Reason) <= 500
}

// SetProjectBusinessDomain adapts the existing project API to the durable
// ScyllaDB assignment command. An identical pending command keeps its original
// operation ID, so a retry can finish the transfer and audit write.
func (r *ProjectsRepo) SetProjectBusinessDomain(projectID, expectedID, targetID string, actorID int64, reason string, ownerOnly bool) error {
	if r.businessAssignments == nil {
		return errBusinessDomainState
	}
	request := BusinessDomainAssignmentRequest{ProjectID: projectID, ExpectedID: expectedID, TargetID: targetID,
		ActorID: actorID, Reason: strings.TrimSpace(reason), OwnerOnly: ownerOnly}
	if !validBusinessDomainAssignmentFields(request) {
		return apperr.New(apperr.Invalid, "项目业务域归属请求无效")
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.businessAssignments.readProject(ctx, projectID)
	if err != nil {
		return err
	}
	if expectedID == targetID {
		if row.command.Phase == assignmentReserved {
			return errProjectAssignmentConflict
		}
		return checkBusinessDomainAssignment(row, request)
	}
	request.OperationID = row.command.Request.OperationID
	if row.command.Request != request {
		id, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		request.OperationID = id.String()
	}
	_, err = r.businessAssignments.SetProjectBusinessDomain(ctx, request)
	return err
}

func (r *ProjectsRepo) ProjectBusinessDomainHistory(projectID string) ([]domain.BusinessDomainAssignment, error) {
	if r.businessAssignments == nil {
		return nil, errBusinessDomainState
	}
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	return r.businessAssignments.ProjectBusinessDomainHistory(ctx, projectID)
}

func validOptionalBusinessDomainID(id string) bool {
	return id == "" || id != "all" && id != "unclassified" && businessDomainIDPattern.MatchString(id)
}

func (r *BusinessDomainAssignmentsRepo) readProject(ctx context.Context, id string) (businessDomainProject, error) {
	var row businessDomainProject
	var payload []byte
	query := "SELECT owner_user_id,project_version,operation_id,archived_at,settings,repository_transfer,business_domain_command FROM " +
		r.projects + " WHERE project_id=?"
	err := assignmentRead(r.session, ctx, query, id).Scan(&row.owner, &row.version, &row.operation, &row.archived,
		&row.settings, &row.repositoryTransfer, &payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, apperr.New(apperr.NotFound, "项目不存在")
	}
	if err != nil {
		return row, err
	}
	var settings domain.Project
	if json.Unmarshal(row.settings, &settings) != nil || settings.ID != id || row.version <= 0 || row.operation == (gocql.UUID{}) {
		return row, errBusinessDomainState
	}
	row.name, row.currentDomain = settings.Name, settings.BusinessDomainID
	if len(payload) != 0 {
		if json.Unmarshal(payload, &row.command) != nil || !validBusinessDomainCommand(row.command, id) {
			return row, errBusinessDomainState
		}
	}
	return row, nil
}

func validBusinessDomainCommand(command businessDomainCommand, projectID string) bool {
	request, err := normalizeBusinessDomainAssignment(command.Request)
	if err != nil || request != command.Request || request.ProjectID != projectID {
		return false
	}
	switch command.Phase {
	case assignmentCommitted:
		event := command.Event
		return event.ID > 0 && event.ProjectID == projectID && event.FromDomainID == request.ExpectedID && event.ToDomainID == request.TargetID &&
			event.ActorID == request.ActorID && event.Reason == request.Reason && !event.CreatedAt.IsZero()
	case assignmentReserved, assignmentAborted:
		return command.Event == (domain.BusinessDomainAssignment{})
	default:
		return false
	}
}

func checkBusinessDomainAssignment(row businessDomainProject, request BusinessDomainAssignmentRequest) error {
	if request.OwnerOnly && (row.owner != request.ActorID || request.ExpectedID != "") {
		return apperr.New(apperr.Forbidden, "项目 Owner 或归属已变化，当前用户不能设置首次归属")
	}
	if row.currentDomain != request.ExpectedID || !row.archived.IsZero() || row.repositoryTransfer != "" {
		return errProjectAssignmentConflict
	}
	return nil
}

// SetProjectBusinessDomain publishes the assignment at the project CAS. Its
// durable marker makes both the audit write and releasing the target retryable.
func (r *BusinessDomainAssignmentsRepo) SetProjectBusinessDomain(ctx context.Context, proposed BusinessDomainAssignmentRequest) (domain.BusinessDomainAssignment, error) {
	var empty domain.BusinessDomainAssignment
	request, err := normalizeBusinessDomainAssignment(proposed)
	if err != nil {
		return empty, err
	}
	for range 2 * maxProjectCASAttempts {
		row, err := r.readProject(ctx, request.ProjectID)
		if err != nil {
			return empty, err
		}
		current := row.command
		if current.Phase != "" && current.Phase != assignmentReserved {
			if err := r.finalizeAssignment(ctx, row); err != nil {
				return empty, err
			}
			continue
		}
		if current.Request != request {
			prior, found, err := r.assignmentReceipt(ctx, request)
			if err != nil || found {
				return prior, err
			}
		}
		if current.Phase == "" {
			if err := checkBusinessDomainAssignment(row, request); err != nil {
				return empty, err
			}
			_, err = r.writeAssignmentCommand(ctx, request.ProjectID, row, businessDomainCommand{Request: request, Phase: assignmentReserved})
			if err != nil {
				return empty, err
			}
			continue
		}
		if current.Request != request {
			return empty, errProjectAssignmentConflict
		}
		if err := r.advanceAssignment(ctx, row); err != nil {
			return empty, err
		}
	}
	return empty, errProjectAssignmentConflict
}

func (r *BusinessDomainAssignmentsRepo) advanceAssignment(ctx context.Context, row businessDomainProject) error {
	request := row.command.Request
	authorityErr := checkBusinessDomainAssignment(row, request)
	var reservationErr error
	if authorityErr == nil {
		reservationErr = r.domains.reserveAssignment(ctx, request)
		if reservationErr != nil && !errors.Is(reservationErr, errBusinessDomainReservation) {
			return reservationErr
		}
	}
	if authorityErr != nil || reservationErr != nil {
		_, err := r.writeAssignmentCommand(ctx, request.ProjectID, row, businessDomainCommand{Request: request, Phase: assignmentAborted})
		return err
	}
	if request.TargetID != "" {
		query := "INSERT INTO " + r.candidates + " (domain_id,project_id) VALUES (?,?)"
		if err := r.session.QueryWithContext(ctx, query, request.TargetID, request.ProjectID).Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
			return err
		}
	}
	command := businessDomainCommand{Request: request, Phase: assignmentCommitted, Event: domain.BusinessDomainAssignment{
		ID: row.version + 1, ProjectID: request.ProjectID, FromDomainID: request.ExpectedID, ToDomainID: request.TargetID,
		ActorID: request.ActorID, Reason: request.Reason, CreatedAt: time.Now().UTC(),
	}}
	_, err := r.writeAssignmentCommand(ctx, request.ProjectID, row, command)
	return err
}

// RecoverProjectBusinessDomain fences an abandoned reservation or resumes
// terminal bookkeeping. Recovery never publishes a reserved assignment on an
// actor's behalf. Callers must authorize maintenance of the project.
func (r *BusinessDomainAssignmentsRepo) RecoverProjectBusinessDomain(ctx context.Context, projectID, operationID string) error {
	id, err := gocql.ParseUUID(operationID)
	if !validProjectID(projectID) || err != nil || id == (gocql.UUID{}) {
		return apperr.New(apperr.Invalid, "项目或操作标识无效")
	}
	for range maxProjectCASAttempts {
		row, err := r.readProject(ctx, projectID)
		if err != nil || row.command.Request.OperationID != id.String() {
			return err
		}
		if row.command.Phase != assignmentReserved {
			if err := r.finalizeAssignment(ctx, row); err != nil {
				return err
			}
			continue
		}
		if _, err := r.writeAssignmentCommand(ctx, projectID, row, businessDomainCommand{Request: row.command.Request, Phase: assignmentAborted}); err != nil {
			return err
		}
	}
	return errProjectAssignmentConflict
}

func (r *BusinessDomainAssignmentsRepo) writeAssignmentCommand(ctx context.Context, projectID string, row businessDomainProject, command businessDomainCommand) (bool, error) {
	if row.version == math.MaxInt64 {
		return false, errBusinessDomainState
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	var payload []byte
	if command.Phase != "" {
		payload, err = json.Marshal(command)
		if err != nil {
			return false, err
		}
	}
	set := " SET business_domain_command=?,project_version=?,operation_id=?"
	values := []any{payload, row.version + 1, op}
	if command.Phase == assignmentCommitted {
		var settings map[string]json.RawMessage
		if err := json.Unmarshal(row.settings, &settings); err != nil || settings == nil {
			return false, errBusinessDomainState
		}
		if command.Request.TargetID == "" {
			delete(settings, "businessDomainId")
		} else {
			settings["businessDomainId"], err = json.Marshal(command.Request.TargetID)
			if err != nil {
				return false, err
			}
		}
		settingsPayload, err := json.Marshal(settings)
		if err != nil {
			return false, err
		}
		set += ",settings=?,updated_at=?"
		values = append(values, settingsPayload, command.Event.CreatedAt.Truncate(time.Millisecond))
	}
	query := "UPDATE " + r.projects + set + " WHERE project_id=? IF project_version=? AND operation_id=?"
	applied, err := assignmentCAS(r.session, ctx, query, append(values, projectID, row.version, row.operation)...)
	if err != nil {
		return false, errors.Join(ErrProjectCommitUnknown, err)
	}
	return applied, nil
}
