// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/apperr"

	"github.com/gocql/gocql"
)

const (
	insightManagementCommandKind = 4
	insightManagementPending     = "pending"
	insightManagementCommitted   = "committed"
	insightManagementAborted     = "aborted"
)

var (
	errInsightManagementUnavailable = apperr.New(apperr.Unavailable, "无法确认 Insight 来源管理操作")
	errInsightManagementChanged     = apperr.New(apperr.Conflict, "Insight 来源或授权已变化，请重试")
)

type insightManagementAuthority struct {
	session                    *gocql.Session
	accounts, projects, source string
}

func newInsightManagementAuthority(session *gocql.Session, keyspace string) *insightManagementAuthority {
	return &insightManagementAuthority{session: session, accounts: qualifiedTable(keyspace, accountsTable),
		projects: qualifiedTable(keyspace, projectTable), source: qualifiedTable(keyspace, insightSourceTable)}
}

// Only the source LWT decides the operation. The guard binds the two
// authority versions to one operation and survives process or response loss.
type insightManagementGuard struct {
	Source, Project       string
	Operation             gocql.UUID
	Account, AccountEpoch int64
	ProjectEpoch          int64
}

type insightManagementIntent struct {
	Guard       insightManagementGuard
	SourceEpoch gocql.UUID
	Action      string
	RevokedNS   int64
}

type insightManagementCommand struct {
	intent  insightManagementIntent
	state   string
	cleaned bool
}

func (g insightManagementGuard) valid() bool {
	return validProjectID(g.Source) && validProjectID(g.Project) && g.Operation != (gocql.UUID{}) &&
		g.Account > 0 && g.Account <= maxAccountID && g.AccountEpoch > 0 && g.AccountEpoch < math.MaxInt64 &&
		g.ProjectEpoch > 0 && g.ProjectEpoch < math.MaxInt64
}

func (a *insightManagementAuthority) command(ctx context.Context, sourceID string) (insightManagementCommand, bool, error) {
	var command insightManagementCommand
	var raw []byte
	var project string
	var op gocql.UUID
	var cleaned *bool
	query := "SELECT project_id,operation_id,payload,management_state,published FROM " + a.source + " WHERE source_id=? AND entry_kind=? AND entry_id=''"
	err := assignmentRead(a.session, ctx, query, sourceID, insightManagementCommandKind).
		Scan(&project, &op, &raw, &command.state, &cleaned)
	if errors.Is(err, gocql.ErrNotFound) {
		return command, false, nil
	}
	if err != nil || cleaned == nil || len(raw) > 2048 || json.Unmarshal(raw, &command.intent) != nil {
		return command, false, errInsightManagementUnavailable
	}
	guard := command.intent.Guard
	if !guard.valid() || guard.Source != sourceID || guard.Project != project || guard.Operation != op ||
		command.intent.SourceEpoch == (gocql.UUID{}) ||
		command.intent.Action != "create" && command.intent.Action != "revoke" ||
		command.intent.Action == "create" && command.intent.RevokedNS != 0 ||
		command.intent.Action == "revoke" && command.intent.RevokedNS <= 0 ||
		command.state != insightManagementPending && command.state != insightManagementCommitted && command.state != insightManagementAborted ||
		command.state == insightManagementPending && *cleaned {
		return command, false, errInsightManagementUnavailable
	}
	command.cleaned = *cleaned
	return command, true, nil
}

func (a *insightManagementAuthority) begin(ctx context.Context, intent insightManagementIntent) error {
	g := intent.Guard
	if !g.valid() {
		return errInsightManagementUnavailable
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		return errInsightManagementUnavailable
	}
	previous, found, err := a.command(ctx, g.Source)
	if err != nil {
		return err
	}
	if found && !previous.cleaned {
		return errInsightManagementChanged
	}
	var applied bool
	if !found {
		query := "INSERT INTO " + a.source + " (source_id,entry_kind,entry_id,project_id,operation_id,payload,management_state,published)" +
			" VALUES (?,?,'',?,?,?,?,false) IF NOT EXISTS"
		applied, err = assignmentCAS(a.session, ctx, query, g.Source, insightManagementCommandKind, g.Project, g.Operation, payload, insightManagementPending)
	} else {
		query := "UPDATE " + a.source + " SET project_id=?,operation_id=?,payload=?,management_state=?,published=false" +
			" WHERE source_id=? AND entry_kind=? AND entry_id='' IF operation_id=? AND published=true"
		applied, err = assignmentCAS(a.session, ctx, query, g.Project, g.Operation, payload, insightManagementPending,
			g.Source, insightManagementCommandKind, previous.intent.Guard.Operation)
	}
	if err == nil && applied {
		return nil
	}
	check, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer done()
	current, exists, readErr := a.command(check, g.Source)
	if readErr != nil || err != nil && (!exists || current.intent != intent) {
		return errInsightManagementUnavailable
	}
	if exists && current.intent == intent && current.state == insightManagementPending {
		return nil
	}
	return errInsightManagementChanged
}

type insightManagementSlot struct {
	session             *gocql.Session
	table, key, version string
	id                  any
}

func (a *insightManagementAuthority) accountSlot(id int64) insightManagementSlot {
	return insightManagementSlot{session: a.session, table: a.accounts, key: "account_id", version: "account_version", id: id}
}

func (a *insightManagementAuthority) projectSlot(id string) insightManagementSlot {
	return insightManagementSlot{session: a.session, table: a.projects, key: "project_id", version: "project_version", id: id}
}

func (s insightManagementSlot) read(ctx context.Context) (int64, []byte, error) {
	var version int64
	var payload []byte
	query := "SELECT " + s.version + ",insight_management_guard FROM " + s.table + " WHERE " + s.key + "=?"
	if err := assignmentRead(s.session, ctx, query, s.id).Scan(&version, &payload); err != nil {
		return 0, nil, errInsightManagementUnavailable
	}
	return version, payload, nil
}

func (s insightManagementSlot) acquire(ctx context.Context, epoch int64, payload []byte) error {
	query := "UPDATE " + s.table + " SET " + s.version + "=?,insight_management_guard=? WHERE " + s.key + "=?" +
		" IF " + s.version + "=? AND insight_management_guard=null"
	applied, err := assignmentCAS(s.session, ctx, query, epoch+1, payload, s.id, epoch)
	if err == nil && applied {
		return nil
	}
	check, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer done()
	version, current, readErr := s.read(check)
	if readErr == nil && version > epoch && bytes.Equal(current, payload) {
		return nil
	}
	if err != nil || readErr != nil {
		return errInsightManagementUnavailable
	}
	return errInsightManagementChanged
}

// Once the source command is terminal, advance even an unused epoch. This
// fences a coordinator whose guard installation was delayed until cleanup.
func (s insightManagementSlot) release(ctx context.Context, epoch int64, payload []byte) error {
	for range maxProjectCASAttempts {
		version, current, err := s.read(ctx)
		if err != nil || version < epoch {
			return errInsightManagementUnavailable
		}
		var applied bool
		if bytes.Equal(current, payload) && version > epoch {
			query := "UPDATE " + s.table + " SET insight_management_guard=null WHERE " + s.key + "=? IF insight_management_guard=?"
			applied, err = assignmentCAS(s.session, ctx, query, s.id, payload)
		} else if version > epoch {
			return nil
		} else if current == nil {
			query := "UPDATE " + s.table + " SET " + s.version + "=? WHERE " + s.key + "=?" +
				" IF " + s.version + "=? AND insight_management_guard=null"
			applied, err = assignmentCAS(s.session, ctx, query, epoch+1, s.id, epoch)
		} else {
			return errInsightManagementUnavailable
		}
		if err == nil && applied {
			return nil
		}
	}
	return errInsightManagementUnavailable
}

func (a *insightManagementAuthority) abort(ctx context.Context, command insightManagementCommand) (insightManagementCommand, error) {
	if command.state != insightManagementPending {
		return command, nil
	}
	g := command.intent.Guard
	query := "UPDATE " + a.source + " SET management_state=? WHERE source_id=? AND entry_kind=? AND entry_id=''" +
		" IF operation_id=? AND management_state=?"
	applied, err := assignmentCAS(a.session, ctx, query, insightManagementAborted, g.Source, insightManagementCommandKind, g.Operation, insightManagementPending)
	if err == nil && applied {
		command.state = insightManagementAborted
		return command, nil
	}
	current, found, readErr := a.command(ctx, g.Source)
	if readErr != nil || !found || current.intent != command.intent || current.state == insightManagementPending {
		return insightManagementCommand{}, errInsightManagementUnavailable
	}
	return current, nil
}

func (a *insightManagementAuthority) finish(ctx context.Context, command insightManagementCommand) error {
	if command.cleaned {
		return nil
	}
	if command.state == insightManagementPending {
		return errInsightManagementUnavailable
	}
	g := command.intent.Guard
	raw, err := json.Marshal(g)
	if err != nil {
		return errInsightManagementUnavailable
	}
	if err := a.accountSlot(g.Account).release(ctx, g.AccountEpoch, raw); err != nil {
		return err
	}
	if err := a.projectSlot(g.Project).release(ctx, g.ProjectEpoch, raw); err != nil {
		return err
	}
	query := "UPDATE " + a.source + " SET published=true WHERE source_id=? AND entry_kind=? AND entry_id=''" +
		" IF operation_id=? AND management_state=?"
	applied, err := assignmentCAS(a.session, ctx, query, g.Source, insightManagementCommandKind, g.Operation, command.state)
	if err == nil && applied {
		return nil
	}
	current, found, readErr := a.command(ctx, g.Source)
	if readErr == nil && found && (current.intent != command.intent || current.cleaned) {
		return nil
	}
	return errInsightManagementUnavailable
}

func (a *insightManagementAuthority) settle(ctx context.Context, slot insightManagementSlot) error {
	if a == nil {
		return nil
	}
	_, raw, err := slot.read(ctx)
	if err != nil || raw == nil {
		return err
	}
	var guard insightManagementGuard
	if len(raw) > 1024 || json.Unmarshal(raw, &guard) != nil || !guard.valid() ||
		slot.key == "account_id" && slot.id != guard.Account || slot.key == "project_id" && slot.id != guard.Project {
		return errInsightManagementUnavailable
	}
	command, exists, err := a.command(ctx, guard.Source)
	if err != nil {
		return err
	}
	if !exists || command.intent.Guard != guard {
		// A peer can clean this slot and reuse the source command lane.
		_, current, err := slot.read(ctx)
		if err == nil && !bytes.Equal(current, raw) {
			return nil
		}
		return errInsightManagementUnavailable
	}
	terminal, err := a.abort(ctx, command)
	if err != nil {
		return err
	}
	return a.finish(ctx, terminal)
}
