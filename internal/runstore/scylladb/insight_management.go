// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

const insightManagementReceiptKind = 5

var errInsightManagementDenied = apperr.New(apperr.Forbidden, "只有项目负责人、维护者或平台管理员可以管理上报数据源")

// InsightManagementRepo supplies actor-authorized source mutations after the
// project, accounts and source stores all recognize the authority release.
type InsightManagementRepo struct {
	sources   *InsightSourcesRepo
	authority *insightManagementAuthority
}

func OpenInsightManagementRepo(ctx context.Context, session *gocql.Session, keyspace string,
	sources *InsightSourcesRepo,
) (*InsightManagementRepo, error) {
	if sources == nil || sources.projects == nil || sources.accounts == nil || sources.session != session ||
		sources.authority != qualifiedTable(keyspace, insightSourceTable) || sources.roster == nil ||
		sources.projects.insightManagement == nil || sources.accounts.insightManagement == nil {
		return nil, errInsightManagementUnavailable
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || audit.Version == 0 || audit.Version != audit.TargetVersion || audit.Version != len(audit.History) ||
		!hasInsightManagementCatalogRelease(audit.History[audit.Version-1]) {
		return nil, errInsightManagementUnavailable
	}
	return &InsightManagementRepo{sources: sources, authority: sources.projects.insightManagement}, nil
}

func (r *InsightManagementRepo) authorize(ctx context.Context, projectID string, actor insightstore.ManagementActor) (accountRow, projectRecord, error) {
	login, valid := accountLogin(actor.LoginName)
	if !valid || actor.UserID <= 0 || actor.UserID > maxAccountID {
		return accountRow{}, projectRecord{}, errInsightManagementDenied
	}
	account, err := r.sources.accounts.readAccount(ctx, actor.UserID, false)
	if err != nil {
		return accountRow{}, projectRecord{}, errors.Join(errInsightManagementUnavailable, err)
	}
	if account.state != accountActive || account.canonical != login {
		return accountRow{}, projectRecord{}, errInsightManagementDenied
	}
	project, found, err := r.sources.projects.readRecord(ctx, projectID, false)
	if err != nil {
		return accountRow{}, projectRecord{}, errors.Join(errInsightManagementUnavailable, err)
	}
	if !found {
		return accountRow{}, projectRecord{}, insightstore.ErrNotFound
	}
	if !actor.AllowlistedAdmin && !domain.IsPlatformAdmin(account.identity()) && account.id != project.ownerID &&
		domain.ProjectMemberRole(project.membership(), account.id) != domain.ProjectRoleMaintainer {
		return accountRow{}, projectRecord{}, errInsightManagementDenied
	}
	return account, project, nil
}

func (r *InsightManagementRepo) CreateInsightSourceForActor(ctx context.Context, actor insightstore.ManagementActor,
	source domain.InsightSource, hash string,
) error {
	hash = canonicalSHA256(hash)
	if hash == "" || !validInsightSourceBase(source) || !validInsightSourceMappings(source.UserMappings) {
		return errInsightSourceInvalid
	}
	source.CreatedAt, source.ExpiresAt = source.CreatedAt.UTC(), source.ExpiresAt.UTC()
	payload, err := json.Marshal(source)
	if err != nil || len(payload) > 1<<20 {
		return errInsightSourceInvalid
	}
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	if _, _, err := r.authorize(ctx, source.ProjectID, actor); err != nil {
		return err
	}
	row, err := r.sources.reserveInsightSource(ctx, source, payload, hash)
	if err != nil || row.published {
		return err
	}
	if err := r.sources.prepareInsightSource(ctx, row); err != nil {
		return err
	}
	return r.execute(ctx, actor, row, "create", 0)
}

func (r *InsightManagementRepo) RevokeInsightSourceForActor(ctx context.Context, actor insightstore.ManagementActor,
	id string, now time.Time,
) error {
	if !validProjectID(id) || !validInsightTime(now) {
		return errInsightSourceInvalid
	}
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	row, err := r.sources.readSource(ctx, id)
	if err != nil {
		return err
	}
	if !row.published {
		return insightstore.ErrNotFound
	}
	if row.source.RevokedAt != nil {
		_, _, err := r.authorize(ctx, row.source.ProjectID, actor)
		return err
	}
	return r.execute(ctx, actor, row, "revoke", now.UnixNano())
}

func (r *InsightManagementRepo) execute(ctx context.Context, actor insightstore.ManagementActor,
	source insightSourceRecord, action string, revokedNS int64,
) error {
	projectID, id := source.source.ProjectID, source.source.ID
	account, project, err := r.authorize(ctx, projectID, actor)
	if err != nil {
		return err
	}
	previous, found, err := r.authority.command(ctx, id)
	if err != nil {
		return err
	}
	if found && !previous.cleaned {
		terminal, err := r.authority.abort(ctx, previous)
		if err != nil {
			return err
		}
		if err := r.authority.finish(ctx, terminal); err != nil {
			return err
		}
		account, project, err = r.authorize(ctx, projectID, actor)
		if err != nil {
			return err
		}
	}
	if action == "create" {
		if err := r.sources.validateMappedAccounts(ctx, project.membership(), source.source.UserMappings); err != nil {
			return err
		}
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return errInsightManagementUnavailable
	}
	intent := insightManagementIntent{Guard: insightManagementGuard{Source: id, Project: projectID, Operation: op,
		Account: account.id, AccountEpoch: account.version, ProjectEpoch: project.version},
		SourceEpoch: source.operation, Action: action, RevokedNS: revokedNS}
	if err := r.authority.begin(ctx, intent); err != nil {
		return err
	}
	cause := r.authority.apply(ctx, intent, source)
	// A cancellation or unknown Paxos reply is reconciled with the exact
	// command. Aborting pending in the source partition races the original
	// commit atomically, even if the original coordinator is still running.
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	command, found, readErr := r.authority.command(proof, id)
	if found && readErr == nil && command.intent == intent {
		terminal, err := r.authority.abort(proof, command)
		if err == nil {
			cleanup := r.authority.finish(proof, terminal)
			if terminal.state == insightManagementCommitted {
				return nil
			}
			return errors.Join(errInsightManagementChanged, cause, cleanup)
		}
	}
	if r.authority.receiptMatches(proof, intent) {
		return nil
	}
	return errors.Join(errInsightManagementUnavailable, cause)
}

func (a *insightManagementAuthority) apply(ctx context.Context, intent insightManagementIntent, source insightSourceRecord) error {
	g := intent.Guard
	raw, err := json.Marshal(g)
	if err != nil {
		return errInsightManagementUnavailable
	}
	if err := a.accountSlot(g.Account).acquire(ctx, g.AccountEpoch, raw); err != nil {
		return err
	}
	if err := a.projectSlot(g.Project).acquire(ctx, g.ProjectEpoch, raw); err != nil {
		return err
	}
	return a.commit(ctx, intent, source)
}

func (a *insightManagementAuthority) commit(ctx context.Context, intent insightManagementIntent, source insightSourceRecord) error {
	g := intent.Guard
	batch := newBusinessCatalogBatch(a.session, ctx)
	condition := " WHERE source_id=? AND entry_kind=0 AND entry_id='' IF operation_id=? AND project_id=? AND token_hash=? AND revoked_ns=0"
	sourceArgs := []any{g.Source, intent.SourceEpoch, g.Project, source.hash}
	if intent.Action == "create" {
		batch.Query("UPDATE "+a.source+" SET published=true,history_count=0,history_complete=true"+condition+" AND published=false", sourceArgs...)
	} else {
		batch.Query("UPDATE "+a.source+" SET revoked_ns=?,operation_id=?"+condition+" AND published=true",
			append([]any{intent.RevokedNS, g.Operation}, sourceArgs...)...)
	}
	batch.Query("UPDATE "+a.source+" SET management_state=? WHERE source_id=? AND entry_kind=? AND entry_id=''"+
		" IF operation_id=? AND management_state=?", insightManagementCommitted, g.Source, insightManagementCommandKind, g.Operation, insightManagementPending)
	receipt, err := json.Marshal(intent)
	if err != nil {
		return errInsightManagementUnavailable
	}
	batch.Query("INSERT INTO "+a.source+" (source_id,entry_kind,entry_id,project_id,operation_id,payload) VALUES (?,?,?,?,?,?) IF NOT EXISTS",
		g.Source, insightManagementReceiptKind, intent.Action, g.Project, g.Operation, receipt)
	applied, err := applyBusinessCatalogBatch(a.session, batch)
	if err != nil {
		return errInsightManagementUnavailable
	}
	if !applied {
		return errInsightManagementChanged
	}
	return nil
}

func (a *insightManagementAuthority) receiptMatches(ctx context.Context, intent insightManagementIntent) bool {
	var raw []byte
	var project string
	var op gocql.UUID
	g := intent.Guard
	query := "SELECT project_id,operation_id,payload FROM " + a.source + " WHERE source_id=? AND entry_kind=? AND entry_id=?"
	err := assignmentRead(a.session, ctx, query, g.Source, insightManagementReceiptKind, intent.Action).Scan(&project, &op, &raw)
	var observed insightManagementIntent
	return err == nil && project == g.Project && op == g.Operation && len(raw) <= 2048 &&
		json.Unmarshal(raw, &observed) == nil && observed == intent
}

var _ insightstore.AuthorizedSourceManagement = (*InsightManagementRepo)(nil)

func (r *InsightManagementRepo) InsightSourcesForActor(ctx context.Context, actor insightstore.ManagementActor,
	projectID string,
) ([]domain.InsightSource, error) {
	ctx, stop := context.WithTimeout(ctx, projectTimeout)
	defer stop()
	beforeAccount, beforeProject, err := r.authorize(ctx, projectID, actor)
	if err != nil {
		return nil, err
	}
	ids, err := r.sources.roster.readSourceIDs(ctx, projectID, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	results := make([]domain.InsightSource, 0, len(ids))
	for _, id := range ids {
		source, err := r.sources.readInsightRosterSource(ctx, projectID, id)
		if err != nil {
			return nil, err
		}
		if source.published {
			results = append(results, source.source)
		}
	}
	account, project, err := r.authorize(ctx, projectID, actor)
	if err != nil {
		return nil, err
	}
	if account.version != beforeAccount.version || account.operation != beforeAccount.operation ||
		project.version != beforeProject.version || project.operation != beforeProject.operation {
		return nil, errInsightManagementChanged
	}
	return results, nil
}
