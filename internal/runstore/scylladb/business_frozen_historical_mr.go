// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
)

// FrozenHistoricalMRReportsRepo serves an independently approved archive
// while the original source and the dedicated candidate remain fenced.
type FrozenHistoricalMRReportsRepo struct {
	target     *mySQLScyllaTarget
	approved   MySQLScyllaProjectReceipt
	openSource func(context.Context) (*sql.DB, error)
	accounts   *AccountsRepo
	projects   *ProjectsRepo
}

func OpenFrozenHistoricalMRReports(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string,
	approved MySQLScyllaProjectReceipt, openSource func(context.Context) (*sql.DB, error),
) (*FrozenHistoricalMRReportsRepo, accountstore.Store, error) {
	if approved.Kind != mySQLScyllaStageKind || !approved.ReportHistory || approved.TargetWriteAuthorized || openSource == nil {
		return nil, nil, errors.New("ScyllaDB historical report requires its independently approved offline archive")
	}
	if err := approved.MySQLScyllaProjectMigration.Validate(); err != nil {
		return nil, nil, err
	}
	target, err := openMySQLScyllaTarget(ctx, candidate, approved.TargetIdentitySHA256, readerPassword, false)
	if err != nil {
		return nil, nil, err
	}
	keyspace := candidate.Administrator.Keyspace
	accounts, err := OpenAccountsRepo(ctx, target.runs.session, keyspace)
	if err != nil {
		target.close()
		return nil, nil, err
	}
	r := &FrozenHistoricalMRReportsRepo{target: target, approved: approved, openSource: openSource,
		accounts: accounts, projects: &ProjectsRepo{session: target.runs.session, projects: qualifiedTable(keyspace, projectTable)}}
	identityLookup := &frozenHistoricalReportAccounts{AccountsRepo: accounts, idsByLogin: make(map[string]int64)}
	if err := r.withArchive(ctx, func(_ executionstorage.MySQLMongoProjectHistory, snapshot executionstorage.MySQLMongoProjectSnapshot) error {
		for _, anchor := range snapshot.Accounts {
			if !anchor.Exists {
				continue
			}
			account, err := accounts.readAccount(ctx, anchor.ID, false)
			if err != nil {
				return err
			}
			if account.state != accountActive || anchor.LoginSHA256 != artifactDigest([]byte(account.profile.LoginName)) {
				return errors.New("ScyllaDB historical report account differs from the approved source")
			}
			if previous, exists := identityLookup.idsByLogin[account.canonical]; exists && previous != anchor.ID {
				return errors.New("ScyllaDB historical report accounts contain a conflicting original login")
			}
			identityLookup.idsByLogin[account.canonical] = anchor.ID
		}
		return nil
	}); err != nil {
		r.Close()
		return nil, nil, err
	}
	return r, identityLookup, nil
}

// Imported accounts retain MySQL IDs. The ordinary lookup probes addresses
// derived from the login of a natively registered ScyllaDB account.
type frozenHistoricalReportAccounts struct {
	*AccountsRepo
	idsByLogin map[string]int64
}

func (r *frozenHistoricalReportAccounts) IdentityByLogin(login string) (domain.User, bool, error) {
	canonical := accountstore.CanonicalLogin(login)
	id, found := r.idsByLogin[canonical]
	if !found {
		return domain.User{}, false, nil
	}
	user, active, err := r.Identity(id)
	if err != nil || !active || accountstore.CanonicalLogin(user.LoginName) != canonical {
		return domain.User{}, false, err
	}
	return user, true, nil
}

func (r *FrozenHistoricalMRReportsRepo) Close() {
	r.target.close()
}

func (r *FrozenHistoricalMRReportsRepo) HistoricalMRReport(ctx context.Context, projectID string, filter domain.AnalyticsFilter,
	actor projectstore.BusinessReportActor,
) (domain.BusinessHistoricalMRReport, error) {
	var zero domain.BusinessHistoricalMRReport
	if projectID != r.approved.ProjectID {
		return zero, errBusinessReportDenied
	}
	var report domain.BusinessHistoricalMRReport
	err := r.withArchive(ctx, func(history executionstorage.MySQLMongoProjectHistory, snapshot executionstorage.MySQLMongoProjectSnapshot) error {
		if err := r.checkAccess(ctx, projectID, actor, snapshot); err != nil {
			return err
		}
		var err error
		report, err = executionstorage.ProjectFrozenHistoricalMRReport(history, filter)
		return err
	})
	if err != nil {
		return zero, err
	}
	return report, nil
}

func (r *FrozenHistoricalMRReportsRepo) withArchive(ctx context.Context,
	consume func(executionstorage.MySQLMongoProjectHistory, executionstorage.MySQLMongoProjectSnapshot) error,
) error {
	source, err := r.openSource(ctx)
	if err != nil {
		return err
	}
	if source == nil {
		return errors.New("ScyllaDB historical report requires the original frozen MySQL source")
	}
	defer source.Close()
	intent := r.approved.MySQLScyllaProjectMigration
	return executionstorage.WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, intent.ProjectID,
		intent.SourceIdentitySHA256, intent.SourceSHA256, MySQLScyllaReportExportHistory(true),
		func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
			receipt, proof, err := r.target.verifyPublishedWithProof(ctx, intent)
			if err != nil {
				return err
			}
			if receipt != r.approved || receipt.Counts != snapshot.Plan.Counts {
				return errors.New("ScyllaDB historical report stage differs from the approved receipt")
			}
			if decision, err := r.target.readHandoff(ctx); err != nil || decision.Kind != "" {
				return errors.New("ScyllaDB frozen historical report requires an undecided offline archive")
			}
			history, err := receipt.readReportHistory(proof)
			if err != nil {
				return err
			}
			if err := consume(history, snapshot); err != nil {
				return err
			}
			return checkSource(ctx)
		})
}

func (r *FrozenHistoricalMRReportsRepo) checkAccess(ctx context.Context, projectID string, actor projectstore.BusinessReportActor,
	snapshot executionstorage.MySQLMongoProjectSnapshot,
) error {
	login := accountstore.CanonicalLogin(actor.LoginName)
	if actor.UserID <= 0 || login == "" || snapshot.Project.ID != projectID || snapshot.Project.Archived {
		return errBusinessReportDenied
	}
	account, err := r.accounts.readAccount(ctx, actor.UserID, false)
	if err != nil {
		return err
	}
	if account.state != accountActive || account.canonical != login || !slices.ContainsFunc(snapshot.Accounts, func(anchor executionstorage.MySQLMongoAccountAnchor) bool {
		return anchor.ID == actor.UserID && anchor.Exists && anchor.LoginSHA256 == artifactDigest([]byte(account.profile.LoginName)) &&
			anchor.PlatformRole.String == account.profile.PlatformRole
	}) {
		return errBusinessReportDenied
	}
	project, found, err := r.projects.readRecord(ctx, projectID, false)
	if err != nil {
		return err
	}
	if !found || !project.archived.IsZero() {
		return errBusinessReportDenied
	}
	if actor.AllowlistedAdmin || domain.IsPlatformAdmin(account.identity()) {
		return nil
	}
	sourceMember := snapshot.Project.OwnerUserID != nil && *snapshot.Project.OwnerUserID == actor.UserID ||
		slices.ContainsFunc(snapshot.Project.Members, func(member executionstorage.MySQLMigrationMember) bool { return member.UserID == actor.UserID })
	if sourceMember && project.membership().HasMember(actor.UserID) {
		return nil
	}
	return errBusinessReportDenied
}
