// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var (
	_ insightstore.Sources = (*InsightSourcesRepo)(nil)

	errInsightSourceUnavailable = apperr.New(apperr.Unavailable, "Insight 数据源目录不可用").
					With("code", "insight_source_catalog_unavailable")
	errInsightSourceInvalid = apperr.New(apperr.Invalid, "Insight 数据源或用户映射无效")
)

// InsightSourcesRepo is credential authority for data source management. An
// active lookup is only a point-in-time read. Execution intake must eventually
// reauthenticate and commit against this same source partition.
type InsightSourcesRepo struct {
	session                      *gocql.Session
	projects                     *ProjectsRepo
	accounts                     *AccountsRepo
	authority, hashes, byProject string
	tracksHistory                bool
	roster                       *insightProjectSourceIndex
}

func OpenInsightSourcesRepo(ctx context.Context, session *gocql.Session, keyspace string, projects *ProjectsRepo,
	accounts *AccountsRepo,
) (*InsightSourcesRepo, error) {
	if projects == nil || accounts == nil || projects.session != session || accounts.session != session ||
		projects.projects != qualifiedTable(keyspace, projectTable) || accounts.table != qualifiedTable(keyspace, accountsTable) {
		return nil, errInsightSourceUnavailable
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || audit.Version == 0 || audit.Version != audit.TargetVersion || audit.Version != len(audit.History) ||
		!hasInsightSourcesCatalogRelease(audit.History[audit.Version-1]) {
		return nil, errInsightSourceUnavailable
	}
	last := audit.History[audit.Version-1]
	hasRoster := hasInsightProjectHistoryCatalogRelease(last)
	hasManagement := hasInsightManagementCatalogRelease(last)
	if hasRoster != (projects.insightSources != nil) || hasManagement != (projects.insightManagement != nil) ||
		hasManagement != (accounts.insightManagement != nil) {
		return nil, errInsightSourceUnavailable
	}
	return &InsightSourcesRepo{session: session, projects: projects, accounts: accounts, roster: projects.insightSources,
		authority: qualifiedTable(keyspace, insightSourceTable), hashes: qualifiedTable(keyspace, insightSourceHashTable),
		byProject: qualifiedTable(keyspace, insightSourceProjectTable), tracksHistory: hasInsightSourceHistoryCatalogRelease(last)}, nil
}

type insightSourceRecord struct {
	source          domain.InsightSource
	payload         []byte
	hash            string
	published       bool
	operation       gocql.UUID
	historyCount    *int64
	historyComplete *bool
}

func validInsightSourceBase(source domain.InsightSource) bool {
	return validProjectID(source.ID) && validProjectID(source.ProjectID) &&
		len(source.Name) > 0 && len(source.Name) <= 256 && strings.TrimSpace(source.Name) != "" && utf8.ValidString(source.Name) &&
		len(source.TokenPrefix) <= 12 && utf8.ValidString(source.TokenPrefix) && len(source.UserMappings) <= 500 &&
		source.RevokedAt == nil && validInsightTime(source.CreatedAt) && validInsightTime(source.ExpiresAt) && source.ExpiresAt.After(source.CreatedAt)
}

func validInsightTime(value time.Time) bool {
	nanos := value.UnixNano()
	return nanos > 0 && value.Equal(time.Unix(0, nanos))
}

func validInsightSourceMappings(mappings map[string]int64) bool {
	for external, id := range mappings {
		if len(external) > 128 || strings.TrimSpace(external) == "" || !utf8.ValidString(external) || id <= 0 || id > maxAccountID {
			return false
		}
	}
	return true
}

func (r *InsightSourcesRepo) readSource(ctx context.Context, id string) (insightSourceRecord, error) {
	return r.readSourceWithClock(ctx, id, nil)
}

type insightSourceClock struct {
	nowMS          int64
	intakeExpiryMS *int64
	includeHistory bool
}

func (r *InsightSourcesRepo) readSourceWithClock(ctx context.Context, id string, clock *insightSourceClock) (insightSourceRecord, error) {
	var row insightSourceRecord
	var project string
	var expires, revoked *int64
	var published *bool
	columns := "project_id,token_hash,payload,expires_ns,revoked_ns,published,operation_id"
	dest := []any{&project, &row.hash, &row.payload, &expires, &revoked, &published, &row.operation}
	if clock != nil {
		columns += ",toUnixTimestamp(now()),intake_expires_ms"
		dest = append(dest, &clock.nowMS, &clock.intakeExpiryMS)
		if clock.includeHistory {
			columns += ",history_count,history_complete"
			dest = append(dest, &row.historyCount, &row.historyComplete)
		}
	}
	query := "SELECT " + columns + " FROM " + r.authority + " WHERE source_id=? AND entry_kind=0 AND entry_id=''"
	err := assignmentRead(r.session, ctx, query, id).Scan(dest...)
	if errors.Is(err, gocql.ErrNotFound) {
		return insightSourceRecord{}, insightstore.ErrNotFound
	}
	if err != nil || expires == nil || revoked == nil || published == nil || len(row.payload) > 1<<20 ||
		*revoked < 0 || !*published && *revoked != 0 || row.operation == (gocql.UUID{}) || row.hash == "" || canonicalSHA256(row.hash) != row.hash ||
		json.Unmarshal(row.payload, &row.source) != nil || row.source.ID != id || row.source.ProjectID != project ||
		!validInsightSourceBase(row.source) || !validInsightSourceMappings(row.source.UserMappings) || row.source.ExpiresAt.UnixNano() != *expires {
		return insightSourceRecord{}, errInsightSourceUnavailable
	}
	row.source.RevokedAt = optionalTokenTime(*revoked)
	row.published = *published
	return row, nil
}

func (r *InsightSourcesRepo) InsightSource(id string) (domain.InsightSource, error) {
	if !validProjectID(id) {
		return domain.InsightSource{}, insightstore.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.readSource(ctx, id)
	if err != nil {
		return domain.InsightSource{}, err
	}
	if !row.published {
		return domain.InsightSource{}, insightstore.ErrNotFound
	}
	return row.source, nil
}

func (r *InsightSourcesRepo) InsightSources(projectID string) ([]domain.InsightSource, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if _, err := r.insightProject(ctx, projectID); err != nil {
		return nil, err
	}
	query := "SELECT source_id FROM " + r.byProject + " WHERE project_id=?"
	rows := r.session.QueryWithContext(ctx, query, projectID).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	sources := []domain.InsightSource{}
	var id, previous string
	for rows.Scan(&id) {
		if !validProjectID(id) || id <= previous {
			_ = rows.Close()
			return nil, errInsightSourceUnavailable
		}
		previous = id
		row, err := r.readSource(ctx, id)
		if err != nil || row.source.ProjectID != projectID {
			_ = rows.Close()
			return nil, errInsightSourceUnavailable
		}
		if row.published {
			sources = append(sources, row.source)
		}
	}
	if err := rows.Close(); err != nil {
		return nil, errInsightSourceUnavailable
	}
	return sources, nil
}

func (r *InsightSourcesRepo) sourceIDForHash(ctx context.Context, hash string) (string, error) {
	var id string
	err := assignmentRead(r.session, ctx, "SELECT source_id FROM "+r.hashes+" WHERE token_hash=?", hash).Scan(&id)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", insightstore.ErrNotFound
	}
	if err != nil || !validProjectID(id) {
		return "", errInsightSourceUnavailable
	}
	return id, nil
}

func (r *InsightSourcesRepo) ActiveInsightSource(hash string, now time.Time) (domain.InsightSource, error) {
	hash = canonicalSHA256(hash)
	if hash == "" || !validInsightTime(now) {
		return domain.InsightSource{}, insightstore.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	id, err := r.sourceIDForHash(ctx, hash)
	if err != nil {
		return domain.InsightSource{}, err
	}
	row, err := r.readSource(ctx, id)
	if err != nil {
		return domain.InsightSource{}, err
	}
	if row.hash != hash {
		return domain.InsightSource{}, errInsightSourceUnavailable
	}
	if !row.published || row.source.RevokedAt != nil || !now.Before(row.source.ExpiresAt) {
		return domain.InsightSource{}, insightstore.ErrNotFound
	}
	return row.source, nil
}

func (r *InsightSourcesRepo) insightProject(ctx context.Context, projectID string) (domain.Project, error) {
	if !validProjectID(projectID) {
		return domain.Project{}, insightstore.ErrNotFound
	}
	project, found, err := r.projects.readMembership(ctx, projectID)
	if err != nil {
		return domain.Project{}, errInsightSourceUnavailable
	}
	if !found {
		return domain.Project{}, insightstore.ErrNotFound
	}
	return project, nil
}

func (r *InsightSourcesRepo) validateMappedAccounts(ctx context.Context, project domain.Project, mappings map[string]int64) error {
	members := make(map[int64]bool, len(project.Members)+1)
	members[project.OwnerID] = true
	for _, member := range project.Members {
		members[member.UserID] = true
	}
	accounts := make(map[int64]struct{}, len(mappings))
	for _, id := range mappings {
		if !members[id] {
			return errInsightSourceInvalid
		}
		accounts[id] = struct{}{}
	}
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	for id := range accounts {
		group.Go(func() error {
			identity, err := r.accounts.readAccountIdentity(groupCtx, id)
			if err != nil {
				return errInsightSourceUnavailable
			}
			if !identity.active {
				return errInsightSourceInvalid
			}
			return nil
		})
	}
	return group.Wait()
}

func (r *InsightSourcesRepo) CreateInsightSource(source domain.InsightSource, hash string) error {
	if r.projects.insightManagement != nil {
		return errInsightManagementUnavailable
	}
	hash = canonicalSHA256(hash)
	if hash == "" || !validInsightSourceBase(source) || !validInsightSourceMappings(source.UserMappings) {
		return errInsightSourceInvalid
	}
	source.CreatedAt, source.ExpiresAt = source.CreatedAt.UTC(), source.ExpiresAt.UTC()
	payload, err := json.Marshal(source)
	if err != nil || len(payload) > 1<<20 {
		return errInsightSourceInvalid
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	project, err := r.insightProject(ctx, source.ProjectID)
	if err != nil {
		return err
	}
	if err := r.validateMappedAccounts(ctx, project, source.UserMappings); err != nil {
		return err
	}
	row, err := r.reserveInsightSource(ctx, source, payload, hash)
	if err != nil {
		return err
	}
	if row.published {
		if r.roster == nil {
			return nil
		}
		bucket := r.roster.sourceBucket(source.ProjectID, source.ID)
		found, err := bucket.contains(ctx, source.ID)
		if err != nil || !found {
			return errors.Join(errInsightSourceUnavailable, err)
		}
		_, err = bucket.count(ctx)
		return err
	}
	if err := r.prepareInsightSource(ctx, row); err != nil {
		return err
	}
	return r.publishInsightSource(ctx, row)
}

func (r *InsightSourcesRepo) prepareInsightSource(ctx context.Context, row insightSourceRecord) error {
	source := row.source
	if err := r.reserveInsightSourceHash(ctx, row); err != nil {
		if errors.Is(err, insightstore.ErrConflict) {
			// The other hash owner is immutable. This reservation cannot
			// publish and may safely free its ID using its original fence.
			query := "DELETE FROM " + r.authority + " WHERE source_id=? AND entry_kind=0 AND entry_id='' IF operation_id=? AND published=false"
			if _, releaseErr := assignmentCAS(r.session, ctx, query, source.ID, row.operation); releaseErr != nil {
				return errInsightSourceUnavailable
			}
		}
		return err
	}
	if err := r.prepareInsightSourceProject(ctx, source.ProjectID, source.ID); err != nil {
		return err
	}
	if r.roster != nil {
		return r.roster.sourceBucket(source.ProjectID, source.ID).prepareCandidate(ctx, source.ID)
	}
	return nil
}

func (r *InsightSourcesRepo) prepareInsightSourceProject(ctx context.Context, projectID, id string) error {
	query := "INSERT INTO " + r.byProject + " (project_id,source_id) VALUES (?,?)"
	if err := r.session.QueryWithContext(ctx, query, projectID, id).Consistency(gocql.LocalQuorum).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).Exec(); err != nil {
		return errInsightSourceUnavailable
	}
	return nil
}

func (r *InsightSourcesRepo) reserveInsightSource(ctx context.Context, source domain.InsightSource, payload []byte,
	hash string,
) (insightSourceRecord, error) {
	op, err := gocql.RandomUUID()
	if err != nil {
		return insightSourceRecord{}, errInsightSourceUnavailable
	}
	query := "INSERT INTO " + r.authority + " (source_id,entry_kind,entry_id,project_id,token_hash,payload,expires_ns,revoked_ns,published,operation_id)" +
		" VALUES (?,0,'',?,?,?,?,0,false,?) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, source.ID, source.ProjectID, hash, payload, source.ExpiresAt.UnixNano(), op)
	if err == nil && applied {
		return insightSourceRecord{source: source, payload: payload, hash: hash, operation: op}, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	row, err := r.readSource(proof, source.ID)
	if err != nil {
		return insightSourceRecord{}, errInsightSourceUnavailable
	}
	if row.hash != hash || !bytes.Equal(row.payload, payload) || row.source.RevokedAt != nil {
		return insightSourceRecord{}, insightstore.ErrConflict
	}
	return row, nil
}

func (r *InsightSourcesRepo) reserveInsightSourceHash(ctx context.Context, row insightSourceRecord) error {
	query := "INSERT INTO " + r.hashes + " (token_hash,source_id) VALUES (?,?) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, row.hash, row.source.ID)
	if err == nil && applied {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	id, err := r.sourceIDForHash(proof, row.hash)
	if err != nil {
		return errInsightSourceUnavailable
	}
	if id != row.source.ID {
		return insightstore.ErrConflict
	}
	return nil
}

func (r *InsightSourcesRepo) publishInsightSource(ctx context.Context, row insightSourceRecord) error {
	initialHistory := ""
	if r.tracksHistory {
		initialHistory = ",history_count=0,history_complete=true"
	}
	query := "UPDATE " + r.authority + " SET published=true" + initialHistory +
		" WHERE source_id=? AND entry_kind=0 AND entry_id='' IF operation_id=? AND published=false"
	applied, err := assignmentCAS(r.session, ctx, query, row.source.ID, row.operation)
	if err == nil && applied {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, err := r.readSource(proof, row.source.ID)
	if err != nil || !current.published || current.hash != row.hash || !bytes.Equal(current.payload, row.payload) {
		return errInsightSourceUnavailable
	}
	return nil
}

func (r *InsightSourcesRepo) RevokeInsightSource(id string, now time.Time) error {
	if r.projects.insightManagement != nil {
		return errInsightManagementUnavailable
	}
	if !validProjectID(id) || !validInsightTime(now) {
		return errInsightSourceInvalid
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	before, err := r.readSource(ctx, id)
	if errors.Is(err, insightstore.ErrNotFound) {
		return nil
	}
	if err != nil || !before.published || before.source.RevokedAt != nil {
		return err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return errInsightSourceUnavailable
	}
	query := "UPDATE " + r.authority + " SET revoked_ns=?,operation_id=? WHERE source_id=? AND entry_kind=0 AND entry_id=''" +
		" IF operation_id=? AND published=true AND revoked_ns=0"
	applied, err := assignmentCAS(r.session, ctx, query, now.UnixNano(), op, id, before.operation)
	if err == nil && applied {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, err := r.readSource(proof, id)
	if err != nil || current.source.RevokedAt == nil || current.hash != before.hash || !bytes.Equal(current.payload, before.payload) {
		return errInsightSourceUnavailable
	}
	return nil
}

// readInsightHistoryHead validates the presence of the history witness while
// retaining the distinct, explicitly incomplete predecessor state.
func (r *InsightSourcesRepo) readInsightHistoryHead(ctx context.Context, id string) (insightSourceRecord, error) {
	clock := insightSourceClock{includeHistory: true}
	row, err := r.readSourceWithClock(ctx, id, &clock)
	if err != nil {
		return insightSourceRecord{}, err
	}
	if row.published {
		if row.historyCount == nil || row.historyComplete == nil || *row.historyCount < 0 ||
			clock.intakeExpiryMS != nil && *clock.intakeExpiryMS != row.source.ExpiresAt.UnixMilli() {
			return insightSourceRecord{}, errInsightSourceHistoryUnavailable
		}
	} else if clock.intakeExpiryMS != nil || (row.historyCount != nil || row.historyComplete != nil) &&
		(row.historyCount == nil || row.historyComplete == nil || *row.historyCount != 0 || !*row.historyComplete) {
		return insightSourceRecord{}, errInsightSourceHistoryUnavailable
	}
	return row, nil
}

func (r *InsightSourcesRepo) readInsightRosterSource(ctx context.Context, project, id string) (insightSourceRecord, error) {
	row, err := r.readInsightHistoryHead(ctx, id)
	if err != nil || row.source.ProjectID != project {
		return insightSourceRecord{}, errors.Join(errInsightProjectHistoryUnavailable, err)
	}
	owner, err := r.sourceIDForHash(ctx, row.hash)
	if err != nil || owner != id {
		return insightSourceRecord{}, errors.Join(errInsightProjectHistoryUnavailable, err)
	}
	return row, nil
}
