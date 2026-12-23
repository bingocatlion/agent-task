// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"agentflow/internal/domain"
)

// MySQLMongoMRRepositoryAnchor binds a local repository to the exact hosted
// coordinates confirmed by its frozen Issue reference and catalog entry. The
// source stores no immutable hosted repository ID. An empty HostedRepositoryID
// records that limitation and cannot be used to deduplicate hosted identities.
type MySQLMongoMRRepositoryAnchor struct {
	ProjectID          string
	RepositoryID       string
	CatalogProvider    string
	Provider           string
	Host               string
	RemoteRepository   string
	HostedRepositoryID string
}

func (a MySQLMongoMRRepositoryAnchor) matchesObservation(state mysqlMongoMRHistoryState, lineage MySQLMongoMRSourceLineage) bool {
	if state.URL.String != "" {
		iid := int(state.MRIID)
		if int64(iid) != state.MRIID || state.URL.String != domain.GongfengMRURL(state.MRProject, iid) {
			return false
		}
	}
	return a.ProjectID == state.ProjectID && a.RepositoryID == lineage.RepositoryID &&
		lineage.RepositoryEvidence == mysqlMongoMRLineageScoped && a.Provider == lineage.Provider &&
		a.Host == lineage.Host && a.RemoteRepository == lineage.RemoteRepository &&
		a.Host != "" && a.RemoteRepository != "" && a.HostedRepositoryID == "" &&
		(a.CatalogProvider == a.Provider || a.CatalogProvider == domain.RepositoryProviderHTTPS)
}

// MatchesRepository verifies the exact frozen coordinates against persisted
// settings. Canonical identity is required; URLs are not alias evidence.
func (a MySQLMongoMRRepositoryAnchor) MatchesRepository(repo domain.Repository) bool {
	remote := "https://" + a.Host + "/" + a.RemoteRepository
	return a.RepositoryID == repo.ID && a.ProjectID == repo.ProjectID && a.CatalogProvider == repo.Provider &&
		repo.CloneURL == remote+".git" && (repo.WebURL == "" || repo.WebURL == remote)
}

func (b *mysqlMongoProjectExportBuilder) collectMRRepositoryAnchors(ctx context.Context, project *mysqlFrozenMigrationProject,
	observations []mysqlMongoMRHistoryState, lineage []MySQLMongoMRSourceLineage, ids []string,
) error {
	repositories, err := readMySQLMongoMRCatalogCoordinates(ctx, project, ids)
	if err != nil {
		return err
	}
	// The narrow witness accounts for the whole source MR ledger and
	// repository catalog. An orphan can be invisible to the scoped join.
	var mrs, repos int
	err = project.tx.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM (SELECT 1 FROM mr_delivery_states LIMIT ?) AS bounded_mrs),
		(SELECT COUNT(*) FROM (SELECT 1 FROM repositories LIMIT ?) AS bounded_repositories)`,
		len(observations)+1, len(repositories)+1).Scan(&mrs, &repos)
	if err != nil || mrs != len(observations) || repos != len(repositories) {
		return errors.New("MySQL MR repository anchors do not cover the complete original MR and repository ledgers")
	}
	if err := requireMySQLMongoMRRepositoryTable(ctx, project.tx); err != nil {
		return err
	}
	byRemote := make(map[string]string)
	for i, state := range observations {
		link := lineage[i].withRemoteNamespace(state.MRProject)
		repo, found := repositories[link.RepositoryID]
		anchor := MySQLMongoMRRepositoryAnchor{
			ProjectID: state.ProjectID, RepositoryID: link.RepositoryID, CatalogProvider: repo.Provider,
			Provider: link.Provider, Host: link.Host, RemoteRepository: link.RemoteRepository,
		}
		if !found || !anchor.matchesObservation(state, link) || !anchor.MatchesRepository(repo) {
			return errors.New("MySQL MR repository anchor requires an exact scoped catalog entry and hosted coordinates")
		}
		remote := anchor.Host + "/" + anchor.RemoteRepository
		if id, seen := byRemote[remote]; seen && id != anchor.RepositoryID {
			return errors.New("MySQL MR repository anchors contain ambiguous local repository identities")
		}
		byRemote[remote] = anchor.RepositoryID
		if err := b.row(mysqlMongoMRHistoryRow, state.key(), state, link, anchor); err != nil {
			return err
		}
	}
	b.snapshot.Plan.Counts.MRRepositoryAnchors = len(repositories)
	return nil
}

func readMySQLMongoMRCatalogCoordinates(ctx context.Context, project *mysqlFrozenMigrationProject, ids []string) (map[string]domain.Repository, error) {
	repositories := make(map[string]domain.Repository, len(ids))
	for batch := range slices.Chunk(ids, mysqlMongoMRLineageBatchSize) {
		if err := readMySQLMongoMRCatalogBatch(ctx, project, batch, repositories); err != nil {
			return nil, err
		}
	}
	return repositories, nil
}

func readMySQLMongoMRCatalogBatch(ctx context.Context, project *mysqlFrozenMigrationProject, ids []string, out map[string]domain.Repository) error {
	projectID := project.project.ID
	addresses, params := mysqlMongoMRLineageIDs(ids, projectID)
	// Neither credentials nor the complete repository payload are read.
	// Clone and web values are accepted only if they equal the canonical
	// HTTPS coordinates encoded by the corresponding MR key.
	rows, err := project.tx.QueryContext(ctx, `SELECT id, project_id,
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.id')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.id')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.projectId')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.projectId')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.provider')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.provider')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.cloneUrl')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.cloneUrl')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.webUrl')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.webUrl')), NULL),
		COALESCE(JSON_TYPE(JSON_EXTRACT(payload, '$.webUrl')), 'NULL')
		FROM repositories WHERE project_id = ? AND id IN (`+addresses+`)`, params...)
	if err != nil {
		return errors.New("could not read original MySQL MR repository coordinates")
	}
	defer rows.Close()
	for rows.Next() {
		var repo domain.Repository
		var payloadID, payloadProject, provider, clone, web sql.NullString
		var webType string
		if err := rows.Scan(&repo.ID, &repo.ProjectID, &payloadID, &payloadProject, &provider, &clone, &web, &webType); err != nil ||
			repo.ProjectID != projectID || !slices.Contains(ids, repo.ID) ||
			payloadID != (sql.NullString{String: repo.ID, Valid: true}) ||
			payloadProject != (sql.NullString{String: repo.ProjectID, Valid: true}) || !provider.Valid || !clone.Valid ||
			!web.Valid && webType != "NULL" {
			return errors.New("MySQL MR repository coordinates lack exact catalog ownership")
		}
		repo.Provider, repo.CloneURL, repo.WebURL = provider.String, clone.String, web.String
		out[repo.ID] = repo
	}
	if rows.Err() != nil || rows.Close() != nil {
		return errors.New("could not complete the original MySQL MR repository coordinate scan")
	}
	return nil
}
