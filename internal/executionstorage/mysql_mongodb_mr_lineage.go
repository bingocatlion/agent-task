// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"agentflow/internal/domain"
)

const (
	mysqlMongoMRLineageNoRepository = "missing-explicit-issue-reference"
	mysqlMongoMRLineageAmbiguous    = "ambiguous-explicit-issue-reference"
	mysqlMongoMRLineageUnscoped     = "repository-not-verified-in-source-project"
	mysqlMongoMRLineageScoped       = "source-project-issue-repository-reference"

	mysqlMongoMaxIssueMRReferencesBytes = 64 << 10
	mysqlMongoMRLineageBatchSize        = 200
)

// MySQLMongoMRSourceLineage records what can be attributed at the source
// freeze. RepositoryID links an explicit Issue reference to its project-scoped
// repository at that time. The remote namespace, when encoded in the ledger
// key, comes from the key itself. Neither establishes a Run or attempt.
type MySQLMongoMRSourceLineage struct {
	RepositoryEvidence string
	RepositoryID       string
	Provider           string
	Host               string
	RemoteRepository   string
}

func (l MySQLMongoMRSourceLineage) valid(projectKey string) bool {
	remote := l.withRemoteNamespace(projectKey)
	if remote != l {
		return false
	}
	switch l.RepositoryEvidence {
	case mysqlMongoMRLineageScoped:
		return validMySQLMongoMRRepositoryID(l.RepositoryID)
	case mysqlMongoMRLineageNoRepository, mysqlMongoMRLineageAmbiguous, mysqlMongoMRLineageUnscoped:
		return l.RepositoryID == ""
	default:
		return false
	}
}

func validMySQLMongoMRRepositoryID(id string) bool {
	return validMRHistoryIdentity(id) && utf8.RuneCountInString(id) <= 64 && !strings.ContainsAny(id, "\x00\r\n\t")
}

func (l MySQLMongoMRSourceLineage) withRemoteNamespace(mrProject string) MySQLMongoMRSourceLineage {
	l.Provider, l.Host, l.RemoteRepository = "", "", ""
	if provider, host, remote, ok := domain.ExternalMRProject(mrProject); ok {
		if mrProject == domain.MRProjectGHE+host+"/"+remote || mrProject == domain.MRProjectGitLab+host+"/"+remote {
			l.Provider, l.Host, l.RemoteRepository = provider, host, remote
		}
	} else if remote, ok := strings.CutPrefix(mrProject, "github:"); ok {
		owner, repository, _ := strings.Cut(remote, "/")
		if owner != "." && owner != ".." && repository != "." && repository != ".." &&
			domain.IsGitHubPRURL("https://github.com/"+remote+"/pull/1") {
			l.Provider, l.Host, l.RemoteRepository = domain.GitPlatformGitHub, "github.com", remote
		}
	}
	return l
}

func (b *mysqlMongoProjectExportBuilder) collectMRLineage(ctx context.Context, project *mysqlFrozenMigrationProject, observations []mysqlMongoMRHistoryState, repositoryAnchors bool) error {
	if len(observations) == 0 && !repositoryAnchors {
		return nil
	}
	byIssue := make(map[string][]int)
	for i, observation := range observations {
		byIssue[observation.IssueID] = append(byIssue[observation.IssueID], i)
	}
	lineage := make([]MySQLMongoMRSourceLineage, len(observations))
	var issueIDs []string
	for id := range byIssue {
		issueIDs = append(issueIDs, id)
	}
	slices.Sort(issueIDs)
	// Keep all lookups in the same source transaction as the MR ledger.
	for batch := range slices.Chunk(issueIDs, mysqlMongoMRLineageBatchSize) {
		if err := collectMySQLMongoMRIssueReferences(ctx, project, batch, byIssue, observations, lineage); err != nil {
			return err
		}
	}
	var repositoryIDs []string
	for _, link := range lineage {
		if link.RepositoryID != "" {
			repositoryIDs = append(repositoryIDs, link.RepositoryID)
		}
	}
	slices.Sort(repositoryIDs)
	repositoryIDs = slices.Compact(repositoryIDs)
	if repositoryAnchors {
		return b.collectMRRepositoryAnchors(ctx, project, observations, lineage, repositoryIDs)
	}
	repositories, err := readMySQLMongoMRRepositories(ctx, project, repositoryIDs)
	if err != nil {
		return err
	}
	for i, observation := range observations {
		link := lineage[i]
		if link.RepositoryID != "" && !repositories[link.RepositoryID] {
			link = MySQLMongoMRSourceLineage{RepositoryEvidence: mysqlMongoMRLineageUnscoped}
		}
		if err := b.row(mysqlMongoMRHistoryRow, observation.key(), observation, link.withRemoteNamespace(observation.MRProject)); err != nil {
			return err
		}
	}
	return nil
}

func collectMySQLMongoMRIssueReferences(ctx context.Context, project *mysqlFrozenMigrationProject, ids []string, byIssue map[string][]int,
	observations []mysqlMongoMRHistoryState, lineage []MySQLMongoMRSourceLineage,
) error {
	addresses, params := mysqlMongoMRLineageIDs(ids, mysqlMongoMaxIssueMRReferencesBytes, project.project.ID)
	rows, err := project.tx.QueryContext(ctx, `SELECT i.id, i.project_id,
		IF(JSON_TYPE(JSON_EXTRACT(i.payload, '$.id')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.id')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(i.payload, '$.projectId')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(i.payload, '$.projectId')), NULL),
		CASE WHEN OCTET_LENGTH(JSON_EXTRACT(i.payload, '$.deliveryMrs')) > ? THEN NULL
			ELSE COALESCE(JSON_EXTRACT(i.payload, '$.deliveryMrs'), JSON_ARRAY()) END
		FROM issues AS i
		WHERE i.project_id = ? AND i.id IN (`+addresses+`)`, params...)
	if err != nil {
		return errors.New("could not read frozen MySQL Issue MR references")
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id, owningProject string
		var payloadID, payloadProject sql.NullString
		var raw []byte
		if err := rows.Scan(&id, &owningProject, &payloadID, &payloadProject, &raw); err != nil ||
			owningProject != project.project.ID || payloadID != (sql.NullString{String: id, Valid: true}) ||
			payloadProject != (sql.NullString{String: owningProject, Valid: true}) || !slices.Contains(ids, id) {
			return errors.New("frozen MySQL Issue MR references lack exact original Issue ownership")
		}
		links, err := readMySQLMongoMRIssueLinks(raw)
		if err != nil {
			return err
		}
		for _, index := range byIssue[id] {
			link, found := links[observations[index].key()]
			if !found {
				link.RepositoryEvidence = mysqlMongoMRLineageNoRepository
			}
			lineage[index] = link
		}
		count++
	}
	if rows.Err() != nil || count != len(ids) {
		return errors.New("could not read every original Issue for frozen MySQL MR lineage")
	}
	return rows.Close()
}

// Only the explicitly stored key and repository ID are inputs. In particular
// the legacy deliveryMrUrl scalar and the URL inside a reference are ignored.
func readMySQLMongoMRIssueLinks(raw []byte) (map[string]MySQLMongoMRSourceLineage, error) {
	var refs []map[string]json.RawMessage
	if len(raw) == 0 || json.Unmarshal(raw, &refs) != nil {
		return nil, errors.New("frozen MySQL Issue MR references are malformed or exceed their bound")
	}
	links := make(map[string]MySQLMongoMRSourceLineage, len(refs))
	for _, ref := range refs {
		var key mysqlMongoMRHistoryState
		if json.Unmarshal(ref["project"], &key.MRProject) != nil || json.Unmarshal(ref["iid"], &key.MRIID) != nil ||
			key.MRProject == "" || key.MRIID <= 0 {
			continue
		}
		address := key.key()
		var repositoryID string
		if _, exists := links[address]; exists {
			links[address] = MySQLMongoMRSourceLineage{RepositoryEvidence: mysqlMongoMRLineageAmbiguous}
		} else if json.Unmarshal(ref["repositoryId"], &repositoryID) == nil && validMySQLMongoMRRepositoryID(repositoryID) {
			links[address] = MySQLMongoMRSourceLineage{RepositoryEvidence: mysqlMongoMRLineageScoped, RepositoryID: repositoryID}
		} else {
			links[address] = MySQLMongoMRSourceLineage{RepositoryEvidence: mysqlMongoMRLineageNoRepository}
		}
	}
	return links, nil
}

func mysqlMongoMRLineageIDs(ids []string, prefix ...any) (string, []any) {
	params := make([]any, 0, len(prefix)+len(ids))
	params = append(params, prefix...)
	for _, id := range ids {
		params = append(params, id)
	}
	return strings.TrimSuffix(strings.Repeat("?,", len(ids)), ","), params
}

func readMySQLMongoMRRepositories(ctx context.Context, project *mysqlFrozenMigrationProject, ids []string) (map[string]bool, error) {
	repositories := make(map[string]bool, len(ids))
	for batch := range slices.Chunk(ids, mysqlMongoMRLineageBatchSize) {
		addresses, params := mysqlMongoMRLineageIDs(batch, project.project.ID)
		rows, err := project.tx.QueryContext(ctx, `SELECT r.id, r.project_id,
			IF(JSON_TYPE(JSON_EXTRACT(r.payload, '$.id')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(r.payload, '$.id')), NULL),
			IF(JSON_TYPE(JSON_EXTRACT(r.payload, '$.projectId')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(r.payload, '$.projectId')), NULL)
			FROM repositories AS r
			WHERE r.project_id = ? AND r.id IN (`+addresses+`)`, params...)
		if err != nil {
			return nil, errors.New("could not read frozen MySQL project repository identities for MR lineage")
		}
		for rows.Next() {
			var id, owningProject string
			var payloadID, payloadProject sql.NullString
			if err := rows.Scan(&id, &owningProject, &payloadID, &payloadProject); err != nil {
				rows.Close()
				return nil, errors.New("could not decode a frozen MySQL repository identity for MR lineage")
			}
			if owningProject == project.project.ID && payloadID == (sql.NullString{String: id, Valid: true}) &&
				payloadProject == (sql.NullString{String: owningProject, Valid: true}) && slices.Contains(batch, id) {
				repositories[id] = true
			}
		}
		scanErr, closeErr := rows.Err(), rows.Close()
		if scanErr != nil || closeErr != nil {
			return nil, errors.New("could not complete the frozen MySQL project repository scan for MR lineage")
		}
	}
	if len(ids) > 0 {
		if err := requireMySQLMongoMRRepositoryTable(ctx, project.tx); err != nil {
			return nil, err
		}
	}
	return repositories, nil
}

func requireMySQLMongoMRRepositoryTable(ctx context.Context, tx *sql.Tx) error {
	// The SELECT acquired a metadata lock that protects this check.
	var transactional bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'repositories'
			AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB')`).Scan(&transactional)
	if err != nil || !transactional {
		return errors.New("MySQL MR lineage requires an InnoDB repository table")
	}
	return nil
}
