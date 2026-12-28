// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
)

// ScyllaMySQLFamilyDependencies is the private, credential-free authority
// evidence attached to an approved v46 family archive.
type ScyllaMySQLFamilyDependencies struct {
	Projects []ScyllaMySQLFamilyProject `json:"projects"`
	Accounts []ScyllaMySQLFamilyAccount `json:"accounts"`
}

type ScyllaMySQLFamilyProject struct {
	ID         string                 `json:"id"`
	OwnerID    int64                  `json:"ownerId"`
	Members    []domain.ProjectMember `json:"members"`
	ArchivedAt *time.Time             `json:"archivedAt,omitempty"`
	ArchivedBy int64                  `json:"archivedBy,omitempty"`
}

type ScyllaMySQLFamilyAccount struct {
	ID            int64  `json:"id"`
	CanonicalName string `json:"canonicalName"`
	PlatformRole  string `json:"platformRole,omitempty"`
	State         string `json:"state"`
}

func (d ScyllaMySQLFamilyDependencies) Digest() (string, error) {
	payload, err := json.Marshal(d)
	if err != nil {
		return "", err
	}
	return mysqlReverseHash(string(payload) + "\n"), nil
}

type ScyllaMySQLFamilyAuthorityReceipt struct {
	Kind                    string `json:"kind"`
	PlanSHA256              string `json:"planSha256"`
	ArchiveSHA256           string `json:"archiveSha256"`
	DependencySHA256        string `json:"dependencySha256"`
	CandidateIdentitySHA256 string `json:"candidateIdentitySha256"`
	Projects                int    `json:"projects"`
	Accounts                int    `json:"accounts"`
	WorkflowRevisions       int    `json:"workflowRevisions"`
	WorkflowsSHA256         string `json:"workflowsSha256"`
}

// VerifyScyllaMySQLFamilyAuthority reads the prepared destination with the
// independent verifier. This receipt does not authorize staging or startup.
func VerifyScyllaMySQLFamilyAuthority(ctx context.Context, db *sql.DB, target MySQLReverseCandidate,
	plan, archive, dependency string, expected ScyllaMySQLFamilyDependencies, workflows []domain.WorkflowDefinition,
) (ScyllaMySQLFamilyAuthorityReceipt, error) {
	var zero ScyllaMySQLFamilyAuthorityReceipt
	if err := target.validate(); err != nil {
		return zero, err
	}
	digest, err := expected.Digest()
	if err != nil || !migrationDigestPattern.MatchString(plan) || !migrationDigestPattern.MatchString(archive) ||
		!migrationDigestPattern.MatchString(dependency) || digest != dependency || expected.Projects == nil || expected.Accounts == nil {
		return zero, errors.New("MySQL family authority requires the verified archive dependency digest")
	}
	if db == nil {
		return zero, errors.New("MySQL family authority requires a dedicated candidate reader")
	}
	if workflows == nil {
		return zero, errors.New("MySQL family authority requires the archived workflow revision inventory")
	}
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	defer release()
	checkFence := func(q mysqlReverseQueries) error {
		return checkScyllaMySQLCandidateStageFence(ctx, q, target, false, false, false, ScyllaMySQLReverseInsightFormat)
	}
	if err := checkFence(conn); err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	defer tx.Rollback()
	if err := checkScyllaMySQLFamilyAuthority(ctx, tx, expected); err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	if err := checkMySQLScyllaFamilyWorkflows(ctx, tx, workflows); err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	if err := checkFence(tx); err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	if err := tx.Commit(); err != nil {
		return zero, sanitizeMySQLReverseCandidateError(err)
	}
	return newScyllaMySQLFamilyAuthorityReceipt(target, plan, archive, dependency, expected, workflows)
}

func newScyllaMySQLFamilyAuthorityReceipt(target MySQLReverseCandidate, plan, archive, dependency string,
	expected ScyllaMySQLFamilyDependencies, workflows []domain.WorkflowDefinition,
) (ScyllaMySQLFamilyAuthorityReceipt, error) {
	body, err := json.Marshal(workflows)
	if err != nil {
		return ScyllaMySQLFamilyAuthorityReceipt{}, err
	}
	return ScyllaMySQLFamilyAuthorityReceipt{Kind: "scylladb-mysql-cutover-family-authority",
		PlanSHA256: plan, ArchiveSHA256: archive, DependencySHA256: dependency,
		CandidateIdentitySHA256: mysqlReverseCandidateIdentity(target), Projects: len(expected.Projects), Accounts: len(expected.Accounts),
		WorkflowRevisions: len(workflows), WorkflowsSHA256: mysqlReverseHash(string(body) + "\n")}, nil
}

func checkScyllaMySQLFamilyAuthority(ctx context.Context, tx *sql.Tx, expected ScyllaMySQLFamilyDependencies) error {
	for _, account := range expected.Accounts {
		// SQL does not currently reserve retired historical identities. A missing
		// row alone cannot prove that a later signup will not reuse the ID.
		if account.State != "active" {
			return errors.New("MySQL family authority requires an audited reservation for retired accounts")
		}
		var id int64
		var login, platformRole string
		var ambiguous bool
		err := tx.QueryRowContext(ctx, `SELECT u.id, COALESCE(u.login_name, ''), COALESCE(u.platform_role, ''),
			EXISTS(SELECT 1 FROM users AS other WHERE other.id <> u.id AND LOWER(TRIM(other.login_name)) = ?)
			FROM users AS u WHERE u.id = ?`, account.CanonicalName, account.ID).
			Scan(&id, &login, &platformRole, &ambiguous)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (id != account.ID || ambiguous ||
			accountstore.CanonicalLogin(login) != account.CanonicalName || platformRole != account.PlatformRole) {
			return errors.New("MySQL family candidate account identity or platform role differs from the approved archive")
		}
		if err != nil {
			return err
		}
	}
	for _, project := range expected.Projects {
		current, err := readMySQLMigrationProject(ctx, tx, project.ID)
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("MySQL family candidate is missing an approved project")
		}
		if err != nil {
			return err
		}
		if current.OwnerUserID == nil || *current.OwnerUserID != project.OwnerID ||
			current.Archived != (project.ArchivedAt != nil) || len(current.Members) != len(project.Members) {
			return errors.New("MySQL family candidate project authority differs from the approved archive")
		}
		for i, member := range current.Members {
			role, _ := domain.NormalizeProjectMemberRole(member.Role)
			if (domain.ProjectMember{UserID: member.UserID, Role: role}) != project.Members[i] {
				return errors.New("MySQL family candidate project member role differs from the approved archive")
			}
		}
		if project.ArchivedAt != nil {
			var at string
			var actor int64
			err := tx.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(payload, '$.archivedAt')),
				COALESCE(JSON_EXTRACT(payload, '$.archivedBy'), 0) FROM projects WHERE id = ?`, project.ID).Scan(&at, &actor)
			if err != nil {
				return err
			}
			archivedAt, err := time.Parse(time.RFC3339Nano, at)
			if err != nil || !archivedAt.Equal(*project.ArchivedAt) || actor != project.ArchivedBy {
				return errors.New("MySQL family candidate project archive history differs from the approved archive")
			}
		}
	}
	return nil
}
