// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func LinkRepository(ctx context.Context, tx *sql.Tx, binding storage.RuntimeRepository) (storage.RuntimeRepository, bool, error) {
	result, err := tx.ExecContext(ctx, `INSERT INTO repository_bindings(id,project,remote,openspec_root)
		VALUES(?,?,?,?) ON CONFLICT(project,remote,openspec_root) DO NOTHING`, binding.ID, binding.Project, binding.Remote, binding.OpenSpecRoot)
	if err != nil {
		return storage.RuntimeRepository{}, false, err
	}
	if count, err := result.RowsAffected(); err != nil || count != 0 {
		return binding, count == 1, err
	}
	err = tx.QueryRowContext(ctx, `SELECT id FROM repository_bindings WHERE project=? AND remote=? AND openspec_root=?`,
		binding.Project, binding.Remote, binding.OpenSpecRoot).Scan(&binding.ID)
	return binding, false, err
}

func ReadRepository(ctx context.Context, tx *sql.Tx, project, id string) (storage.RuntimeRepository, error) {
	var binding storage.RuntimeRepository
	err := tx.QueryRowContext(ctx, `SELECT id,project,remote,openspec_root
		FROM repository_bindings WHERE project=? AND id=?`, project, id).
		Scan(&binding.ID, &binding.Project, &binding.Remote, &binding.OpenSpecRoot)
	return binding, err
}

func ListRepositories(ctx context.Context, tx *sql.Tx, project string) ([]storage.RuntimeRepository, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,remote,openspec_root FROM repository_bindings WHERE project=? ORDER BY id`, project)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	bindings := []storage.RuntimeRepository{}
	for rows.Next() {
		binding := storage.RuntimeRepository{Project: project}
		if err := rows.Scan(&binding.ID, &binding.Remote, &binding.OpenSpecRoot); err != nil {
			return nil, err
		}
		bindings = append(bindings, binding)
	}
	return bindings, rows.Err()
}

func ReadBranchInventory(ctx context.Context, tx *sql.Tx, repository string) (storage.RuntimeBranchInventory, error) {
	out := storage.RuntimeBranchInventory{Branches: []storage.RepositoryBranch{}}
	var raw []byte
	var observed int64
	err := tx.QueryRowContext(ctx, `SELECT version,default_branch,refs_json,observed_at
		FROM repository_branch_inventories WHERE repository_id=?`, repository).
		Scan(&out.Version, &out.DefaultBranch, &raw, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	if err := json.Unmarshal(raw, &out.Branches); err != nil {
		return storage.RuntimeBranchInventory{}, err
	}
	at := time.UnixMilli(observed).UTC()
	out.ObservedAt = &at
	return out, nil
}

// SaveBranchInventory replaces the observed refs and removes targets for deleted branches in the caller's transaction.
func SaveBranchInventory(ctx context.Context, tx *sql.Tx, repository, branch string, version int64, refs []byte, observedAt int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO repository_branch_inventories(repository_id,version,default_branch,refs_json,observed_at)
		VALUES(?,?,?,?,?)
		ON CONFLICT(repository_id) DO UPDATE SET version=excluded.version,default_branch=excluded.default_branch,
		refs_json=excluded.refs_json,observed_at=excluded.observed_at`,
		repository, version, branch, refs, observedAt); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM repository_graph_targets WHERE repository_id=?
		AND branch NOT IN (SELECT json_extract(value,'$.name') FROM json_each(?))`, repository, string(refs))
	return err
}

func ReplaceRepositoryRefPolicy(ctx context.Context, tx *sql.Tx, ref storage.RepositoryRef, policy storage.RuntimeRefPolicy) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO repository_ref_policies(repository_id,version,mode) VALUES(?,?,?)
		ON CONFLICT(repository_id) DO UPDATE SET version=excluded.version,mode=excluded.mode`, ref.RepositoryID, policy.Version, policy.Mode); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM repository_ref_grants WHERE repository_id=?`, ref.RepositoryID); err != nil {
		return err
	}
	for agent, branches := range policy.Grants {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM agent_project_access WHERE project=? AND agent_id=? AND enabled=1`,
			ref.Project, agent).Scan(&exists); err != nil {
			return err
		}
		for _, branch := range branches {
			if _, err := tx.ExecContext(ctx, `INSERT INTO repository_ref_grants(repository_id,agent_id,branch) VALUES(?,?,?)`,
				ref.RepositoryID, agent, branch); err != nil {
				return err
			}
		}
	}
	return nil
}

func ReadRepositoryRefPolicy(ctx context.Context, tx *sql.Tx, repository string) (storage.RuntimeRefPolicy, error) {
	out := storage.RuntimeRefPolicy{Mode: "project", Grants: map[string][]string{}}
	err := tx.QueryRowContext(ctx, `SELECT version,mode FROM repository_ref_policies WHERE repository_id=?`, repository).
		Scan(&out.Version, &out.Mode)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT agent_id,branch FROM repository_ref_grants WHERE repository_id=? ORDER BY agent_id,branch`, repository)
	if err != nil {
		return storage.RuntimeRefPolicy{}, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var agent, branch string
		if err := rows.Scan(&agent, &branch); err != nil {
			return storage.RuntimeRefPolicy{}, err
		}
		out.Grants[agent] = append(out.Grants[agent], branch)
	}
	return out, rows.Err()
}

// ReadAgentRepositoryRefs returns nil for project-wide access and an explicit set for restricted access.
func ReadAgentRepositoryRefs(ctx context.Context, tx *sql.Tx, repository, agent string) (map[string]bool, error) {
	var mode string
	err := tx.QueryRowContext(ctx, `SELECT mode FROM repository_ref_policies WHERE repository_id=?`, repository).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && mode == "project") {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT branch FROM repository_ref_grants WHERE repository_id=? AND agent_id=?`, repository, agent)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	branches := map[string]bool{}
	for rows.Next() {
		var branch string
		if err := rows.Scan(&branch); err != nil {
			return nil, err
		}
		branches[branch] = true
	}
	return branches, rows.Err()
}
