// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const ruleSetReceiptLockNamespace = 0x4d525345

func (s *Schema) CreateRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetInput, defaults string) (storage.RuleSet, error) {
	return s.createRuntimeRuleSetOn(ctx, s.pool, tenant, token, in, defaults)
}

func (s *Schema) createRuntimeRuleSetOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleSetInput, defaults string) (storage.RuleSet, error) {
	return runKeyedRuleCatalogCommand(ctx, s, writer, tenant, in.RequestID, func(tx pgx.Tx, receipts storage.RuleCatalogReceiptWriter) (storage.RuleSet, error) {
		actor, err := requireRuntimeOwner(ctx, tx, tenant, token)
		if err != nil {
			return storage.RuleSet{}, err
		}
		if in.RequestID != "" {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2 || chr(31) || $3))`,
				ruleSetReceiptLockNamespace, tenant, in.Slug); err != nil {
				return storage.RuleSet{}, err
			}
		}
		return in.RecordCreation(ctx, receipts, defaults, func(input storage.RuleSetInput) (storage.RuleSet, error) {
			result := storage.RuleSet{RuleSetInput: input, Author: actor.ID}
			err := tx.QueryRow(ctx, `INSERT INTO mantis.rule_sets(tenant_id,slug,name,is_global,author,created_at,default_vars)
				VALUES($1,$2,$3,$4,$5,clock_timestamp(),$6) ON CONFLICT DO NOTHING RETURNING created_at`,
				tenant, input.Slug, input.Name, input.Global, actor.ID, defaults).Scan(&result.CreatedAt)
			if errors.Is(err, pgx.ErrNoRows) {
				return storage.RuleSet{}, claimFault("CONFLICT", "This rule set already exists.")
			}
			result.CreatedAt = result.CreatedAt.UTC()
			return result, err
		})
	})
}

func requireRuntimeRuleSet(ctx context.Context, tx pgx.Tx, tenant, slug string, lock bool) error {
	query := `SELECT slug FROM mantis.rule_sets WHERE tenant_id=$1 AND slug=$2`
	if lock {
		query += ` FOR NO KEY UPDATE`
	}
	var present string
	err := tx.QueryRow(ctx, query, tenant, slug).Scan(&present)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("NOT_FOUND", "Rule set not found.")
	}
	return err
}

func runtimeLatestRuleRelease(ctx context.Context, tx pgx.Tx, tenant, slug string) (int, error) {
	var release int
	err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(release),0) FROM mantis.rule_set_releases WHERE tenant_id=$1 AND slug=$2`, tenant, slug).Scan(&release)
	return release, err
}

func (s *Schema) WriteRuntimeRuleFile(ctx context.Context, tenant, token string, in storage.RuleFileInput, selector string, template bool) (storage.RuleFileVersion, error) {
	return s.writeRuntimeRuleFileOn(ctx, s.pool, tenant, token, in, selector, template)
}

func (s *Schema) writeRuntimeRuleFileOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleFileInput, selector string, template bool) (storage.RuleFileVersion, error) {
	if in.ExpectedVersion == nil {
		return storage.RuleFileVersion{}, claimFault("VALIDATION", "Supply an expected draft version.")
	}
	return runKeyedRuleCatalogCommand(ctx, s, writer, tenant, in.RequestID, func(tx pgx.Tx, receipts storage.RuleCatalogReceiptWriter) (storage.RuleFileVersion, error) {
		actor, err := authorizeRuntimeRuleGrant(ctx, tx, storage.ProjectKey{Tenant: tenant}, token,
			storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
		if err != nil {
			return storage.RuleFileVersion{}, err
		}
		if err := requireRuntimeRuleSet(ctx, tx, tenant, in.RuleSet, true); err != nil {
			return storage.RuleFileVersion{}, err
		}
		return in.RecordDraft(ctx, receipts, actor, credentialDigest(token), selector, template, func() (storage.RuleFileVersion, error) {
			result := storage.RuleFileVersion{RuleSet: in.RuleSet, LogicalPath: in.LogicalPath, Target: in.Target, MergeMode: in.MergeMode,
				Body: in.Body, AppliesToLabels: in.AppliesToLabels, Template: template, RuleDelivery: in.RuleDelivery}
			if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0),clock_timestamp() FROM mantis.rule_file_versions
				WHERE tenant_id=$1 AND slug=$2 AND logical_path=$3 AND target=$4 AND selector=$5`,
				tenant, in.RuleSet, in.LogicalPath, in.Target, selector).Scan(&result.Version, &result.CreatedAt); err != nil {
				return result, err
			}
			if result.Version != *in.ExpectedVersion {
				return result, claimFault("VERSION_CONFLICT", "The draft changed. Read its current version before editing it.")
			}
			result.Version++
			result.Author, result.CreatedAt = actor.ID, result.CreatedAt.UTC()
			payload, err := json.Marshal(result)
			if err != nil {
				return result, err
			}
			_, err = tx.Exec(ctx, `INSERT INTO mantis.rule_file_versions(tenant_id,slug,logical_path,target,selector,version,payload)
				VALUES($1,$2,$3,$4,$5,$6,$7)`, tenant, in.RuleSet, in.LogicalPath, in.Target, selector, result.Version, string(payload))
			if err != nil || actor.Owner {
				return result, err
			}
			_, err = appendTaskEvent(ctx, tx, storage.ProjectKey{Tenant: tenant, Project: actor.Project}, "", actor.ID, "rule.draft_changed", in.RuleSet, result.CreatedAt)
			return result, err
		})
	})
}

func (s *Schema) ReleaseRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetReleaseInput, defaults, fingerprint string) (storage.RuleSetRelease, error) {
	return s.releaseRuntimeRuleSetOn(ctx, s.pool, tenant, token, in, defaults, fingerprint)
}

func (s *Schema) releaseRuntimeRuleSetOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleSetReleaseInput, defaults, fingerprint string) (storage.RuleSetRelease, error) {
	out := storage.RuleSetRelease{RuleSet: in.RuleSet}
	if in.ExpectedRelease == nil {
		return out, claimFault("VALIDATION", "Supply an expected release.")
	}
	readReceipt := func(tx pgx.Tx) (storage.RuleSetRelease, error) {
		prior, priorHash, err := readRuntimeRuleReceipt(ctx, tx, tenant, in.RuleSet, in.RequestID)
		if err == nil && priorHash != fingerprint {
			return storage.RuleSetRelease{}, claimFault("CONFLICT", "This request ID was already used with different release parameters.")
		}
		return prior, err
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, err := requireRuntimeOwner(ctx, tx, tenant, token)
		if err != nil {
			return err
		}
		if err := requireRuntimeRuleSet(ctx, tx, tenant, in.RuleSet, true); err != nil {
			return err
		}
		prior, err := readReceipt(tx)
		if err == nil {
			out = prior
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		latest, err := runtimeLatestRuleRelease(ctx, tx, tenant, in.RuleSet)
		if err != nil {
			return err
		}
		if latest != *in.ExpectedRelease {
			return claimFault("VERSION_CONFLICT", "The latest release changed. Read it before publishing.")
		}
		if err := verifyRuntimeRuleDraft(ctx, tx, tenant, in.RuleSet, in.ExpectedDraft); err != nil {
			return err
		}
		chosenDefaults := defaults
		if in.DefaultVars == nil {
			chosenDefaults, err = readRuntimeRuleDefaults(ctx, tx, tenant, in.RuleSet, latest)
			if err != nil {
				return err
			}
		}
		out.Release, out.Notes, out.Author = latest+1, in.Notes, actor.ID
		return publishRuntimeRuleRelease(ctx, tx, tenant, in, chosenDefaults, fingerprint, &out)
	})
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.RuleSetRelease, error) {
		if _, err := requireRuntimeOwner(ctx, tx, tenant, token); err != nil {
			return storage.RuleSetRelease{}, err
		}
		return readReceipt(tx)
	})
}

func readRuntimeRuleReceipt(ctx context.Context, tx pgx.Tx, tenant, slug, requestID string) (storage.RuleSetRelease, string, error) {
	out := storage.RuleSetRelease{RuleSet: slug}
	var notes []byte
	var fingerprint string
	err := tx.QueryRow(ctx, `SELECT release,notes,author,created_at,fingerprint FROM mantis.rule_set_releases
		WHERE tenant_id=$1 AND slug=$2 AND request_id=$3`, tenant, slug, requestID).
		Scan(&out.Release, &notes, &out.Author, &out.CreatedAt, &fingerprint)
	out.Notes, out.CreatedAt = string(notes), out.CreatedAt.UTC()
	return out, fingerprint, err
}

func verifyRuntimeRuleDraft(ctx context.Context, tx pgx.Tx, tenant, slug, expected string) error {
	if expected == "" {
		return nil
	}
	files, err := readRuntimeRuleFiles(ctx, tx, tenant, slug, 0, true, true)
	if err != nil {
		return err
	}
	digest, err := storage.RuleDraftDigest(files)
	if err == nil && digest != expected {
		return claimFault("VERSION_CONFLICT", "The draft changed. Review it again before publishing.")
	}
	return err
}

func publishRuntimeRuleRelease(ctx context.Context, tx pgx.Tx, tenant string, in storage.RuleSetReleaseInput, defaults, fingerprint string, out *storage.RuleSetRelease) error {
	err := tx.QueryRow(ctx, `INSERT INTO mantis.rule_set_releases(tenant_id,slug,release,request_id,fingerprint,notes,author,created_at,default_vars)
		VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp(),$8) RETURNING created_at`,
		tenant, in.RuleSet, out.Release, in.RequestID, fingerprint, []byte(out.Notes), out.Author, defaults).Scan(&out.CreatedAt)
	if err != nil {
		return err
	}
	out.CreatedAt = out.CreatedAt.UTC()
	frozen, err := tx.Exec(ctx, `INSERT INTO mantis.rule_set_release_files(tenant_id,slug,release,logical_path,target,selector,version)
		SELECT tenant_id,slug,$3,logical_path,target,selector,MAX(version) FROM mantis.rule_file_versions
		WHERE tenant_id=$1 AND slug=$2 GROUP BY tenant_id,slug,logical_path,target,selector`, tenant, in.RuleSet, out.Release)
	if err != nil {
		return err
	}
	if frozen.RowsAffected() == 0 {
		return claimFault("CONFLICT", "Add a draft file before releasing this rule set.")
	}
	return recordRuntimeRuleRelease(ctx, tx, tenant, *out)
}

func recordRuntimeRuleRelease(ctx context.Context, tx pgx.Tx, tenant string, release storage.RuleSetRelease) error {
	_, err := tx.Exec(ctx, `WITH affected AS MATERIALIZED (
		SELECT p.id FROM mantis.projects p JOIN mantis.rule_sets s ON s.tenant_id=p.tenant_id AND s.slug=$2
		WHERE p.tenant_id=$1 AND ((s.is_global AND NOT EXISTS (
			SELECT 1 FROM mantis.project_rule_sets b WHERE b.tenant_id=p.tenant_id AND b.project_id=p.id
				AND b.repository_id='' AND b.slug=s.slug AND b.pinned_release IS NOT NULL
		)) OR EXISTS (
			SELECT 1 FROM mantis.project_rule_sets b WHERE b.tenant_id=p.tenant_id AND b.project_id=p.id
				AND b.slug=s.slug AND b.pinned_release IS NULL
		)) ORDER BY p.id FOR NO KEY UPDATE OF p
	), advanced AS (
		UPDATE mantis.projects p SET event_cursor=p.event_cursor+1 FROM affected a
		WHERE p.tenant_id=$1 AND p.id=a.id RETURNING p.id,p.event_cursor
	)
	INSERT INTO mantis.project_events(tenant_id,project_id,cursor,actor,kind,status,created_at)
	SELECT $1,id,event_cursor,$3,'rule.released',$4,$5 FROM advanced`,
		tenant, release.RuleSet, release.Author, release.RuleSet+"@"+strconv.Itoa(release.Release), release.CreatedAt)
	return err
}

func (s *Schema) SetRuntimeRuleBinding(ctx context.Context, tenant, token string, in storage.RuleSetBinding, remove bool) (storage.RuleSetBinding, error) {
	return s.setRuntimeRuleBindingOn(ctx, s.pool, tenant, token, in, remove)
}

func (s *Schema) setRuntimeRuleBindingOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleSetBinding, remove bool) (storage.RuleSetBinding, error) {
	key := storage.ProjectKey{Tenant: tenant, Project: in.Project}
	binding := in.BindingValue()
	return runProjectReceiptCommand(ctx, s.pool, writer, in.RequestID, func(tx pgx.Tx, replayOnly bool) (storage.RuleSetBinding, error) {
		actor, expires, err := lookupRuntimeActor(ctx, tx, tenant, token)
		if err != nil {
			return storage.RuleSetBinding{}, err
		}
		if !actor.Owner {
			return storage.RuleSetBinding{}, claimFault("FORBIDDEN", "Owner permission is required.")
		}
		if err := requireRuntimeRuleSet(ctx, tx, tenant, in.RuleSet, !replayOnly); err != nil {
			return storage.RuleSetBinding{}, err
		}
		now, err := projectReceiptCommandClock(ctx, tx, key, expires, replayOnly)
		if err != nil {
			return storage.RuleSetBinding{}, err
		}
		if err := requireRuntimeRuleRepository(ctx, tx, key, in.RepositoryID); err != nil {
			return storage.RuleSetBinding{}, err
		}
		return in.Record(ctx, commandReceipts{tx, tenant}, remove, func() (storage.RuleSetBinding, error) {
			if replayOnly {
				return storage.RuleSetBinding{}, errUnknownTaskCommit
			}
			if in.Expected != nil {
				if err := checkRuntimeRuleBinding(ctx, tx, key, binding, *in.Expected); err != nil {
					return storage.RuleSetBinding{}, err
				}
			}
			return binding, saveRuntimeRuleBinding(ctx, tx, key, actor.ID, now, binding, remove)
		})
	})
}

func checkRuntimeRuleBinding(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, in storage.RuleSetBinding, expected storage.RuleSetBindingExpectation) error {
	var equal bool
	err := tx.QueryRow(ctx, `SELECT
		CASE WHEN $5 THEN EXISTS(SELECT 1 FROM mantis.project_rule_sets WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND slug=$4
			AND pinned_release IS NOT DISTINCT FROM $6 AND priority=$7)
		ELSE NOT EXISTS(SELECT 1 FROM mantis.project_rule_sets WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND slug=$4) END`,
		key.Tenant, key.Project, in.RepositoryID, in.RuleSet, expected.Exists, expected.PinnedRelease, expected.Priority).Scan(&equal)
	if err == nil && !equal {
		return claimFault("VERSION_CONFLICT", "The rule set binding changed. Read it before editing.")
	}
	return err
}

func saveRuntimeRuleBinding(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor string, now time.Time, in storage.RuleSetBinding, remove bool) error {
	args := []any{key.Tenant, key.Project, in.RepositoryID, in.RuleSet}
	query := `DELETE FROM mantis.project_rule_sets WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND slug=$4`
	if !remove {
		latest, err := runtimeLatestRuleRelease(ctx, tx, key.Tenant, in.RuleSet)
		if err != nil {
			return err
		}
		if latest == 0 || (in.PinnedRelease != nil && (*in.PinnedRelease < 1 || *in.PinnedRelease > latest)) {
			return claimFault("NOT_FOUND", "Requested rule set release not found.")
		}
		query = `INSERT INTO mantis.project_rule_sets(tenant_id,project_id,repository_id,slug,pinned_release,priority)
			VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(tenant_id,project_id,repository_id,slug) DO UPDATE
			SET pinned_release=EXCLUDED.pinned_release,priority=EXCLUDED.priority
			WHERE mantis.project_rule_sets.pinned_release IS DISTINCT FROM EXCLUDED.pinned_release
				OR mantis.project_rule_sets.priority<>EXCLUDED.priority`
		args = append(args, in.PinnedRelease, in.Priority)
	}
	changed, err := tx.Exec(ctx, query, args...)
	if err == nil && changed.RowsAffected() != 0 {
		_, err = appendTaskEvent(ctx, tx, key, "", actor, "project.rules_changed", in.RuleSet, now)
	}
	return err
}
