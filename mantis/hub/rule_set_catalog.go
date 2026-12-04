// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RuleSetScope = storage.RuleSetScope
type RuleSetSelection = storage.RuleSetSelection
type RuleSetQuery = storage.RuleSetQuery
type RuleSetDetails = storage.RuleSetDetails

func (s *Store) ListRuleSets(ctx context.Context, actor Actor, in RuleSetScope) ([]RuleSetSelection, error) {
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]RuleSetSelection, error) {
		if err := s.authorizeRuleRead(ctx, tx, actor, in); err != nil {
			return nil, err
		}
		return sqlite.ReadRuleSetCatalog(ctx, tx, in, "")
	})
}

func (s *Store) authorizeRuleRead(ctx context.Context, tx *sql.Tx, actor Actor, scope RuleSetScope) error {
	if scope.Project == "" && scope.RepositoryID == "" {
		return ownerOnly(actor)
	}
	if err := projectAccess(actor, scope.Project); err != nil {
		return err
	}
	if err := s.authorizeReadProjectTx(ctx, tx, actor, scope.Project); err != nil {
		return err
	}
	return requireRuleRepository(ctx, tx, scope.Project, scope.RepositoryID)
}

func (s *Store) GetRuleSet(ctx context.Context, actor Actor, in RuleSetQuery) (RuleSetDetails, error) {
	if !validID(in.RuleSet) || in.Release < 0 || (in.Draft && in.Release != 0) {
		return RuleSetDetails{}, fault("VALIDATION", "Supply the rule set and either a release or a draft selection.")
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RuleSetDetails, error) {
		scope, err := s.authorizeRuleSetQuery(ctx, tx, actor, in)
		if err != nil {
			return RuleSetDetails{}, err
		}
		catalog, err := sqlite.ReadRuleSetCatalog(ctx, tx, scope, in.RuleSet)
		if err != nil {
			return RuleSetDetails{}, err
		}
		if len(catalog) == 0 {
			return RuleSetDetails{}, fault("NOT_FOUND", "Rule set not found in the requested scope.")
		}
		// The last matching entry is the most specific binding for the requested checkout.
		selection := catalog[len(catalog)-1]
		if !in.Draft && (selection.Release == 0 || in.Release > selection.Release) {
			return RuleSetDetails{}, fault("NOT_FOUND", "Rule set release not found in the requested scope.")
		}
		if in.Release > 0 {
			selection.Release = in.Release
		}
		files, err := sqlite.ReadRuleSetFiles(ctx, tx, selection.RuleSet, selection.Release, in.Draft, actor.Owner || in.Draft)
		if err != nil {
			return RuleSetDetails{}, err
		}
		out := RuleSetDetails{RuleSetSelection: selection, Draft: in.Draft, Files: files}
		if out.Draft {
			out.DraftDigest, err = ruleDraftDigest(files)
			if err != nil {
				return out, err
			}
		}
		raw, err := sqlite.ReadRuleReleaseDefaults(ctx, tx, selection.RuleSet, selection.Release)
		if err != nil {
			return RuleSetDetails{}, err
		}
		err = json.Unmarshal([]byte(raw), &out.DefaultVars)
		return out, err
	})
}

func ruleDraftDigest(files []RuleFileVersion) (string, error) {
	return storage.RuleDraftDigest(files)
}

func (s *Store) authorizeRuleSetQuery(ctx context.Context, tx *sql.Tx, actor Actor, in RuleSetQuery) (RuleSetScope, error) {
	if !in.Draft || actor.Owner {
		return in.RuleSetScope, s.authorizeRuleRead(ctx, tx, actor, in.RuleSetScope)
	}
	if in.Project == "" {
		in.Project = actor.Project
	}
	if err := s.authorizeRuleGrant(ctx, tx, actor, in.Project, ruleSetResource, in.RuleSet, editRuleDraft); err != nil {
		return RuleSetScope{}, err
	}
	if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
		return RuleSetScope{}, err
	}
	// The exact set grant is enough to read a draft, even before a release or binding exists.
	return RuleSetScope{}, nil
}
