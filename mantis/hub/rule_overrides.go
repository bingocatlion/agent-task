// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
	"mantis.local/mantis/repoidentity"
)

type RuleOverrideInput = storage.RuleOverrideInput
type RuleOverride = storage.RuleOverride
type RuleOverrideQuery = storage.RuleOverrideQuery

func normalizeRuleOverrideQuery(in *RuleOverrideQuery) error {
	if in.Target == "" {
		in.Target = "all"
	}
	if in.LogicalPath == "." || !repoidentity.OpenSpecRoot(in.LogicalPath) || (in.Target != "all" && !validSessionRuleTarget(in.Target)) {
		return fault("VALIDATION", "Supply a logical path and supported target.")
	}
	return nil
}

func (s *Store) GetProjectRuleOverride(ctx context.Context, actor Actor, in RuleOverrideQuery) (RuleOverride, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleOverride{}, err
	}
	if err := normalizeRuleOverrideQuery(&in); err != nil {
		return RuleOverride{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RuleOverride, error) {
		if err := s.authorizeRuleGrant(ctx, tx, actor, in.Project, projectRuleResource, in.Project, editRuleOverride); err != nil {
			return RuleOverride{}, err
		}
		if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
			return RuleOverride{}, err
		}
		out, err := sqlite.ReadProjectRuleOverride(ctx, tx, in)
		if errors.Is(err, sql.ErrNoRows) {
			return RuleOverride{}, fault("NOT_FOUND", "Project rule override not found.")
		}
		return out, err
	})
}

func (s *Store) PutProjectRuleOverride(ctx context.Context, actor Actor, in RuleOverrideInput) (RuleOverride, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RuleOverride{}, err
	}
	if err := normalizeRuleBlock(&in.Target, &in.MergeMode, in.LogicalPath, in.Body, in.ExpectedVersion, true); err != nil {
		return RuleOverride{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleOverride{}, err
	}
	delivery, err := normalizeRuleDelivery(&in.RuleDelivery, in.Target, in.MergeMode)
	if err != nil {
		return RuleOverride{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RuleOverride, error) {
		if err := s.authorizeRuleGrant(ctx, tx, actor, in.Project, projectRuleResource, in.Project, editRuleOverride); err != nil {
			return RuleOverride{}, err
		}
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return RuleOverride{}, err
		}
		if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
			return RuleOverride{}, err
		}
		template, err := ruleTemplateEnabled(in.Body, in.Template)
		if err != nil {
			return RuleOverride{}, err
		}
		principal := storage.RuntimeActor{ID: actor.ID, Owner: actor.Owner}
		return in.Record(ctx, receipts, principal, actor.credentialHash, template, func(clean RuleOverrideInput) (RuleOverride, error) {
			now := s.now().UnixMilli()
			version, err := sqlite.SaveProjectRuleOverride(ctx, tx, clean, actor.ID, now, template, delivery)
			if errors.Is(err, sql.ErrNoRows) {
				return RuleOverride{}, fault("VERSION_CONFLICT", "The rule override changed. Read its current version before editing it.")
			}
			if err != nil {
				return RuleOverride{}, err
			}
			out := RuleOverride{RuleOverrideInput: clean, Version: version}
			return out, event(ctx, tx, clean.Project, "", actor.ID, "project.rules_changed", clean.LogicalPath, now)
		})
	})
}
