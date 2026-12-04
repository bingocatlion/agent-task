// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RuleOverrideKey = storage.RuleOverrideKey
type RuleManagement = storage.RuleManagement

func (s *Store) ReadRuleManagement(ctx context.Context, actor Actor, scope RuleSetScope) (RuleManagement, error) {
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RuleManagement, error) {
		if err := s.authorizeRuleRead(ctx, tx, actor, scope); err != nil {
			return RuleManagement{}, err
		}
		out := RuleManagement{Bindings: []RuleSetBinding{}, Overrides: []RuleOverrideKey{}}
		var err error
		out.PublishedRuleSets, err = sqlite.ReadRuleSetCatalog(ctx, tx, scope, "")
		if err != nil {
			return RuleManagement{}, err
		}
		if actor.Owner {
			out.EditableRuleSets, err = sqlite.ReadRuleSetCatalog(ctx, tx, RuleSetScope{}, "")
		} else {
			out.EditableRuleSets, err = sqlite.ListEditableRuleSets(ctx, tx, actor.credentialHash, actor.accessChannel, scope.Project)
		}
		if err != nil {
			return RuleManagement{}, err
		}
		out.CanEditOverrides = actor.Owner
		if !actor.Owner {
			grantErr := sqlite.CheckRuleGrant(ctx, tx, actor.credentialHash, scope.Project, projectRuleResource,
				scope.Project, editRuleOverride, actor.accessChannel)
			if grantErr != nil && !errors.Is(grantErr, sql.ErrNoRows) {
				return RuleManagement{}, grantErr
			}
			out.CanEditOverrides = grantErr == nil
		}
		if actor.Owner {
			out.Bindings, err = sqlite.ListExactRuleBindings(ctx, tx, scope)
			if err != nil {
				return RuleManagement{}, err
			}
			vars, err := readProjectRuleVariables(ctx, tx, scope.Project)
			if err != nil {
				return RuleManagement{}, err
			}
			out.Variables = &vars
		}
		if out.CanEditOverrides {
			out.Overrides, err = sqlite.ListRuleOverrideKeys(ctx, tx, scope)
		}
		return out, err
	})
}
