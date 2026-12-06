// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const (
	accessMCP           = storage.CredentialChannelMCP
	accessREST          = storage.CredentialChannelREST
	ruleSetResource     = storage.RuleSetResource
	projectRuleResource = storage.ProjectRuleResource
	editRuleDraft       = storage.EditRuleDraft
	editRuleOverride    = storage.EditRuleOverride
)

type RuleGrantActor = storage.RuleGrantActor
type RuleGrant = storage.RuleGrant
type RuleGrantInput = storage.RuleGrantInput

func validateRuleGrant(actor Actor, in RuleGrantInput) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	if !validID(in.AgentID) || !validID(in.ResourceID) || (in.Channel != accessMCP && in.Channel != accessREST) ||
		in.Enabled == nil || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 {
		return fault("VALIDATION", "Supply Agent, resource, channel, enabled and expected grant version.")
	}
	if (in.Resource == ruleSetResource && in.Action == editRuleDraft) ||
		(in.Resource == projectRuleResource && in.Action == editRuleOverride && in.ResourceID == in.Project) {
		return nil
	}
	return fault("VALIDATION", "Use a rule set draft grant or a project rule override grant.")
}

func (s *Store) PutRuleGrant(ctx context.Context, actor Actor, in RuleGrantInput) (RuleGrant, error) {
	if err := validateRuleGrant(actor, in); err != nil {
		return RuleGrant{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RuleGrant, error) {
		return in.Record(ctx, receipts, func() (RuleGrant, error) {
			return putRuleGrant(ctx, tx, actor, in, s.now().UnixMilli())
		})
	})
}

func putRuleGrant(ctx context.Context, tx *sql.Tx, actor Actor, in RuleGrantInput, now int64) (RuleGrant, error) {
	credential, active, err := sqlite.ReadRuleGrantSubject(ctx, tx, in.RuleGrantActor, now)
	if errors.Is(err, sql.ErrNoRows) {
		return RuleGrant{}, fault("NOT_FOUND", "Agent not found in the grant project.")
	}
	if err != nil {
		return RuleGrant{}, err
	}
	if *in.Enabled && !active {
		return RuleGrant{}, fault("CONFLICT", "Only an active credential can receive a rule grant.")
	}
	if in.Resource == ruleSetResource {
		if _, err := latestRuleSetRelease(ctx, tx, in.ResourceID); err != nil {
			return RuleGrant{}, err
		}
	}
	out := RuleGrant{RuleGrantActor: in.RuleGrantActor, Resource: in.Resource, ResourceID: in.ResourceID,
		Action: in.Action, Channel: in.Channel, Enabled: *in.Enabled}
	out.Version, err = sqlite.PutRuleGrant(ctx, tx, credential, out, *in.ExpectedVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return RuleGrant{}, fault("VERSION_CONFLICT", "Rule grant changed. Read its current version before editing.")
	}
	if err != nil {
		return RuleGrant{}, err
	}
	detail := fmt.Sprintf("%s/%s/%s/%s/%t", out.AgentID, out.ResourceID, out.Action, out.Channel, out.Enabled)
	return out, event(ctx, tx, in.Project, "", actor.ID, "rule.grant_changed", detail, now)
}

func (s *Store) ListRuleGrants(ctx context.Context, actor Actor, in RuleGrantActor) ([]RuleGrant, error) {
	if err := ownerOnly(actor); err != nil {
		return nil, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.AgentID) {
		return nil, fault("VALIDATION", "A valid Agent ID is required.")
	}
	return sqlite.ListRuleGrants(ctx, s.db, in)
}

func (s *Store) authorizeRuleGrant(ctx context.Context, tx *sql.Tx, actor Actor, project, resource, resourceID, action string) error {
	if actor.Owner {
		return nil
	}
	if err := projectAccess(actor, project); err != nil {
		return err
	}
	if err := requireActive(ctx, tx, actor, s.now().UnixMilli()); err != nil {
		return err
	}
	err := sqlite.CheckRuleGrant(ctx, tx, actor.credentialHash, project, resource, resourceID, action, actor.accessChannel)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("FORBIDDEN", "This identity lacks a rule grant for the requested object and channel.")
	}
	return err
}

func (s *Store) discoverRuleGrants(ctx context.Context, actor Actor) (draft, override bool, err error) {
	if actor.Owner {
		return true, true, nil
	}
	identity := storage.RuntimeActor{ID: actor.ID, Project: actor.Project, Scope: actor.Scope, Reviewer: actor.Reviewer}
	draft, override, err = sqlite.DiscoverRuleGrants(ctx, s.db, identity, actor.credentialHash, s.now().UnixMilli())
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("UNAUTHORIZED", "The Agent credential is no longer valid.")
	}
	return draft, override, err
}
