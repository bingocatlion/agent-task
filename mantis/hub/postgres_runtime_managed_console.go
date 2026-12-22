// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

type runtimeManagedConsoleActions struct {
	runtime *PostgresRuntime
	backend storage.RuntimeManagedConsoles
}

// WithManagedConsolePortal enables the native account broker only after the
// migration and the separation of bridge and Hub credentials are checked.
func (s *PostgresRuntime) WithManagedConsolePortal(ctx context.Context, keyFile string, next http.Handler) (http.Handler, error) {
	key, err := readManagedConsoleBridge(keyFile)
	if err != nil {
		return nil, err
	}
	if key == s.ownerCredential {
		return nil, errors.New("the Portal console bridge credential must be separate from the Hub owner credential")
	}
	backend, ok := s.schema.(storage.RuntimeManagedConsoles)
	if !ok {
		return nil, errors.New("Portal console self-service requires a native managed console backend")
	}
	if err := backend.CheckManagedConsoleBridge(ctx, key); err != nil {
		return nil, err
	}
	return managedConsoleRoutes(key, next, runtimeManagedConsoleActions{s, backend}, s.authenticate), nil
}

func (a runtimeManagedConsoleActions) access(sponsor Actor, scope managedConsoleScope) (storage.ManagedConsoleAccess, error) {
	if err := validateManagedConsoleSponsor(sponsor, scope); err != nil {
		return storage.ManagedConsoleAccess{}, err
	}
	return storage.ManagedConsoleAccess{
		ProjectKey: a.runtime.projectKey(scope.Project), AccountID: scope.AccountID,
		SponsorID: sponsor.ID, Credential: sponsor.runtimeCredential,
	}, nil
}

func (a runtimeManagedConsoleActions) issueManagedConsoleSession(ctx context.Context, sponsor Actor, in managedConsoleIssueInput) (managedConsoleIssue, error) {
	group, err := managedConsoleIssueGroup(in)
	if err != nil {
		return managedConsoleIssue{}, err
	}
	access, err := a.access(sponsor, in.managedConsoleScope)
	if err != nil {
		return managedConsoleIssue{}, err
	}
	return a.backend.IssueRuntimeManagedConsole(ctx, storage.ManagedConsoleIssuance{
		ManagedConsoleAccess: access, RequestID: in.RequestID, Group: group,
	})
}

func (a runtimeManagedConsoleActions) listManagedConsoleSessions(ctx context.Context, sponsor Actor, in managedConsoleListInput) (managedConsolePage, error) {
	if in.After != "" && !validID(in.After) {
		return managedConsolePage{}, fault("VALIDATION", "Supply a valid console session cursor.")
	}
	access, err := a.access(sponsor, in.managedConsoleScope)
	if err != nil {
		return managedConsolePage{}, err
	}
	items, err := a.backend.ListRuntimeManagedConsoles(ctx, access, in.After, managedConsolePageSize+1)
	return managedConsolePageFrom(items), err
}

func (a runtimeManagedConsoleActions) revokeManagedConsoleSession(ctx context.Context, sponsor Actor, in managedConsoleRevokeInput) (storage.ManagedConsoleSession, error) {
	if !validID(in.InstanceID) {
		return storage.ManagedConsoleSession{}, fault("VALIDATION", "Supply a valid console instance ID.")
	}
	access, err := a.access(sponsor, in.managedConsoleScope)
	if err != nil {
		return storage.ManagedConsoleSession{}, err
	}
	return a.backend.RevokeRuntimeManagedConsole(ctx, access, in.InstanceID)
}
