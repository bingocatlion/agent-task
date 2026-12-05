// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

const registrationIndexFamily = "registration-index"

type registrationIndexEntry struct {
	ID, State        string
	Created, Expires time.Time
}

// The inbox retains all applications eligible for a decision or claim and a
// bounded recent history. Older terminal applications remain in primary rows.
type runtimeRegistrationIndex struct {
	Active, Recent []registrationIndexEntry
}

func registrationIndexKey(project string) string { return registrationIndexFamily + "/" + project }

func newerRegistration(a, b registrationIndexEntry) int {
	return cmp.Or(b.Created.Compare(a.Created), cmp.Compare(a.ID, b.ID))
}

func (i *runtimeRegistrationIndex) update(row storage.RuntimeRegistration) {
	remove := func(entry registrationIndexEntry) bool { return entry.ID == row.ID }
	i.Active = slices.DeleteFunc(i.Active, remove)
	i.Recent = slices.DeleteFunc(i.Recent, remove)
	entry := registrationIndexEntry{ID: row.ID, State: row.State, Created: row.Created, Expires: row.Expires}
	if expirableRegistration(row.State) {
		i.Active = append(i.Active, entry)
		slices.SortFunc(i.Active, newerRegistration)
		return
	}
	i.Recent = append(i.Recent, entry)
	slices.SortFunc(i.Recent, newerRegistration)
	i.Recent = i.Recent[:min(len(i.Recent), storage.RegistrationPageSize)]
}

func (i runtimeRegistrationIndex) inbox() []registrationIndexEntry {
	ordered := append(slices.Clone(i.Active), i.Recent...)
	slices.SortFunc(ordered, func(a, b registrationIndexEntry) int {
		if (a.State == registrationPending) != (b.State == registrationPending) {
			if a.State == registrationPending {
				return -1
			}
			return 1
		}
		return newerRegistration(a, b)
	})
	return ordered[:min(len(ordered), storage.RegistrationPageSize)]
}

func readRegistrationIndex(ctx context.Context, view Snapshot, project string) (runtimeRegistrationIndex, error) {
	index, _, err := record[runtimeRegistrationIndex](ctx, view, registrationIndexKey(project))
	if err != nil {
		return index, err
	}
	if len(index.Recent) > storage.RegistrationPageSize || !slices.IsSortedFunc(index.Active, newerRegistration) ||
		!slices.IsSortedFunc(index.Recent, newerRegistration) {
		return index, ErrNodeIntegrity
	}
	return index, nil
}

func (tx *runtimeMutation) saveRegistration(ctx context.Context, row runtimeRegistration) error {
	index, err := readRegistrationIndex(ctx, tx.snapshot, row.Project)
	if err != nil {
		return err
	}
	index.update(row.RuntimeRegistration)
	if err := tx.put(registrationIndexKey(row.Project), index); err != nil {
		return err
	}
	return tx.put(runtimeRegistrationKey(row.ID), row)
}
