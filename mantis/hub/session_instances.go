// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"mantis.local/mantis/hub/storage/sqlite"
)

type InstanceRegistration = sqlite.InstanceRegistration
type InstancePresence = sqlite.InstancePresence

func (s *Store) RegisterInstance(ctx context.Context, owner Actor, in AgentInput, registration InstanceRegistration) (IssuedAgent, error) {
	in.instance = &registration
	return s.createAgent(ctx, owner, in, false)
}
func (s *Store) instanceLifecycle(ctx context.Context, a Actor, exit bool) (empty, error) {
	return inTx(ctx, s.db, func(tx *sql.Tx) (empty, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, a, now); err != nil {
			return empty{}, err
		}
		id := a.ID
		err := sqlite.CheckLiveInstance(ctx, tx, id, a.Project, a.credentialHash)
		if errors.Is(err, sql.ErrNoRows) {
			return empty{}, fault("FORBIDDEN", "Only a registered live instance may report its lifecycle.")
		}
		if err != nil {
			return empty{}, err
		}
		kind, state := "instance_heartbeat", "online"
		if exit {
			if err = sqlite.MarkInstanceExit(ctx, tx, id, now); err != nil {
				return empty{}, err
			}
			if err = s.deactivateAgent(ctx, tx, id, id); err != nil {
				return empty{}, err
			}
			kind, state = "instance_exited", "exited"
		} else if err = recordHeartbeat(ctx, tx, id, now, PresenceInput{}); err != nil {
			return empty{}, err
		}
		return empty{}, event(ctx, tx, a.Project, "", id, kind, state, now)
	})
}
