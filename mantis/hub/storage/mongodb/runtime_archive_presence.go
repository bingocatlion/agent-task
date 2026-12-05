// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// validArchivePresenceFields rejects malformed optional fields before BSON decoding can erase a null value.
func validArchivePresenceFields(raw bson.Raw) bool {
	machine, model, heartbeat := raw.Lookup("machine"), raw.Lookup("model"), raw.Lookup("last_heartbeat_at")
	return (machine.Type == 0 || machine.Type == bson.TypeString) &&
		(model.Type == 0 || model.Type == bson.TypeString) && (heartbeat.Type == 0 || heartbeat.Type == bson.TypeDateTime)
}

// projectPresence carries observed metadata and heartbeat times without recording any new activity.
func (rows *mongoArchiveRows) projectPresence(ctx context.Context) ([]storage.RuntimeArchivePresence, error) {
	var result []storage.RuntimeArchivePresence
	ids := slices.SortedFunc(maps.Keys(rows.agents), func(a, b agentID) int { return cmp.Compare(a.Actor, b.Actor) })
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		agent := rows.agents[id]
		heartbeat, err := optionalAuthorityTime(agent.LastHeartbeat, agent.HeartbeatBeforeMillisecond)
		if err != nil {
			return nil, err
		}
		if agent.Machine == nil && agent.Model == nil && heartbeat == nil {
			continue
		}
		// PostgreSQL records Unix epoch when identity metadata predates the first heartbeat.
		seen := time.Unix(0, 0).UTC()
		if heartbeat != nil {
			seen = *heartbeat
		}
		machine, model := archivePresenceLabel(agent.Machine), archivePresenceLabel(agent.Model)
		if seen.IsZero() || !validArchivePresenceLabel(machine) || !validArchivePresenceLabel(model) {
			return nil, errors.New("MongoDB archive Agent presence has invalid metadata")
		}
		result = append(result, storage.RuntimeArchivePresence{AgentID: id.Actor,
			RuntimePresence: storage.RuntimePresence{Machine: machine, Model: model}, SeenAt: seen})
	}
	return result, nil
}

// archivePresenceLabel treats an unreported label as an empty value in the target.
func archivePresenceLabel(label *string) string {
	if label == nil {
		return ""
	}
	return *label
}

// validArchivePresenceLabel checks the length and text that PostgreSQL can store faithfully.
func validArchivePresenceLabel(value string) bool {
	return len(value) <= 128 && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}
