// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type presenceGrant struct {
	ID       grantID `bson:"_id"`
	Scope    string  `bson:"scope"`
	Reviewer bool    `bson:"reviewer"`
}

type presenceIdentity struct {
	ID                         agentID    `bson:"_id"`
	Name                       string     `bson:"name"`
	Active                     bool       `bson:"active"`
	Machine                    string     `bson:"machine"`
	Model                      string     `bson:"model"`
	LastHeartbeat              *time.Time `bson:"last_heartbeat_at"`
	RecentHeartbeat            bool       `bson:"recent_heartbeat"`
	HeartbeatBeforeMillisecond int        `bson:"heartbeat_before_millisecond"`
}

type presenceCredential struct {
	Actor                    string    `bson:"_id"`
	Expires                  time.Time `bson:"expires_at"`
	Active                   bool      `bson:"active_now"`
	ExpiresBeforeMillisecond int       `bson:"expires_before_millisecond"`
}

type presenceTask struct {
	Actor string `bson:"_id"`
	Task  string `bson:"task"`
}

// ListRuntimeAgents reads presence, credentials and leases from one project snapshot.
func (s *Store) ListRuntimeAgents(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.RuntimeProjectAgent, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeProjectAgent, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		return s.readRuntimeAgentPresence(ctx, project.ID)
	})
}

func (s *Store) readRuntimeAgentPresence(ctx context.Context, project projectID) ([]storage.RuntimeProjectAgent, error) {
	filter := append(projectTaskFilter(project), bson.E{Key: "active", Value: true})
	grants, err := findRuntimeRows[presenceGrant](ctx, s.db.Collection(grantCollection), filter, options.Find())
	if err != nil || len(grants) == 0 {
		return nil, err
	}
	byActor := make(map[string]presenceGrant, len(grants))
	actors := make([]string, 0, len(grants))
	ids := make([]agentID, 0, len(grants))
	for _, row := range grants {
		id := row.ID
		if id.Tenant != project.Tenant || id.Project != project.Project || !identifier.MatchString(id.Actor) || id.Actor == "owner" {
			return nil, errors.New("MongoDB presence contains an invalid Agent grant")
		}
		byActor[id.Actor] = row
		actors = append(actors, id.Actor)
		ids = append(ids, agentID{Tenant: id.Tenant, Actor: id.Actor})
	}
	identities, err := s.readPresenceIdentities(ctx, ids)
	if err != nil {
		return nil, err
	}
	tokens, err := s.readPresenceCredentials(ctx, project, actors)
	if err != nil {
		return nil, err
	}
	tasks, err := s.readPresenceTasks(ctx, project, actors)
	if err != nil {
		return nil, err
	}
	if len(identities) != len(grants) {
		return nil, errors.New("MongoDB presence could not resolve all project Agents")
	}
	out := make([]storage.RuntimeProjectAgent, 0, len(identities))
	for _, agent := range identities {
		grant := byActor[agent.ID.Actor]
		if agent.ID.Tenant != project.Tenant || grant.ID.Actor == "" {
			return nil, errors.New("MongoDB presence contains an Agent outside the project")
		}
		token := tokens[agent.ID.Actor]
		task := tasks[agent.ID.Actor]
		state := "offline"
		switch {
		case !agent.Active || !token.Active:
			state = "disabled"
		case task != "":
			state = "doing"
		case agent.RecentHeartbeat:
			state = "online"
		}
		heartbeat, err := optionalAuthorityTime(agent.LastHeartbeat, agent.HeartbeatBeforeMillisecond)
		if err != nil {
			return nil, err
		}
		out = append(out, storage.RuntimeProjectAgent{ID: agent.ID.Actor, Name: agent.Name, Reviewer: grant.Reviewer, Scope: grant.Scope,
			Machine: agent.Machine, Model: agent.Model, TaskID: task, LastHeartbeat: heartbeat, Expires: token.Expires, State: state})
	}
	slices.SortFunc(out, func(a, b storage.RuntimeProjectAgent) int {
		if byName := cmp.Compare(a.Name, b.Name); byName != 0 {
			return byName
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (s *Store) readPresenceIdentities(ctx context.Context, ids []agentID) ([]presenceIdentity, error) {
	const onlineWindow = 5 * time.Minute
	cutoff := bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", onlineWindow.Milliseconds()}}}
	recent := bson.D{{Key: "$gt", Value: bson.A{"$last_heartbeat_at", cutoff}}}
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	query := options.Find().SetProjection(bson.D{{Key: "name", Value: 1}, {Key: "active", Value: 1}, {Key: "machine", Value: 1},
		{Key: "model", Value: 1}, {Key: "last_heartbeat_at", Value: 1}, {Key: heartbeatBeforeMillisField, Value: 1},
		{Key: "recent_heartbeat", Value: recent}})
	return findRuntimeRows[presenceIdentity](ctx, s.db.Collection(agentCollection), filter, query)
}

func (s *Store) readPresenceCredentials(ctx context.Context, project projectID, actors []string) (map[string]presenceCredential, error) {
	match := bson.D{{Key: "_id.tenant", Value: project.Tenant}, {Key: "project", Value: project.Project},
		{Key: "actor", Value: bson.D{{Key: "$in", Value: actors}}}, {Key: "expires_at", Value: bson.D{{Key: "$type", Value: "date"}}}}
	active := bson.D{{Key: "$and", Value: bson.A{"$active", bson.D{{Key: "$gt", Value: bson.A{"$expires_at", "$$NOW"}}}}}}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: match}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "actor", Value: 1}, {Key: "expires_at", Value: 1},
			{Key: expiryBeforeMillisField, Value: 1}, {Key: "active_now", Value: active},
			{Key: "generation", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$generation", 1}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "actor", Value: 1}, {Key: "active_now", Value: -1}, {Key: "generation", Value: -1}}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$actor"},
			{Key: "expires_at", Value: bson.D{{Key: "$first", Value: "$expires_at"}}},
			{Key: expiryBeforeMillisField, Value: bson.D{{Key: "$first", Value: "$" + expiryBeforeMillisField}}},
			{Key: "active_now", Value: bson.D{{Key: "$first", Value: "$active_now"}}}}}},
	}
	rows, err := aggregateRuntimeRows[presenceCredential](ctx, s.db.Collection(credentialCollection), pipeline)
	if err != nil {
		return nil, err
	}
	out := make(map[string]presenceCredential, len(rows))
	for _, row := range rows {
		expires, err := exactAuthorityTime(row.Expires, row.ExpiresBeforeMillisecond)
		if err != nil {
			return nil, err
		}
		row.Expires = expires
		out[row.Actor] = row
	}
	return out, nil
}

func (s *Store) readPresenceTasks(ctx context.Context, project projectID, actors []string) (map[string]string, error) {
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$match", Value: activeRuntimeLeaseFilter(project, bson.D{{Key: "$in", Value: actors}})}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "value.holder", Value: 1}, {Key: "value.leaseuntil", Value: -1}, {Key: "_id.task", Value: 1}}}},
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$value.holder"}, {Key: "task", Value: bson.D{{Key: "$first", Value: "$_id.task"}}}}}},
	}
	rows, err := aggregateRuntimeRows[presenceTask](ctx, s.db.Collection(taskCollection), pipeline)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(rows))
	for _, row := range rows {
		out[row.Actor] = row.Task
	}
	return out, nil
}

func aggregateRuntimeRows[T any](ctx context.Context, collection *mongo.Collection, pipeline mongo.Pipeline) ([]T, error) {
	cursor, err := collection.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	var rows []T
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}
