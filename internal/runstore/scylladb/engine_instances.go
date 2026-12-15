// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	engineInstanceTable   = "mantis_execution_engine_instances"
	engineInstanceBuckets = 16
)

var _ runstore.InstanceRegistry = (*EngineInstancesRepo)(nil)

type EngineInstancesRepo struct {
	session *gocql.Session
	table   string
}

func OpenEngineInstancesRepo(ctx context.Context, session *gocql.Session, keyspace string) (*EngineInstancesRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < catalogWorkerRuntimeVersion || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB engine instance registry requires the current Worker catalog")
	}
	return &EngineInstancesRepo{session: session, table: qualifiedTable(keyspace, engineInstanceTable)}, nil
}

func instanceBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % engineInstanceBuckets
}

func (r *EngineInstancesRepo) HeartbeatEngineInstance(instance runstore.Instance, ttl time.Duration) error {
	return r.HeartbeatInstance(context.Background(), instance, ttl)
}

// HeartbeatInstance uses native server TTL for row liveness.
func (r *EngineInstancesRepo) HeartbeatInstance(ctx context.Context, instance runstore.Instance, ttl time.Duration) error {
	id, role := strings.TrimSpace(instance.InstanceID), strings.TrimSpace(instance.Role)
	if !validWorkerClaimOwner(id) || ttl <= 0 || role != "worker" && role != "api" && role != "all" {
		return runstore.ErrRunLeaseLost
	}
	seconds := (ttl-1)/time.Second + 1
	if seconds > math.MaxInt32 {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	query := "INSERT INTO " + r.table + " (bucket,instance_id,role,control_url,workspace_host,heartbeat_ms)" +
		" VALUES (?,?,?,?,?,toUnixTimestamp(now())) USING TTL ?"
	return r.session.QueryWithContext(ctx, query, instanceBucket(id), id, role,
		normalizedEngineControlURL(instance.ControlURL), strings.TrimSpace(instance.WorkspaceHost), int(seconds)).
		Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec()
}

func (r *EngineInstancesRepo) DeleteEngineInstance(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	return r.session.QueryWithContext(ctx, "DELETE FROM "+r.table+" WHERE bucket = ? AND instance_id = ?",
		instanceBucket(id), id).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec()
}

func (r *EngineInstancesRepo) HasLiveInstance(ctx context.Context, id string) (bool, error) {
	_, found, err := r.instanceControlURL(ctx, id)
	return found, err
}

func (r *EngineInstancesRepo) EngineInstanceControlURL(id string) string {
	url, _, _ := r.instanceControlURL(context.Background(), id)
	return url
}

func (r *EngineInstancesRepo) instanceControlURL(ctx context.Context, id string) (string, bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	var controlURL string
	err := r.session.QueryWithContext(ctx, "SELECT control_url FROM "+r.table+" WHERE bucket = ? AND instance_id = ?",
		instanceBucket(id), id).Consistency(gocql.LocalQuorum).Scan(&controlURL)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", false, nil
	}
	return controlURL, err == nil, err
}

func (r *EngineInstancesRepo) HasLiveWorker() bool {
	found := false
	err := r.visitLiveWorkers(func(_ runstore.Instance, _ int64) bool {
		found = true
		return true
	})
	return err == nil && found
}

func (r *EngineInstancesRepo) WorkspaceHostAlive(host string) bool {
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	found := false
	err := r.visitLiveWorkers(func(instance runstore.Instance, _ int64) bool {
		found = instance.WorkspaceHost == host
		return found
	})
	return err != nil || found
}

func (r *EngineInstancesRepo) WorkspaceHostControlURL(host string) string {
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	var latest runstore.Instance
	var latestHeartbeat int64
	err := r.visitLiveWorkers(func(instance runstore.Instance, heartbeat int64) bool {
		if instance.WorkspaceHost == host && instance.ControlURL != "" &&
			(heartbeat > latestHeartbeat || heartbeat == latestHeartbeat && instance.InstanceID > latest.InstanceID) {
			latest, latestHeartbeat = instance, heartbeat
		}
		return false
	})
	if err != nil {
		return ""
	}
	return latest.ControlURL
}

func (r *EngineInstancesRepo) LiveWorkerControlURLs() []string {
	out := []string{}
	err := r.visitLiveWorkers(func(instance runstore.Instance, _ int64) bool {
		if instance.ControlURL != "" {
			out = append(out, instance.ControlURL)
		}
		return false
	})
	if err != nil {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (r *EngineInstancesRepo) visitLiveWorkers(visit func(runstore.Instance, int64) bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	query := "SELECT instance_id,role,control_url,workspace_host,heartbeat_ms FROM " + r.table + " WHERE bucket = ?"
	for bucket := range engineInstanceBuckets {
		rows := r.session.QueryWithContext(ctx, query, bucket).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
		var instance runstore.Instance
		var heartbeat int64
		for rows.Scan(&instance.InstanceID, &instance.Role, &instance.ControlURL, &instance.WorkspaceHost, &heartbeat) {
			if (instance.Role == "worker" || instance.Role == "all") && visit(instance, heartbeat) {
				return rows.Close()
			}
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func normalizedEngineControlURL(value string) string {
	return strings.TrimRight(strings.TrimSpace(value), "/")
}
