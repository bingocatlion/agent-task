// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	sandboxTable       = "mantis_execution_sandboxes"
	sandboxBucketTable = "mantis_execution_sandboxes_by_bucket"
	sandboxBucketCount = 32
	sandboxMaxPayload  = 4 << 20
)

var (
	_ assetstore.SandboxCatalog         = (*SandboxRepo)(nil)
	_ assetstore.SandboxDeleteSnapshots = (*SandboxRepo)(nil)

	errSandboxRecordInvalid = errors.New("invalid ScyllaDB execution sandbox record")
)

// SandboxRepo stores sandbox profiles. Bucket entries are discoverability
// hints; only a live authoritative ID row can expose or update a profile.
type SandboxRepo struct {
	session       *gocql.Session
	profiles      string
	directory     string
	workflowReads closedReadCohort[string, sandboxRecord]
}

func OpenSandboxRepo(ctx context.Context, session *gocql.Session, keyspace string) (*SandboxRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 7 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution sandbox catalog requires explicit upgrade")
	}
	return &SandboxRepo{session: session, profiles: qualifiedTable(keyspace, sandboxTable),
		directory:     qualifiedTable(keyspace, sandboxBucketTable),
		workflowReads: closedReadCohort[string, sandboxRecord]{serializePerKey: true}}, nil
}

type sandboxRecord struct {
	id        string
	projectID string
	version   int64
	op        gocql.UUID
	deleted   bool
	payload   []byte
}

func (row sandboxRecord) live() bool { return row.version > 0 && !row.deleted }

func (row sandboxRecord) check() error {
	if !validProjectID(row.id) || row.projectID != "" && !validProjectID(row.projectID) ||
		row.version <= 0 || row.op == (gocql.UUID{}) || len(row.payload) > sandboxMaxPayload ||
		row.deleted != (len(row.payload) == 0) {
		return errSandboxRecordInvalid
	}
	return nil
}

func (row sandboxRecord) snapshot() (assetstore.SandboxDeleteSnapshot, bool, error) {
	if !row.live() {
		return assetstore.SandboxDeleteSnapshot{}, false, nil
	}
	var profile domain.SandboxProfile
	if json.Unmarshal(row.payload, &profile) != nil || profile.ID != row.id ||
		profile.ProjectID != row.projectID || strings.TrimSpace(profile.Name) == "" {
		return assetstore.SandboxDeleteSnapshot{}, false, errSandboxRecordInvalid
	}
	profile = assetstore.NormalizeSandboxProfile(profile)
	if err := domain.ValidateSandboxAssets(profile); err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, errSandboxRecordInvalid
	}
	if reservedScyllaSandboxID(row.id) {
		profile.ProjectID, profile.Shared = "platform", true
	}
	revision := strconv.FormatInt(row.version, 10) + ":" + row.op.String()
	return assetstore.SandboxDeleteSnapshot{Profile: profile, Revision: revision}, true, nil
}

func reservedScyllaSandboxID(id string) bool {
	return strings.EqualFold(strings.TrimSpace(id), domain.PlatformDefaultSandboxID)
}

func sandboxCatalogBucket(id string) int {
	hash := sha256.Sum256([]byte(id))
	return int(hash[0]) % sandboxBucketCount
}

func (r *SandboxRepo) IsReservedSandboxID(id string) (bool, error) {
	return reservedScyllaSandboxID(id), nil
}

func (r *SandboxRepo) readSandboxRecord(ctx context.Context, id string) (sandboxRecord, error) {
	row := sandboxRecord{id: id}
	if !validProjectID(id) {
		return row, nil
	}
	stmt := "SELECT project_id,row_version,operation_id,deleted,payload FROM " + r.profiles + " WHERE sandbox_id=?"
	err := r.session.QueryWithContext(ctx, stmt, id).Consistency(gocql.LocalSerial).Idempotent(true).
		Scan(&row.projectID, &row.version, &row.op, &row.deleted, &row.payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil {
		return sandboxRecord{}, catalogFailure(ctx, "could not read ScyllaDB execution sandbox")
	}
	return row, row.check()
}

func (row sandboxRecord) effectiveSnapshot() (assetstore.SandboxDeleteSnapshot, bool, error) {
	if reservedScyllaSandboxID(row.id) && (!row.live() || row.projectID != "") {
		// A legacy project collision cannot displace the platform profile.
		return assetstore.SandboxDeleteSnapshot{Profile: assetstore.GenericDockerSandbox()}, true, nil
	}
	return row.snapshot()
}

func (r *SandboxRepo) SandboxForDelete(ctx context.Context, id string) (assetstore.SandboxDeleteSnapshot, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	if reservedScyllaSandboxID(id) {
		id = domain.PlatformDefaultSandboxID
	}
	row, err := r.readSandboxRecord(ctx, id)
	if err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, err
	}
	return row.effectiveSnapshot()
}

func (r *SandboxRepo) LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	if reservedScyllaSandboxID(id) {
		id = domain.PlatformDefaultSandboxID
	}
	if !validProjectID(id) {
		return domain.SandboxProfile{}, false, nil
	}
	row, err := r.workflowReads.Do(ctx, id, r.readSandboxRecord)
	if err != nil {
		return domain.SandboxProfile{}, false, err
	}
	// Decode the shared raw payload separately so each caller owns its profile maps.
	snapshot, found, err := row.effectiveSnapshot()
	return snapshot.Profile, found, err
}

func (r *SandboxRepo) Sandbox(id string) (domain.SandboxProfile, bool) {
	snapshot, found, err := r.SandboxForDelete(context.Background(), id)
	return snapshot.Profile, found && err == nil
}

func (r *SandboxRepo) Sandboxes() []domain.SandboxProfile {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	var grouped [sandboxBucketCount][]domain.SandboxProfile
	group, reads := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	for bucket := range sandboxBucketCount {
		group.Go(func() error {
			var err error
			grouped[bucket], err = r.readSandboxBucket(reads, bucket)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return []domain.SandboxProfile{}
	}
	out := []domain.SandboxProfile{}
	for _, bucket := range grouped {
		out = append(out, bucket...)
	}
	slices.SortFunc(out, func(a, b domain.SandboxProfile) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	snapshot, found, err := r.SandboxForDelete(ctx, domain.PlatformDefaultSandboxID)
	if err != nil {
		return []domain.SandboxProfile{}
	}
	if found {
		out = append(out, snapshot.Profile)
	}
	return out
}

func (r *SandboxRepo) readSandboxBucket(ctx context.Context, bucket int) ([]domain.SandboxProfile, error) {
	stmt := "SELECT sandbox_id FROM " + r.directory + " WHERE bucket=?"
	iter := r.session.QueryWithContext(ctx, stmt, bucket).Consistency(gocql.LocalQuorum).
		Idempotent(true).PageSize(projectPageSize).Iter()
	var out []domain.SandboxProfile
	var id string
	for iter.Scan(&id) {
		if !validProjectID(id) || reservedScyllaSandboxID(id) || sandboxCatalogBucket(id) != bucket {
			continue
		}
		row, err := r.readSandboxRecord(ctx, id)
		if err != nil {
			return nil, errors.Join(err, iter.Close())
		}
		snapshot, found, err := row.snapshot()
		if err != nil {
			return nil, errors.Join(err, iter.Close())
		}
		if found {
			out = append(out, snapshot.Profile)
		}
	}
	return out, iter.Close()
}
