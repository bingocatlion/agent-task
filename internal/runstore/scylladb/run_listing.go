// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"container/heap"
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	runIndexTable             = "mantis_execution_run_index"
	runIndexBucketsTable      = "mantis_execution_run_index_buckets"
	runIndexGlobal            = "global"
	runIndexRecovery          = "recovery"
	runIndexProjectPrefix     = "project:"
	runIndexFixedSubmitPrefix = "fixed-submit:"
	runIndexProjectShards     = 4
	runIndexGlobalShards      = 32
	fixedRunIndexLimit        = 250
)

var errRunIndexUnavailable = errors.New("ScyllaDB run index requires catalog v8")

func runProjectionRepo(session *gocql.Session, keyspace string) *RunsRepo {
	return &RunsRepo{session: session, table: qualifiedTable(keyspace, runCommandTable),
		index: qualifiedTable(keyspace, runIndexTable), indexBuckets: qualifiedTable(keyspace, runIndexBucketsTable)}
}

func (r *RunsRepo) runIndexEnabled() bool { return r.index != "" && r.indexBuckets != "" }

func runIndexMonth(ns int64) int {
	created := time.Unix(0, ns).UTC()
	return created.Year()*100 + int(created.Month())
}

func runIndexShard(address string, shards int) (int, bool) {
	digest, err := commandDigest.DecodeString(address)
	if err != nil || len(digest) != 32 || commandDigest.EncodeToString(digest) != address {
		return 0, false
	}
	return int(digest[0]) % shards, true
}

func (r *RunsRepo) stageRunIndex(ctx context.Context, command runCommand) error {
	// Historical fixtures can create with the pre-v8 CQL. Normal startup
	// opens only after catalog initialization and enables both tables.
	if !r.runIndexEnabled() || command.state != commandActive {
		return nil
	}
	created, dated := runCreatedAtNS(command.run)
	id, err := command.publicRunID()
	globalShard, valid := runIndexShard(command.address, runIndexGlobalShards)
	if !dated || err != nil || !valid || command.run.ID != id ||
		command.run.ExecutionContext.ProjectID != command.projectID {
		return errors.New("invalid ScyllaDB run index source")
	}
	partitions := []runIndexPartition{
		{scope: runIndexProjectPrefix + command.projectID, shard: globalShard % runIndexProjectShards},
		{scope: runIndexGlobal, shard: globalShard},
	}
	if activeRunStatus(command.run.Status) || command.run.Status == "queued" {
		partitions = append(partitions, runIndexPartition{scope: runIndexRecovery, shard: globalShard})
	}
	if command.fixedAdmission != nil && command.fixedAdmission.Auto == nil && command.fixedAdmission.Queued == nil {
		partitions = append(partitions, runIndexPartition{scope: runIndexFixedSubmitPrefix + command.fixedAdmission.RunnerID,
			shard: globalShard % runIndexProjectShards})
	}
	month := runIndexMonth(created)
	writeBucket := r.writeRunIndexBucket
	if r.runIndexBucketWrites != nil && command.version == 1 && command.mySQLOrigin == nil &&
		command.fixedAdmission != nil && command.fixedAdmission.Auto == nil && command.fixedAdmission.Queued == nil {
		// The directory marker is identical for all candidate rows in this
		// bucket. Each caller joins only after its row has been acknowledged.
		// The shared write covers callers already waiting when it starts.
		writeBucket = func(ctx context.Context, partition runIndexPartition) (struct{}, error) {
			return r.runIndexBucketWrites.Do(ctx, partition, r.writeRunIndexBucket)
		}
	}
	group, writes := errgroup.WithContext(ctx)
	for _, partition := range partitions {
		partition.month = month
		group.Go(func() error {
			if err := r.query(writes, "INSERT INTO "+r.index+" (scope,shard,month,created_at_ns,command_id) VALUES (?,?,?,?,?)",
				partition.scope, partition.shard, partition.month, created, command.address).Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
				return catalogFailure(writes, "could not stage ScyllaDB run index candidate")
			}
			if _, err := writeBucket(writes, partition); err != nil {
				return catalogFailure(writes, "could not stage ScyllaDB run index bucket")
			}
			return nil
		})
	}
	return group.Wait()
}

func (r *RunsRepo) writeRunIndexBucket(ctx context.Context, partition runIndexPartition) (struct{}, error) {
	err := r.query(ctx, "INSERT INTO "+r.indexBuckets+" (scope,shard,month) VALUES (?,?,?)",
		partition.scope, partition.shard, partition.month).Consistency(gocql.LocalQuorum).Idempotent(true).Exec()
	return struct{}{}, err
}

type runIndexPartition struct {
	scope string
	shard int
	month int
}

func addRunIndexPartitions(out []*runIndexPartition, scope string, shards int) []*runIndexPartition {
	for i := range shards {
		out = append(out, &runIndexPartition{scope: scope, shard: i})
	}
	return out
}

// ListExecutionRunHeaders treats nil projects as the platform-wide view. An
// explicit empty scope is never expanded into unrestricted discovery.
func (r *RunsRepo) ListExecutionRunHeaders(ctx context.Context, projects []string, responsibleID int64) ([]domain.Run, error) {
	var partitions []*runIndexPartition
	if projects == nil {
		partitions = addRunIndexPartitions(partitions, runIndexGlobal, runIndexGlobalShards)
	} else {
		unique := make(map[string]bool, len(projects))
		for _, id := range projects {
			if id != "" && !unique[id] {
				partitions = addRunIndexPartitions(partitions, runIndexProjectPrefix+id, runIndexProjectShards)
				unique[id] = true
			}
		}
	}
	return r.listRunIndex(ctx, partitions, responsibleID)
}

// ListRecoverableRunAudit is a bounded diagnostic view of interrupted states.
// A legacy running row can appear here without any admission or execution
// permission. It is deliberately separate from Lifecycle.RunsForRecovery.
func (r *RunsRepo) ListRecoverableRunAudit(ctx context.Context) ([]domain.Run, error) {
	return r.listRunIndex(ctx, addRunIndexPartitions(nil, runIndexRecovery, runIndexGlobalShards), 0)
}

func (r *RunsRepo) listRunIndex(ctx context.Context, partitions []*runIndexPartition, responsibleID int64) ([]domain.Run, error) {
	out := make([]domain.Run, 0)
	if len(partitions) == 0 {
		return out, nil
	}
	if !r.runIndexEnabled() {
		return nil, errRunIndexUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.advanceRunIndexMonths(ctx, partitions); err != nil {
		return nil, err
	}
	for len(out) < fixedRunIndexLimit {
		active := latestRunIndexPartitions(partitions)
		if len(active) == 0 {
			break
		}
		page, err := r.readRunIndexMonth(ctx, active, responsibleID, fixedRunIndexLimit-len(out))
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if len(out) == fixedRunIndexLimit {
			break
		}
		if err := r.advanceRunIndexMonths(ctx, active); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func latestRunIndexPartitions(partitions []*runIndexPartition) []*runIndexPartition {
	latest := 0
	for _, partition := range partitions {
		latest = max(latest, partition.month)
	}
	if latest == 0 {
		return nil
	}
	var active []*runIndexPartition
	for _, partition := range partitions {
		if partition.month == latest {
			active = append(active, partition)
		}
	}
	return active
}

func (r *RunsRepo) advanceRunIndexMonths(ctx context.Context, partitions []*runIndexPartition) error {
	group, reads := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	for _, partition := range partitions {
		if reads.Err() != nil {
			break
		}
		group.Go(func() error {
			next, err := r.nextRunIndexMonth(reads, *partition)
			partition.month = next
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (r *RunsRepo) nextRunIndexMonth(ctx context.Context, partition runIndexPartition) (int, error) {
	for {
		query := "SELECT month FROM " + r.indexBuckets + " WHERE scope=? AND shard=?"
		args := []any{partition.scope, partition.shard}
		if partition.month > 0 {
			query += " AND month<?"
			args = append(args, partition.month)
		}
		month := 0
		err := r.query(ctx, query+" ORDER BY month DESC LIMIT 1", args...).Consistency(gocql.LocalQuorum).
			Idempotent(true).Scan(&month)
		if errors.Is(err, gocql.ErrNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, catalogFailure(ctx, "could not read ScyllaDB run index bucket")
		}
		if month < 197001 {
			return 0, nil
		}
		if month/100 <= 2262 && month%100 >= 1 && month%100 <= 12 {
			return month, nil
		}
		partition.month = month
	}
}

type runIndexCandidate struct {
	partition runIndexPartition
	created   int64
	address   string
}

type runIndexReader struct {
	candidate runIndexCandidate
	iter      *gocql.Iter
}

func (reader *runIndexReader) advance() bool {
	return reader.iter.Scan(&reader.candidate.created, &reader.candidate.address)
}

type runIndexMerge []*runIndexReader

func (rows runIndexMerge) Len() int { return len(rows) }
func (rows runIndexMerge) Less(i, j int) bool {
	left, right := rows[i].candidate, rows[j].candidate
	if left.created != right.created {
		return left.created > right.created
	}
	return left.address < right.address
}
func (rows runIndexMerge) Swap(i, j int) { rows[i], rows[j] = rows[j], rows[i] }
func (rows *runIndexMerge) Push(value any) {
	*rows = append(*rows, value.(*runIndexReader))
}
func (rows *runIndexMerge) Pop() any {
	last := len(*rows) - 1
	value := (*rows)[last]
	(*rows)[last] = nil
	*rows = (*rows)[:last]
	return value
}

func (r *RunsRepo) readRunIndexMonth(ctx context.Context, partitions []*runIndexPartition, responsibleID int64,
	limit int,
) (result []domain.Run, err error) {
	err = r.walkRunIndexMonth(ctx, partitions, limit, func(batch []runIndexCandidate) (int, error) {
		verified, err := r.readIndexedRuns(ctx, batch, responsibleID, r.readCommandHeader, false)
		result = append(result, verified...)
		return limit - len(result), err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// walkRunIndexMonth merges bounded CQL pages. The consumer returns the next
// batch budget, or zero when it has all the rows it needs.
func (r *RunsRepo) walkRunIndexMonth(ctx context.Context, partitions []*runIndexPartition, budget int,
	consume func([]runIndexCandidate) (int, error),
) (err error) {
	readers := make([]*runIndexReader, len(partitions))
	defer func() {
		for _, reader := range readers {
			if reader != nil && reader.iter.Close() != nil {
				err = errors.Join(err, catalogFailure(ctx, "could not read ScyllaDB run index candidates"))
			}
		}
	}()
	group, opening := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	for i, partition := range partitions {
		if opening.Err() != nil {
			break
		}
		group.Go(func() error {
			// The iterators keep reading after this opening group has
			// completed, so their queries are bound to the list context.
			iter := r.query(ctx, "SELECT created_at_ns,command_id FROM "+r.index+" WHERE scope=? AND shard=? AND month=?",
				partition.scope, partition.shard, partition.month).Consistency(gocql.LocalQuorum).Idempotent(true).PageSize(32).Iter()
			reader := &runIndexReader{candidate: runIndexCandidate{partition: *partition}, iter: iter}
			if reader.advance() {
				readers[i] = reader
				return nil
			}
			if err := iter.Close(); err != nil {
				return catalogFailure(ctx, "could not open ScyllaDB run index candidates")
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var merge runIndexMerge
	for _, reader := range readers {
		if reader != nil {
			heap.Push(&merge, reader)
		}
	}
	for merge.Len() != 0 && budget > 0 {
		batchSize := min(2*runReadParallelism, budget)
		batch := make([]runIndexCandidate, 0, batchSize)
		for len(batch) < batchSize && merge.Len() != 0 {
			reader := heap.Pop(&merge).(*runIndexReader)
			batch = append(batch, reader.candidate)
			if reader.advance() {
				heap.Push(&merge, reader)
			}
		}
		budget, err = consume(batch)
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

type indexedRunProjection func(context.Context, string) (runCommand, error)

func (r *RunsRepo) readIndexedRuns(ctx context.Context, candidates []runIndexCandidate,
	responsibleID int64, read indexedRunProjection, workflowReferences bool,
) ([]domain.Run, error) {
	verified := make([]domain.Run, len(candidates))
	group, reads := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	for i, candidate := range candidates {
		group.Go(func() error {
			var err error
			verified[i], err = r.readIndexedRun(reads, candidate, responsibleID, read, workflowReferences)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	out := verified[:0]
	for _, run := range verified {
		if run.ID != "" {
			out = append(out, run)
		}
	}
	return out, nil
}

func (r *RunsRepo) readIndexedRun(ctx context.Context, candidate runIndexCandidate,
	responsibleID int64, read indexedRunProjection, workflowReferences bool,
) (domain.Run, error) {
	partition := candidate.partition
	shards := runIndexGlobalShards
	if partition.scope != runIndexGlobal && partition.scope != runIndexRecovery {
		shards = runIndexProjectShards
	}
	shard, valid := runIndexShard(candidate.address, shards)
	if !valid || shard != partition.shard || candidate.created <= 0 || runIndexMonth(candidate.created) != partition.month {
		if workflowReferences {
			return domain.Run{}, errors.New("invalid ScyllaDB candidate for workflow reference lookup")
		}
		return domain.Run{}, nil
	}
	command, err := read(ctx, candidate.address)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.state != commandActive {
		return domain.Run{}, nil
	}
	if err != nil {
		return domain.Run{}, err
	}
	run := command.run
	created, valid := runCreatedAtNS(run)
	if workflowReferences && (!valid || created != candidate.created) {
		return domain.Run{}, errors.New("ScyllaDB workflow reference candidate differs from the Run's creation time")
	}
	matchesScope := runIndexScopeMatches(partition.scope, command)
	if workflowReferences && partition.scope == runIndexRecovery && run.Status == "queued" {
		matchesScope = true
	}
	if !valid || created != candidate.created || !matchesScope ||
		responsibleID > 0 && run.ExecutionContext.ResponsibleUserID != responsibleID {
		return domain.Run{}, nil
	}
	if err := r.requireMySQLDispatchVisibility(ctx, command); err != nil {
		if errors.Is(err, errMySQLRunImportPending) {
			return domain.Run{}, nil
		}
		return domain.Run{}, err
	}
	return run, nil
}

func runIndexScopeMatches(scope string, command runCommand) bool {
	switch scope {
	case runIndexGlobal:
		return true
	case runIndexRecovery:
		return activeRunStatus(command.run.Status)
	default:
		if command.fixedAdmission != nil && command.fixedAdmission.Auto == nil && scope == runIndexFixedSubmitPrefix+command.fixedAdmission.RunnerID {
			return command.fixedAdmission.Queued == nil
		}
		return scope == runIndexProjectPrefix+command.projectID
	}
}
