// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	runFamilyHeadKind    = 0
	runFamilyGraphKind   = 1
	runFamilyReceiptKind = 2
	runFamilyHandoffKind = 3
	runFamilyHeadKey     = "head"
	runFamilySourceKey   = "source"
)

type runFamilyAuthority struct {
	session       *gocql.Session
	table         string
	children      string
	workflows     *WorkflowsRepo
	requireSource bool
}

type runFamilyHead struct {
	root, project, runner string
	version               int64
	operation             gocql.UUID
	lease                 runstore.Lease
	now                   time.Time
}

type runFamilyAttempt struct {
	Parent string `json:"parent"`
	Node   string `json:"node"`
	Number int    `json:"attempt"`
}

func (a runFamilyAttempt) childID() string {
	return runstore.NativeRunnerChildRunID(a.Parent, a.Node, a.Number)
}

type runFamilyReceipt struct {
	Attempt   runFamilyAttempt      `json:"attempt"`
	Workflow  string                `json:"workflow"`
	Operation gocql.UUID            `json:"operation"`
	Reference *familyChildReference `json:"reference,omitempty"`
	Sealed    bool                  `json:"sealed,omitempty"`
}

func (s runFamilyAuthority) readHead(ctx context.Context, root string) (runFamilyHead, error) {
	if s.table == "" {
		return runFamilyHead{}, runstore.ErrRunChildConflict
	}
	var end, now int64
	head := runFamilyHead{root: root}
	q := "SELECT project_id,runner_id,version,operation_id,lease_owner,lease_generation,lease_until_ms,toUnixTimestamp(now()) FROM " + s.table
	err := s.session.Query(q+" WHERE root_id=? AND kind=? AND entry_id=?", root, runFamilyHeadKind, runFamilyHeadKey).
		WithContext(ctx).Consistency(gocql.LocalSerial).Scan(&head.project, &head.runner, &head.version, &head.operation,
		&head.lease.Owner, &head.lease.Generation, &end, &now)
	if err != nil {
		return runFamilyHead{}, err
	}
	if head.version < 1 || !validProjectID(head.project) || !validProjectID(head.runner) ||
		head.operation == (gocql.UUID{}) || !validWorkerClaimOwner(head.lease.Owner) || head.lease.Generation < 1 || end < 0 || now <= 0 {
		return runFamilyHead{}, runstore.ErrRunChildConflict
	}
	head.lease.Until, head.now = time.UnixMilli(end).UTC(), time.UnixMilli(now).UTC()
	return head, nil
}

func (s runFamilyAuthority) batch(ctx context.Context) *gocql.Batch {
	batch := s.session.NewBatch(gocql.LoggedBatch).WithContext(ctx).SerialConsistency(gocql.LocalSerial)
	batch.Cons = gocql.LocalQuorum
	return batch
}

func (s runFamilyAuthority) apply(batch *gocql.Batch) (bool, error) {
	applied, iter, err := s.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	return applied, err
}

func (s runFamilyAuthority) insertPayload(batch *gocql.Batch, root string, kind int, key string, payload []byte) {
	batch.Query("INSERT INTO "+s.table+" (root_id,kind,entry_id,payload) VALUES (?,?,?,?) IF NOT EXISTS", root, kind, key, payload)
}

// initialize records an already admitted root. It does not claim a Runner
// slot, copy an unverified root, or replace an existing family's authority.
func (s runFamilyAuthority) initialize(ctx context.Context, root domain.Run) error {
	return s.initializeRoot(ctx, root, nil)
}

func (s runFamilyAuthority) initializeRoot(ctx context.Context, root domain.Run, source *runFamilyHandoffRecord) error {
	ec := root.ExecutionContext
	lease := runLease(root)
	if s.table == "" || !validFamilyRoot(root) || !activeRunStatus(root.Status) || !validWorkerClaimOwner(lease.Owner) ||
		lease.Generation < 1 || lease.Generation > math.MaxInt32 || deadlineMillis(lease.Until) <= 0 ||
		s.requireSource != (source != nil) {
		return runstore.ErrRunChildConflict
	}
	payload, err := encodeRunGraph(root)
	if err != nil {
		return err
	}
	batch := s.batch(ctx)
	var op gocql.UUID
	if source != nil {
		if !source.valid() || source.Handle.RunID != root.ID || source.Slot.RunnerID != ec.ExecutionRunnerID ||
			source.Owner != lease.Owner || source.Generation != lease.Generation || source.UntilMS != deadlineMillis(lease.Until) {
			return ErrRunFamilyHandoffConflict
		}
		body, err := json.Marshal(source)
		if err != nil {
			return err
		}
		op = source.Handle.Operation
		s.insertPayload(batch, root.ID, runFamilyHandoffKind, runFamilySourceKey, body)
	} else {
		op, err = gocql.RandomUUID()
		if err != nil {
			return err
		}
	}
	batch.Query("INSERT INTO "+s.table+" (root_id,kind,entry_id,project_id,runner_id,version,operation_id,lease_owner,lease_generation,lease_until_ms)"+
		" VALUES (?,?,?,?,?,1,?,?,?,?) IF NOT EXISTS", root.ID, runFamilyHeadKind, runFamilyHeadKey, ec.ProjectID, ec.ExecutionRunnerID,
		op, lease.Owner, lease.Generation, deadlineMillis(lease.Until))
	s.insertPayload(batch, root.ID, runFamilyGraphKind, root.ID, payload)
	applied, err := s.apply(batch)
	if applied && err == nil {
		return nil
	}
	if source != nil {
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, readErr := s.readHandoffRoot(check, *source); readErr != nil {
			return errors.Join(ErrRunCommitUnknown, err, readErr)
		}
		return nil
	}
	if err == nil {
		return runstore.ErrRunChildConflict
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := s.readHead(check, root.ID)
	if readErr == nil && observed.operation == op {
		return nil
	}
	return errors.Join(ErrRunCommitUnknown, err, readErr)
}

func (s runFamilyAuthority) readHandoffRoot(ctx context.Context, source runFamilyHandoffRecord) (domain.Run, error) {
	if !s.requireSource || !source.valid() {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	head, err := s.readHead(ctx, source.Handle.RunID)
	if err != nil {
		return domain.Run{}, err
	}
	body, err := s.payload(ctx, head.root, runFamilyHandoffKind, runFamilySourceKey)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	if err != nil {
		return domain.Run{}, err
	}
	var stored runFamilyHandoffRecord
	if len(body) > runFamilyHandoffLimit || json.Unmarshal(body, &stored) != nil || stored != source ||
		head.runner != source.Slot.RunnerID || head.lease.Generation < source.Generation {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	run, err := s.readGraph(ctx, head, head.root)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	if err == nil && !validFamilyRoot(run) {
		return domain.Run{}, ErrRunFamilyHandoffConflict
	}
	return run, err
}

func validFamilyRoot(run domain.Run) bool {
	return run.Revision > 0 && validFamilyRunScope(run)
}

func validFamilyRunScope(run domain.Run) bool {
	ec := run.ExecutionContext
	_, err := commandAddress(run.ID)
	return err == nil && !run.IsWorkspace() && run.WorkflowID != "" &&
		run.WorkflowSnapshot.ID == run.WorkflowID && ec.RunID == run.ID && ec.TraceID != "" && ec.ResponsibleUserID > 0 &&
		validProjectID(ec.ProjectID) && validProjectID(ec.ExecutionRunnerID) && ec.ExecutionMode == domain.ExecutionModeRunner &&
		ec.ExecutionPinned && ec.RunnerWorkspaceLayout == domain.RunnerWorkspaceLayoutShared &&
		(ec.ExecutionPool == "" || ec.ExecutionPool == domain.ExecutionPoolProjectAuto) &&
		ec.ParentRunID == "" && ec.ParentNodeID == "" && ec.WorkspaceRunID == ""
}

func (s runFamilyAuthority) payload(ctx context.Context, root string, kind int, key string) ([]byte, error) {
	var payload []byte
	err := s.session.Query("SELECT payload FROM "+s.table+" WHERE root_id=? AND kind=? AND entry_id=?", root, kind, key).
		WithContext(ctx).Consistency(gocql.LocalSerial).Scan(&payload)
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 || len(payload) > maxRunGraphBytes {
		return nil, runstore.ErrRunChildConflict
	}
	return payload, nil
}

func (s runFamilyAuthority) readGraph(ctx context.Context, head runFamilyHead, id string) (domain.Run, error) {
	body, err := s.payload(ctx, head.root, runFamilyGraphKind, id)
	if err != nil {
		return domain.Run{}, err
	}
	var run domain.Run
	if decodeRunGraph(body, &run) != nil || run.ID != id || run.ExecutionContext.RunID != id || run.Revision < 1 ||
		run.WorkflowID == "" || run.WorkflowSnapshot.ID != run.WorkflowID || !validRunStatus(run.Status) ||
		run.ExecutionContext.ProjectID != head.project || run.ExecutionContext.ExecutionRunnerID != head.runner ||
		!run.ExecutionContext.ExecutionPinned || run.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner ||
		run.ExecutionContext.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	assignLease(&run, head.lease)
	return run, nil
}

func (s runFamilyAuthority) readReceipt(ctx context.Context, root, child string) (runFamilyReceipt, error) {
	body, err := s.payload(ctx, root, runFamilyReceiptKind, child)
	if err != nil {
		return runFamilyReceipt{}, err
	}
	var record runFamilyReceipt
	if json.Unmarshal(body, &record) != nil || record.Attempt.Parent == "" || record.Attempt.Node == "" ||
		record.Attempt.Number <= 0 || record.Attempt.childID() != child || record.Workflow == "" || record.Operation == (gocql.UUID{}) ||
		record.Reference != nil && !record.Reference.valid() || record.Sealed && record.Reference == nil {
		return runFamilyReceipt{}, runstore.ErrRunChildConflict
	}
	return record, nil
}

func runFamilyLive(head runFamilyHead, owner string, generation int) error {
	if !head.lease.HeldBy(owner, generation, head.now) {
		return runstore.ErrRunLeaseLost
	}
	return nil
}

// guard advances the family version on every graph mutation. The version
// makes the complete ancestry checked before a write part of the same CAS.
func (s runFamilyAuthority) guard(batch *gocql.Batch, head runFamilyHead, op gocql.UUID) {
	batch.Query("UPDATE "+s.table+" SET version=?,operation_id=? WHERE root_id=? AND kind=? AND entry_id=?"+
		" IF version=? AND lease_owner=? AND lease_generation=?"+string(liveLease),
		head.version+1, op, head.root, runFamilyHeadKind, runFamilyHeadKey, head.version,
		head.lease.Owner, head.lease.Generation)
}

func (s runFamilyAuthority) guardFamilyVersion(batch *gocql.Batch, head runFamilyHead, op gocql.UUID) {
	batch.Query("UPDATE "+s.table+" SET version=?,operation_id=? WHERE root_id=? AND kind=? AND entry_id=? IF version=?",
		head.version+1, op, head.root, runFamilyHeadKind, runFamilyHeadKey, head.version)
}

func (s runFamilyAuthority) canReplay(ctx context.Context, head runFamilyHead, owner string, generation int) (bool, error) {
	observed, err := s.readHead(ctx, head.root)
	if err != nil {
		return false, err
	}
	if err := runFamilyLive(observed, owner, generation); err != nil {
		return false, err
	}
	return head.version == observed.version, nil
}

func (s runFamilyAuthority) takeOver(ctx context.Context, root, owner string, previousGeneration int, ttl time.Duration) (runstore.Lease, error) {
	if s.table == "" || !validWorkerClaimOwner(owner) || previousGeneration < 1 || previousGeneration >= math.MaxInt32 ||
		ttl < time.Millisecond {
		return runstore.Lease{}, runstore.ErrRunLeaseLost
	}
	head, err := s.readHead(ctx, root)
	if err != nil {
		return runstore.Lease{}, err
	}
	if head.lease.Generation != previousGeneration || head.lease.Until.After(head.now) || head.version == math.MaxInt64 {
		return runstore.Lease{}, runstore.ErrRunLeaseLost
	}
	run, err := s.readGraph(ctx, head, root)
	if err != nil {
		return runstore.Lease{}, err
	}
	if !activeRunStatus(run.Status) {
		return runstore.Lease{}, runstore.ErrRunLeaseLost
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return runstore.Lease{}, err
	}
	next := runstore.Lease{Owner: owner, Generation: previousGeneration + 1, Until: head.now.Add(ttl).Truncate(time.Millisecond)}
	query := "UPDATE " + s.table + " SET version=?,operation_id=?,lease_owner=?,lease_generation=?,lease_until_ms=?" +
		" WHERE root_id=? AND kind=? AND entry_id=? IF version=? AND lease_generation=?" + string(expiredLease)
	applied, err := s.session.Query(query, head.version+1, op, owner, next.Generation, deadlineMillis(next.Until),
		root, runFamilyHeadKind, runFamilyHeadKey, head.version, previousGeneration).
		WithContext(ctx).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).MapScanCAS(make(map[string]any))
	if applied && err == nil {
		return next, nil
	}
	if err == nil {
		return runstore.Lease{}, runstore.ErrRunLeaseLost
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	current, readErr := s.readHead(proof, root)
	if readErr == nil && current.operation == op && current.lease == next {
		return next, nil
	}
	return runstore.Lease{}, errors.Join(ErrRunCommitUnknown, err, readErr)
}
