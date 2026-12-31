// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

const (
	workflowReferenceShards      = 64
	workflowReferenceHeadKind    = 0
	workflowReferenceReceiptKind = 1
	workflowReferencePendingKind = 2
	workflowReferenceHeadKey     = "head"
)

var (
	errWorkflowReferenceStale   = errors.New("ScyllaDB workflow reference epoch changed or closed")
	errWorkflowReferenceInvalid = errors.New("invalid ScyllaDB workflow reference fence")
	errWorkflowReferenceUnknown = errors.New("ScyllaDB workflow reference decision could not be confirmed")
)

type workflowReferenceFence struct {
	session   *gocql.Session
	table     string
	headHints *workflowReferenceHeadHints
}

type workflowReferencePartition struct {
	workflow   string
	generation int64
	shard      int
}

func (p workflowReferencePartition) valid() bool {
	return validProjectID(p.workflow) && p.generation > 0 && p.shard >= 0 && p.shard < workflowReferenceShards
}

// A hint only says that the head row has existed. The conditional batch
// still checks the open epoch, including after a concurrent workflow freeze.
type workflowReferenceHeadHints struct {
	mu    sync.Mutex
	known map[workflowReferencePartition]struct{}
}

func (h *workflowReferenceHeadHints) contains(part workflowReferencePartition) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, known := h.known[part]
	return known
}

func (h *workflowReferenceHeadHints) record(part workflowReferencePartition) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, known := h.known[part]; known {
		return
	}
	const limit = 8 * workflowReferenceShards
	if h.known == nil {
		h.known = make(map[workflowReferencePartition]struct{})
	} else if len(h.known) == limit {
		clear(h.known)
	}
	h.known[part] = struct{}{}
}

type workflowReferenceHead struct {
	epoch  int64
	closed bool
	op     gocql.UUID
}

func (h workflowReferenceHead) valid() bool {
	if h.epoch == 0 {
		return h == (workflowReferenceHead{})
	}
	return h.epoch > 0 && h.closed == (h.epoch%2 == 1) && h.op != (gocql.UUID{})
}

type workflowReferenceCommand struct {
	kind        string
	key         string
	fingerprint string
	op          gocql.UUID
}

func (c workflowReferenceCommand) valid() bool {
	return validProjectID(c.kind) && c.key != "" && len(c.key) <= 512 && !strings.ContainsRune(c.key, '\x00') &&
		validIssueDispatchDigest(c.fingerprint) && c.op != (gocql.UUID{})
}

func (c workflowReferenceCommand) address() (string, int) {
	digest := sha256.Sum256([]byte(c.kind + "\x00" + c.key))
	return fmt.Sprintf("%x", digest), int(digest[0]) % workflowReferenceShards
}

type workflowReferenceReceipt struct {
	command workflowReferenceCommand
	settled bool
}

func (f workflowReferenceFence) head(ctx context.Context, p workflowReferencePartition) (workflowReferenceHead, error) {
	return f.readHead(ctx, p, gocql.LocalSerial)
}

func (f workflowReferenceFence) readHead(ctx context.Context, p workflowReferencePartition, consistency gocql.Consistency) (workflowReferenceHead, error) {
	var h workflowReferenceHead
	if !p.valid() {
		return h, errWorkflowReferenceInvalid
	}
	err := f.session.QueryWithContext(ctx, "SELECT epoch,closed,operation_id FROM "+f.table+
		" WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=?",
		p.workflow, p.generation, p.shard, workflowReferenceHeadKind, workflowReferenceHeadKey).
		Consistency(consistency).Scan(&h.epoch, &h.closed, &h.op)
	if err == nil && !h.valid() {
		err = errWorkflowReferenceInvalid
	}
	if err == nil {
		f.headHints.record(p)
	}
	return h, err
}

// initialize installs the only implicit open state. Retrying it must never
// reopen or reset a shard that a delete operation has already frozen.
func (f workflowReferenceFence) initialize(ctx context.Context, p workflowReferencePartition) error {
	if !p.valid() {
		return errWorkflowReferenceInvalid
	}
	applied, err := f.session.QueryWithContext(ctx, "INSERT INTO "+f.table+
		" (workflow_id,generation,shard,kind,entry_key,epoch,closed,operation_id) VALUES (?,?,?,?,?,0,false,?) IF NOT EXISTS",
		p.workflow, p.generation, p.shard, workflowReferenceHeadKind, workflowReferenceHeadKey, gocql.UUID{}).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if applied && err == nil {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if _, readErr := f.head(proof, p); readErr != nil {
		return errors.Join(errWorkflowReferenceUnknown, err, readErr)
	}
	return nil
}

// transition freezes an open shard or reopens the same operation's frozen
// shard. Both changes advance the epoch, including after a blocked delete.
func (f workflowReferenceFence) transition(ctx context.Context, p workflowReferencePartition,
	previous workflowReferenceHead, operation gocql.UUID,
) (workflowReferenceHead, error) {
	if !p.valid() || !previous.valid() || previous.epoch == math.MaxInt64 || operation == (gocql.UUID{}) ||
		previous.closed && previous.op != operation || !previous.closed && previous.op == operation {
		return workflowReferenceHead{}, errWorkflowReferenceInvalid
	}
	next := workflowReferenceHead{epoch: previous.epoch + 1, closed: !previous.closed, op: operation}
	applied, err := f.session.QueryWithContext(ctx, "UPDATE "+f.table+" SET epoch=?,closed=?,operation_id=?"+
		" WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=? IF epoch=? AND closed=? AND operation_id=?",
		next.epoch, next.closed, next.op, p.workflow, p.generation, p.shard, workflowReferenceHeadKind, workflowReferenceHeadKey,
		previous.epoch, previous.closed, previous.op).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if applied && err == nil {
		return next, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := f.head(proof, p)
	if readErr == nil && observed == next {
		return next, nil
	}
	if err != nil || readErr != nil {
		return workflowReferenceHead{}, errors.Join(errWorkflowReferenceUnknown, err, readErr)
	}
	return workflowReferenceHead{}, errWorkflowReferenceStale
}

func (f workflowReferenceFence) batch(ctx context.Context) *gocql.Batch {
	batch := f.session.Batch(gocql.LoggedBatch).WithContext(ctx).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	return batch
}

func (f workflowReferenceFence) apply(batch *gocql.Batch) (bool, error) {
	applied, rows, err := f.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	return applied, err
}

// reserve binds the request to its original payload and publishes a pending
// row in the same LWT as the open-epoch check. The returned settled bit lets
// callers replay the primary receipt without running the command again.
func (f workflowReferenceFence) reserve(ctx context.Context, p workflowReferencePartition,
	epoch int64, command workflowReferenceCommand,
) (workflowReferenceReceipt, error) {
	return f.reserveWithHead(ctx, p, epoch, command, false)
}

func (f workflowReferenceFence) reserveWithHead(ctx context.Context, p workflowReferencePartition,
	epoch int64, command workflowReferenceCommand, initialize bool,
) (workflowReferenceReceipt, error) {
	key, shard := command.address()
	if !p.valid() || shard != p.shard || epoch < 0 || epoch%2 != 0 || !command.valid() || initialize && epoch != 0 {
		return workflowReferenceReceipt{}, errWorkflowReferenceInvalid
	}
	batch := f.batch(ctx)
	if initialize {
		// A cold shard can create its head and reserve the first command in
		// one decision. The head condition prevents reopening a frozen shard.
		batch.Query("INSERT INTO "+f.table+
			" (workflow_id,generation,shard,kind,entry_key,epoch,closed,operation_id) VALUES (?,?,?,?,?,0,false,?) IF NOT EXISTS",
			p.workflow, p.generation, p.shard, workflowReferenceHeadKind, workflowReferenceHeadKey, gocql.UUID{})
	} else {
		batch.Query("UPDATE "+f.table+" SET epoch=? WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=? IF epoch=? AND closed=false",
			epoch, p.workflow, p.generation, p.shard, workflowReferenceHeadKind, workflowReferenceHeadKey, epoch)
	}
	batch.Query("INSERT INTO "+f.table+" (workflow_id,generation,shard,kind,entry_key,operation_id,command_kind,command_key,fingerprint,settled)"+
		" VALUES (?,?,?,?,?,?,?,?,?,false) IF NOT EXISTS", p.workflow, p.generation, p.shard, workflowReferenceReceiptKind,
		key, command.op, command.kind, command.key, command.fingerprint)
	batch.Query("INSERT INTO "+f.table+" (workflow_id,generation,shard,kind,entry_key,operation_id) VALUES (?,?,?,?,?,?) IF NOT EXISTS",
		p.workflow, p.generation, p.shard, workflowReferencePendingKind, key, command.op)
	applied, err := f.apply(batch)
	if applied && err == nil {
		f.headHints.record(p)
		return workflowReferenceReceipt{command: command}, nil
	}
	return f.resolveReceipt(ctx, p, key, command, err)
}

// settleConfirmed is reserved for callers that have confirmed publication or
// sealed rejection in the original authority. A timeout alone is not proof.
func (f workflowReferenceFence) settleConfirmed(ctx context.Context, p workflowReferencePartition, command workflowReferenceCommand) error {
	key, shard := command.address()
	if !p.valid() || shard != p.shard || !command.valid() {
		return errWorkflowReferenceInvalid
	}
	batch := f.batch(ctx)
	batch.Query("UPDATE "+f.table+" SET settled=true WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=?"+
		" IF settled=false AND operation_id=? AND fingerprint=?", p.workflow, p.generation, p.shard, workflowReferenceReceiptKind,
		key, command.op, command.fingerprint)
	batch.Query("DELETE FROM "+f.table+" WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=? IF operation_id=?",
		p.workflow, p.generation, p.shard, workflowReferencePendingKind, key, command.op)
	applied, err := f.apply(batch)
	if applied && err == nil {
		return nil
	}
	receipt, resolveErr := f.resolveReceipt(ctx, p, key, command, err)
	if resolveErr != nil {
		return resolveErr
	}
	if !receipt.settled {
		return errors.Join(errWorkflowReferenceUnknown, err)
	}
	return nil
}

func (f workflowReferenceFence) resolveReceipt(ctx context.Context, p workflowReferencePartition, key string,
	expected workflowReferenceCommand, writeErr error,
) (workflowReferenceReceipt, error) {
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	receipt, err := f.readReceipt(proof, p, key)
	if err == nil {
		if receipt.command != expected {
			return workflowReferenceReceipt{}, errWorkflowReferenceInvalid
		}
		return receipt, nil
	}
	if writeErr == nil && errors.Is(err, gocql.ErrNotFound) {
		return workflowReferenceReceipt{}, errWorkflowReferenceStale
	}
	return workflowReferenceReceipt{}, errors.Join(errWorkflowReferenceUnknown, writeErr, err)
}

func (f workflowReferenceFence) readReceipt(ctx context.Context, p workflowReferencePartition, key string) (workflowReferenceReceipt, error) {
	var receipt workflowReferenceReceipt
	err := f.session.QueryWithContext(ctx, "SELECT operation_id,command_kind,command_key,fingerprint,settled FROM "+f.table+
		" WHERE workflow_id=? AND generation=? AND shard=? AND kind=? AND entry_key=?",
		p.workflow, p.generation, p.shard, workflowReferenceReceiptKind, key).Consistency(gocql.LocalSerial).
		Scan(&receipt.command.op, &receipt.command.kind, &receipt.command.key, &receipt.command.fingerprint, &receipt.settled)
	if err == nil {
		address, shard := receipt.command.address()
		if !receipt.command.valid() || address != key || shard != p.shard {
			return workflowReferenceReceipt{}, errWorkflowReferenceInvalid
		}
	}
	return receipt, err
}

// drained checks the same frozen epoch on both sides of the pending lookup.
// Previously settled receipts are excluded by the clustering key.
func (f workflowReferenceFence) drained(ctx context.Context, p workflowReferencePartition, frozen workflowReferenceHead) (bool, error) {
	if !frozen.valid() || !frozen.closed {
		return false, errWorkflowReferenceInvalid
	}
	before, err := f.head(ctx, p)
	if err != nil || before != frozen {
		return false, errors.Join(errWorkflowReferenceStale, err)
	}
	var key string
	err = f.session.QueryWithContext(ctx, "SELECT entry_key FROM "+f.table+
		" WHERE workflow_id=? AND generation=? AND shard=? AND kind=? LIMIT 1", p.workflow, p.generation, p.shard, workflowReferencePendingKind).
		Consistency(gocql.LocalQuorum).Scan(&key)
	if !errors.Is(err, gocql.ErrNotFound) {
		return false, err
	}
	after, err := f.head(ctx, p)
	if err != nil || after != frozen {
		return false, errors.Join(errWorkflowReferenceStale, err)
	}
	return true, nil
}
