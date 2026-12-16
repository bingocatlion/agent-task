// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"

	"github.com/gocql/gocql"
)

const (
	NativeWorkspaceCapture = "capture"
	NativeWorkspaceRestore = "restore"

	nativeCheckpointIdle      = "idle"
	nativeCheckpointCapturing = "capturing"
	nativeCheckpointSaved     = "saved"
	nativeCheckpointRestoring = "restoring"
	nativeCheckpointReady     = "ready"
	nativeCheckpointFailed    = "failed"

	nativeWorkspaceCheckpointTTL         = 45 * time.Second
	nativeWorkspaceCheckpointMaxEvidence = 4096
	nativeCheckpointExpiredLWT           = " AND native_checkpoint_until_ms <= toUnixTimestamp(now())"
	nativeCheckpointLiveLWT              = " AND native_checkpoint_until_ms > toUnixTimestamp(now())"
)

var (
	ErrNativeWorkspaceCheckpointConflict  = errors.New("ScyllaDB has no eligible native workspace checkpoint for this operation")
	ErrNativeWorkspaceCheckpointInUse     = errors.New("ScyllaDB native workspace checkpoint is in use")
	ErrNativeWorkspaceCheckpointLeaseLost = errors.New("ScyllaDB native workspace checkpoint lease is no longer current")
)

// NativeWorkspaceCheckpointArchive identifies complete immutable bytes. Its ID
// is the capture lease that created the archive.
type NativeWorkspaceCheckpointArchive struct {
	ID     gocql.UUID `json:"id"`
	Size   int64      `json:"size"`
	SHA256 string     `json:"sha256"`
}

// NativeWorkspaceCheckpointLease is an internal capability. The public
// NativeWorkspaceCheckpoint response omits credentials and storage IDs.
type NativeWorkspaceCheckpointLease struct {
	ID                gocql.UUID                        `json:"-"`
	Generation        int64                             `json:"-"`
	Operation         string                            `json:"-"`
	Until             time.Time                         `json:"-"`
	RunnerID          string                            `json:"-"`
	WorkspaceIdentity string                            `json:"-"`
	Archive           *NativeWorkspaceCheckpointArchive `json:"-"`
}

// TransferScope associates a Runner transfer handle with the immutable lease
// coordinates. Renewing the lease does not change the scope.
func (lease NativeWorkspaceCheckpointLease) TransferScope(runID string) string {
	key := binary.BigEndian.AppendUint32(nil, uint32(len(runID)))
	key = append(key, runID...)
	key = append(key, lease.ID[:]...)
	key = binary.BigEndian.AppendUint64(key, uint64(lease.Generation))
	key = append(key, lease.Operation...)
	return artifactDigest(key)
}

type NativeWorkspaceCheckpoint struct {
	Status     string                            `json:"status"`
	CanCapture bool                              `json:"canCapture"`
	Restorable bool                              `json:"restorable"`
	SavedAt    *time.Time                        `json:"savedAt,omitempty"`
	RestoredAt *time.Time                        `json:"restoredAt,omitempty"`
	Error      string                            `json:"error,omitempty"`
	Archive    *NativeWorkspaceCheckpointArchive `json:"-"`
	RunnerID   string                            `json:"-"`
	ProjectID  string                            `json:"-"`
	Generation int64                             `json:"-"`
}

type nativeWorkspaceCheckpointEvidence struct {
	ID                gocql.UUID                        `json:"id"`
	Generation        int64                             `json:"generation"`
	Operation         string                            `json:"operation"`
	State             string                            `json:"state"`
	TaskID            string                            `json:"taskId"`
	WorkspaceIdentity string                            `json:"workspaceIdentity"`
	Source            fixedNativeScriptResult           `json:"source"`
	Archive           *NativeWorkspaceCheckpointArchive `json:"archive,omitempty"`
	ChangedMS         int64                             `json:"changedMs"`
	SavedMS           int64                             `json:"savedMs,omitempty"`
	RestoredMS        int64                             `json:"restoredMs,omitempty"`
	DeadlineMS        int64                             `json:"-"`
	Abandoned         bool                              `json:"abandoned,omitempty"`
}

func (r *RunsRepo) NativeWorkspaceCheckpointsEnabled() bool {
	return r != nil && r.nativeCheckpoints
}

func nativeCheckpointCaptureEligible(command runCommand) bool {
	approval, admission := command.nativeApproval, command.fixedAdmission
	return approval != nil && approval.ResumeIdentity == "" && approval.Decision == nil && admission != nil && admission.Held != nil &&
		admission.Settled == nil && command.workspaceCleanup == nil && command.state == commandActive &&
		command.run.Status == "waiting" && command.run.OwnerInstanceID == "" && command.run.WorkspaceCleanedAt.IsZero()
}

func nativeCheckpointRestoreEligible(command runCommand) bool {
	approval, admission, cleanup := command.nativeApproval, command.fixedAdmission, command.workspaceCleanup
	return approval != nil && approval.Decision != nil && admission != nil && admission.Settled != nil &&
		cleanup != nil && cleanup.authorizesReleased(*admission.Settled) && command.run.Status == "succeeded" && command.run.OwnerInstanceID == "" &&
		(command.run.Revision == 0 || command.run.WorkspaceCleanedAt.UnixMilli() == cleanup.Receipt.CompletedMS)
}

func validNativeCheckpointArchive(a *NativeWorkspaceCheckpointArchive) bool {
	return a != nil && a.ID != (gocql.UUID{}) && a.Size > 0 && a.Size <= runtime.WorkspaceCheckpointArchiveMaxBytes &&
		a.SHA256 != "" && canonicalSHA256(a.SHA256) == a.SHA256
}

func (e nativeWorkspaceCheckpointEvidence) inFlight() bool {
	return e.State == nativeCheckpointCapturing || e.State == nativeCheckpointRestoring
}

func (e nativeWorkspaceCheckpointEvidence) activeAt(now time.Time) bool {
	return e.inFlight() && e.DeadlineMS > now.UnixMilli()
}

func (e nativeWorkspaceCheckpointEvidence) matches(lease NativeWorkspaceCheckpointLease) bool {
	return e.ID == lease.ID && e.Generation == lease.Generation && e.Operation == lease.Operation && e.WorkspaceIdentity == lease.WorkspaceIdentity
}

func (e nativeWorkspaceCheckpointEvidence) lease(runnerID string) NativeWorkspaceCheckpointLease {
	return NativeWorkspaceCheckpointLease{ID: e.ID, Generation: e.Generation, Operation: e.Operation,
		Until: time.UnixMilli(e.DeadlineMS).UTC(), RunnerID: runnerID, WorkspaceIdentity: e.WorkspaceIdentity, Archive: e.Archive}
}

func decodeNativeWorkspaceCheckpoint(data []byte, deadline int64, command runCommand) (*nativeWorkspaceCheckpointEvidence, error) {
	var e nativeWorkspaceCheckpointEvidence
	if len(data) > nativeWorkspaceCheckpointMaxEvidence || json.Unmarshal(data, &e) != nil || !e.validFor(command, deadline) {
		return nil, ErrNativeWorkspaceCheckpointConflict
	}
	e.DeadlineMS = deadline
	return &e, nil
}

func (e nativeWorkspaceCheckpointEvidence) validFor(command runCommand, deadline int64) bool {
	if e.ID == (gocql.UUID{}) || e.Generation <= 0 || e.ChangedMS <= 0 || e.SavedMS < 0 || e.RestoredMS < 0 ||
		(e.Archive == nil) != (e.SavedMS == 0) || e.Archive != nil && !validNativeCheckpointArchive(e.Archive) ||
		e.SavedMS > e.ChangedMS || e.RestoredMS > e.ChangedMS || (e.RestoredMS > 0) != (e.State == nativeCheckpointReady) ||
		!domain.ValidRunnerWorkspaceIdentity(e.WorkspaceIdentity) || command.nativeScript == nil || command.nativeScript.Result == nil ||
		e.TaskID != command.nativeScript.TaskID || e.Source != *command.nativeScript.Result || command.nativeApproval == nil || command.nativeApproval.ResumeIdentity != "" ||
		e.Source.Generation != command.run.Generation ||
		e.Abandoned && (e.Operation != NativeWorkspaceCapture || e.State != nativeCheckpointFailed) || (deadline > 0) != e.inFlight() || deadline < 0 || deadline > 0 && deadline <= e.ChangedMS {
		return false
	}
	for _, prior := range command.nativeScript.Reworks {
		if c := prior.Checkpoint; c != nil && (e.Generation <= c.Generation || e.ID == c.ID || e.Archive != nil && e.Archive.ID == c.ID || e.WorkspaceIdentity != c.WorkspaceIdentity) {
			return false
		}
	}
	if cleanup := command.workspaceCleanup; cleanup != nil && cleanup.WorkspaceIdentity != e.WorkspaceIdentity {
		return false
	}
	switch e.Operation {
	case NativeWorkspaceCapture:
		switch e.State {
		case nativeCheckpointCapturing:
			if !nativeCheckpointCaptureEligible(command) {
				return false
			}
		case nativeCheckpointSaved:
			if e.Archive == nil || e.Archive.ID != e.ID {
				return false
			}
		case nativeCheckpointFailed:
		default:
			return false
		}
	case NativeWorkspaceRestore:
		if !nativeCheckpointRestoreEligible(command) || e.Archive == nil ||
			e.State != nativeCheckpointRestoring && e.State != nativeCheckpointReady && e.State != nativeCheckpointFailed {
			return false
		}
	default:
		return false
	}
	return true
}

func nativeCheckpointSnapshot(command runCommand) NativeWorkspaceCheckpoint {
	state := NativeWorkspaceCheckpoint{Status: nativeCheckpointIdle, CanCapture: nativeCheckpointCaptureEligible(command), ProjectID: command.projectID}
	if command.fixedAdmission != nil && command.fixedAdmission.Held != nil {
		state.RunnerID = command.fixedAdmission.Held.RunnerID
	}
	e := command.nativeCheckpoint
	if e == nil {
		return state
	}
	state.Status, state.Archive, state.Generation = e.State, e.Archive, e.Generation
	if e.Archive != nil {
		saved := time.UnixMilli(e.SavedMS).UTC()
		state.SavedAt = &saved
	}
	if e.RestoredMS > 0 {
		restored := time.UnixMilli(e.RestoredMS).UTC()
		state.RestoredAt = &restored
	}
	active := e.activeAt(command.serverNow)
	state.CanCapture = state.CanCapture && !active && e.Archive == nil
	state.Restorable = nativeCheckpointRestoreEligible(command) && e.Archive != nil && !active && e.State != nativeCheckpointReady
	if e.inFlight() && !active {
		state.Status = nativeCheckpointFailed
		state.Error = "工作区操作已中断，可重试原检查点"
	} else if e.State == nativeCheckpointFailed {
		state.Error = "Runner 未确认工作区操作成功，可重试原检查点"
	}
	return state
}

func (r *RunsRepo) readNativeCheckpointCommand(ctx context.Context, runID string) (runCommand, error) {
	if !r.NativeWorkspaceCheckpointsEnabled() {
		return runCommand{}, ErrNativeWorkspaceCheckpointConflict
	}
	address, err := commandAddress(runID)
	if err != nil {
		return runCommand{}, err
	}
	command, err := r.readCommandProjectionWithNative(ctx, address, "run_header", true)
	if err == nil && command.state != commandActive {
		return runCommand{}, runstore.ErrRunDispatchNotFound
	}
	return command, err
}

func (r *RunsRepo) ReadNativeWorkspaceCheckpoint(ctx context.Context, runID string) (NativeWorkspaceCheckpoint, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.readNativeCheckpointCommand(ctx, runID)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return NativeWorkspaceCheckpoint{}, false, nil
	}
	if err != nil {
		return NativeWorkspaceCheckpoint{}, false, err
	}
	return nativeCheckpointSnapshot(command), true, nil
}

// BeginNativeWorkspaceCheckpoint serializes capture and restore with approval
// and cleanup in the run partition. The Runner and archive come from the
// original script and cleanup receipts.
func (r *RunsRepo) BeginNativeWorkspaceCheckpoint(ctx context.Context, runID, operation string,
	tasks *RunnerTasksRepo,
) (NativeWorkspaceCheckpointLease, error) {
	if operation != NativeWorkspaceCapture && operation != NativeWorkspaceRestore {
		return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointConflict
	}
	id, err := gocql.RandomUUID()
	if err != nil {
		return NativeWorkspaceCheckpointLease{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.readNativeCheckpointCommand(ctx, runID)
		if err != nil {
			return NativeWorkspaceCheckpointLease{}, err
		}
		previous := command.nativeCheckpoint
		if previous != nil && previous.activeAt(command.serverNow) {
			return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointInUse
		}
		var next nativeWorkspaceCheckpointEvidence
		var guard string
		if previous != nil {
			next = *previous
			if previous.inFlight() {
				guard = nativeCheckpointExpiredLWT
			}
		}
		switch operation {
		case NativeWorkspaceCapture:
			if !nativeCheckpointCaptureEligible(command) || previous != nil && previous.Archive != nil {
				return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointConflict
			}
			if err := r.validateNativeCleanupTasks(tasks); err != nil {
				return NativeWorkspaceCheckpointLease{}, err
			}
			script := command.nativeScript
			identity, err := tasks.confirmNativeScriptWorkspace(ctx, runID, *script)
			if err != nil {
				return NativeWorkspaceCheckpointLease{}, err
			}
			if previous != nil && identity != previous.WorkspaceIdentity {
				return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointConflict
			}
			if previous == nil {
				if prior := script.lastReworkCheckpoint(); prior != nil {
					next.Generation = prior.Generation
				}
			}
			next.State, next.TaskID, next.Source, next.WorkspaceIdentity = nativeCheckpointCapturing, script.TaskID, *script.Result, identity
		case NativeWorkspaceRestore:
			if !nativeCheckpointRestoreEligible(command) || previous == nil || previous.Archive == nil || previous.State == nativeCheckpointReady ||
				previous.WorkspaceIdentity != command.workspaceCleanup.WorkspaceIdentity {
				return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointConflict
			}
			next.State = nativeCheckpointRestoring
		}
		if next.Generation == math.MaxInt64 {
			return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointConflict
		}
		next.Operation, next.ID, next.Generation, next.Abandoned = operation, id, next.Generation+1, false
		next.ChangedMS = max(command.serverNow.UnixMilli(), next.ChangedMS)
		next.DeadlineMS = next.ChangedMS + nativeWorkspaceCheckpointTTL.Milliseconds()
		applied, err := r.writeNativeWorkspaceCheckpoint(ctx, command, next, guard)
		if err != nil {
			return NativeWorkspaceCheckpointLease{}, err
		}
		if applied {
			return next.lease(command.fixedAdmission.Held.RunnerID), nil
		}
	}
	return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointInUse
}

func currentNativeCheckpointLease(command runCommand, lease NativeWorkspaceCheckpointLease) bool {
	e := command.nativeCheckpoint
	return e != nil && e.matches(lease) && e.activeAt(command.serverNow) && command.fixedAdmission != nil && command.fixedAdmission.Held != nil &&
		command.fixedAdmission.Held.RunnerID == lease.RunnerID &&
		(lease.Operation == NativeWorkspaceCapture && nativeCheckpointCaptureEligible(command) ||
			lease.Operation == NativeWorkspaceRestore && nativeCheckpointRestoreEligible(command) && sameNativeCheckpointArchive(e.Archive, lease.Archive))
}

// ResolveNativeWorkspaceCheckpointLease supplies a peer with the original
// Runner, workspace identity and optional archive from the same authoritative
// read that checks the lease. Peer requests carry only the lease coordinates.
// An empty operation is reserved for closing the original transfer handle.
func (r *RunsRepo) ResolveNativeWorkspaceCheckpointLease(ctx context.Context, runID string, id gocql.UUID, generation int64,
	operation string,
) (NativeWorkspaceCheckpointLease, string, error) {
	if id == (gocql.UUID{}) || generation <= 0 || operation != "" && operation != NativeWorkspaceCapture && operation != NativeWorkspaceRestore {
		return NativeWorkspaceCheckpointLease{}, "", ErrNativeWorkspaceCheckpointLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.readNativeCheckpointCommand(ctx, runID)
	if err != nil {
		return NativeWorkspaceCheckpointLease{}, "", err
	}
	evidence := command.nativeCheckpoint
	if evidence == nil || command.fixedAdmission == nil || command.fixedAdmission.Held == nil ||
		evidence.ID != id || evidence.Generation != generation || operation != "" && evidence.Operation != operation {
		return NativeWorkspaceCheckpointLease{}, "", ErrNativeWorkspaceCheckpointLeaseLost
	}
	lease := evidence.lease(command.fixedAdmission.Held.RunnerID)
	if !currentNativeCheckpointLease(command, lease) {
		return NativeWorkspaceCheckpointLease{}, "", ErrNativeWorkspaceCheckpointLeaseLost
	}
	return lease, command.projectID, nil
}

func (r *RunsRepo) AuthorizeNativeWorkspaceCheckpoint(ctx context.Context, runID string, lease NativeWorkspaceCheckpointLease) error {
	current, _, err := r.ResolveNativeWorkspaceCheckpointLease(ctx, runID, lease.ID, lease.Generation, lease.Operation)
	if err != nil {
		return err
	}
	if current.Operation != lease.Operation || current.RunnerID != lease.RunnerID || current.WorkspaceIdentity != lease.WorkspaceIdentity ||
		lease.Operation == NativeWorkspaceRestore && !sameNativeCheckpointArchive(current.Archive, lease.Archive) {
		return ErrNativeWorkspaceCheckpointLeaseLost
	}
	return nil
}

func (r *RunsRepo) RenewNativeWorkspaceCheckpoint(ctx context.Context, runID string, lease NativeWorkspaceCheckpointLease) (NativeWorkspaceCheckpointLease, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.readNativeCheckpointCommand(ctx, runID)
		if err != nil {
			return NativeWorkspaceCheckpointLease{}, err
		}
		if !currentNativeCheckpointLease(command, lease) {
			return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointLeaseLost
		}
		next := *command.nativeCheckpoint
		next.ChangedMS = max(command.serverNow.UnixMilli(), next.ChangedMS)
		next.DeadlineMS = next.ChangedMS + nativeWorkspaceCheckpointTTL.Milliseconds()
		if applied, err := r.writeNativeWorkspaceCheckpoint(ctx, command, next, nativeCheckpointLiveLWT); err != nil || applied {
			return next.lease(lease.RunnerID), err
		}
	}
	return NativeWorkspaceCheckpointLease{}, ErrNativeWorkspaceCheckpointLeaseLost
}

// FinishNativeWorkspaceCheckpoint publishes only the exact captured archive,
// or the receipt that the original archive was restored by this lease.
func (r *RunsRepo) FinishNativeWorkspaceCheckpoint(ctx context.Context, runID string, lease NativeWorkspaceCheckpointLease,
	archive *NativeWorkspaceCheckpointArchive, operationErr error,
) (NativeWorkspaceCheckpoint, error) {
	state := nativeCheckpointFailed
	if operationErr == nil {
		if !validNativeCheckpointArchive(archive) {
			return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointConflict
		}
		switch lease.Operation {
		case NativeWorkspaceCapture:
			if archive.ID != lease.ID {
				return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointConflict
			}
			state = nativeCheckpointSaved
		case NativeWorkspaceRestore:
			if !sameNativeCheckpointArchive(archive, lease.Archive) {
				return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointConflict
			}
			state = nativeCheckpointReady
		default:
			return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointConflict
		}
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.readNativeCheckpointCommand(ctx, runID)
		if err != nil {
			return NativeWorkspaceCheckpoint{}, err
		}
		current := command.nativeCheckpoint
		if current != nil && !current.Abandoned && current.matches(lease) && current.State == state &&
			command.fixedAdmission != nil && command.fixedAdmission.Held != nil && command.fixedAdmission.Held.RunnerID == lease.RunnerID &&
			(state == nativeCheckpointFailed || sameNativeCheckpointArchive(current.Archive, archive)) {
			return nativeCheckpointSnapshot(command), nil
		}
		if !currentNativeCheckpointLease(command, lease) {
			return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointLeaseLost
		}
		next := *current
		next.State, next.DeadlineMS = state, 0
		next.ChangedMS = max(command.serverNow.UnixMilli(), next.ChangedMS)
		switch state {
		case nativeCheckpointSaved:
			if err := r.verifyNativeCheckpointArchive(ctx, runID, *archive); err != nil {
				return NativeWorkspaceCheckpoint{}, err
			}
			next.Archive, next.SavedMS = archive, next.ChangedMS
		case nativeCheckpointReady:
			next.RestoredMS = next.ChangedMS
		}
		applied, err := r.writeNativeWorkspaceCheckpoint(ctx, command, next, nativeCheckpointLiveLWT)
		if err != nil {
			return NativeWorkspaceCheckpoint{}, err
		}
		if applied {
			command.nativeCheckpoint = &next
			return nativeCheckpointSnapshot(command), nil
		}
	}
	return NativeWorkspaceCheckpoint{}, ErrNativeWorkspaceCheckpointLeaseLost
}

func sameNativeCheckpointArchive(a, b *NativeWorkspaceCheckpointArchive) bool {
	return a == b || a != nil && b != nil && *a == *b
}

func encodeNativeWorkspaceCheckpoint(e nativeWorkspaceCheckpointEvidence) ([]byte, error) {
	payload, err := json.Marshal(e)
	if err != nil || len(payload) > nativeWorkspaceCheckpointMaxEvidence {
		return nil, ErrNativeWorkspaceCheckpointConflict
	}
	return payload, nil
}

func (r *RunsRepo) writeNativeWorkspaceCheckpoint(ctx context.Context, current runCommand, next nativeWorkspaceCheckpointEvidence, guard string) (bool, error) {
	if current.version == math.MaxInt64 {
		return false, ErrNativeWorkspaceCheckpointConflict
	}
	payload, err := encodeNativeWorkspaceCheckpoint(next)
	if err != nil {
		return false, err
	}
	if _, err := decodeNativeWorkspaceCheckpoint(payload, next.DeadlineMS, current); err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	applied, err := r.cas(ctx, "UPDATE "+r.table+" SET command_version = ?, operation_id = ?, native_checkpoint = ?, native_checkpoint_until_ms = ?"+
		" WHERE command_id = ? IF command_version = ?"+guard, current.version+1, op, payload, next.DeadlineMS, current.address, current.version)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	observed, readErr := r.readNativeCheckpointCommand(proof, current.run.ID)
	if readErr == nil && observed.nativeCheckpoint != nil && sameNativeCheckpointWrite(*observed.nativeCheckpoint, next) {
		return true, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err)
}

func sameNativeCheckpointWrite(a, b nativeWorkspaceCheckpointEvidence) bool {
	if !sameNativeCheckpointArchive(a.Archive, b.Archive) {
		return false
	}
	a.Archive, b.Archive = nil, nil
	return a == b
}
