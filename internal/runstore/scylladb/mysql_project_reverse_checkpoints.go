// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

// The 053 archive remains authoritative for the optional SQL 060 projection.
// A SQL workspace head cannot represent earlier attempts or authorize a lease.
type reverseCheckpointInventory struct {
	runs              map[string]bool
	bodies            map[gocql.UUID]*reverseCheckpointBody
	rejected, current int
}

type reverseCheckpointBody struct {
	runID          string
	evidence       nativeWorkspaceCheckpointEvidence
	attempt        int
	actor, decided int64
	current        bool
	archive        NativeWorkspaceCheckpointArchive
	marker         bool
	chunks         [][]byte
}

func (b *reverseCheckpointBody) accept(row ScyllaMySQLReverseNativeRow) error {
	if len(row.cell("bucket")) != 4 || len(row.cell("chunk_index")) != 4 || row.text("run_id") != b.runID {
		return ErrCheckpointArchiveConflict
	}
	bucket, index := row.number("bucket"), row.number("chunk_index")
	data := row.cell("data")
	if bucket == checkpointMarkerBucket {
		phase, err := checkpointArchivePhase(checkpointArchiveRow{runID: b.runID, data: data, digest: row.text("sha256")}, b.runID, b.archive)
		if err != nil || index != 0 || b.marker || phase != checkpointComplete {
			return ErrCheckpointArchiveConflict
		}
		b.marker = true
		return nil
	}
	if index < 0 || index >= int64(len(b.chunks)) || bucket != index/checkpointArchiveChunksPerBucket || b.chunks[index] != nil ||
		int64(len(data)) != min(int64(checkpointArchiveChunkBytes), b.archive.Size-index*checkpointArchiveChunkBytes) || artifactDigest(data) != row.text("sha256") {
		return ErrCheckpointArchiveConflict
	}
	b.chunks[index] = data
	return nil
}

// Read from the sealed cells in logical order. No live Scylla reader is
// needed when the same verification runs against the independent MySQL stage.
func verifyReverseCheckpointBodies(bodies map[gocql.UUID]*reverseCheckpointBody, rows []ScyllaMySQLReverseNativeRow) error {
	for _, row := range rows {
		var id gocql.UUID
		if row.Table != checkpointArchiveChunkTable || !slices.Equal(row.Columns, []string{`"archive_id"`, `"bucket"`, `"chunk_index"`, `"data"`, `"run_id"`, `"sha256"`}) || len(row.Cells) != 6 || len(row.cell("archive_id")) != len(id) {
			return ErrCheckpointArchiveInvalid
		}
		copy(id[:], row.cell("archive_id"))
		body := bodies[id]
		if body == nil {
			return ErrCheckpointArchiveConflict
		}
		if err := body.accept(row); err != nil {
			return err
		}
	}
	for _, body := range bodies {
		if !body.marker {
			return ErrCheckpointArchiveMissing
		}
		digest := sha256.New()
		for _, chunk := range body.chunks {
			if chunk == nil {
				return ErrCheckpointArchiveMissing
			}
			digest.Write(chunk)
		}
		if hex.EncodeToString(digest.Sum(nil)) != body.archive.SHA256 {
			return ErrCheckpointArchiveConflict
		}
	}
	return nil
}

func validCheckpointAuthorityID(data []byte) bool {
	var zero gocql.UUID
	return len(data) == len(zero) && !bytes.Equal(data, zero[:])
}

func (a scyllaReverseArchive) checkpointAuthority(projectID string) (func(int64, string) bool, error) {
	projects := a.byTable[projectTable]
	if len(projects) != 1 || projects[0].text("project_id") != projectID || len(projects[0].cell("archived_at")) != 0 || projects[0].cell("archived_by") != nil && projects[0].number("archived_by") != 0 {
		return nil, ErrFixedNativeApprovalScope
	}
	p := domain.Project{ID: projectID, OwnerID: projects[0].number("owner_user_id")}
	if p.OwnerID <= 0 || projects[0].number("roster_version") <= 0 || projects[0].number("project_version") < projects[0].number("roster_version") ||
		!validCheckpointAuthorityID(projects[0].cell("operation_id")) || len(projects[0].cell("created_at")) != 8 || len(projects[0].cell("updated_at")) != 8 ||
		json.Unmarshal(projects[0].cell("members"), &p.Members) != nil || p.Members == nil {
		return nil, ErrFixedNativeApprovalScope
	}
	for i, m := range p.Members {
		role, ok := domain.NormalizeProjectMemberRole(m.Role)
		if !ok || role != m.Role || m.UserID <= 0 || i > 0 && p.Members[i-1].UserID >= m.UserID {
			return nil, ErrFixedNativeApprovalScope
		}
	}
	active := map[int64]string{}
	for _, account := range a.byTable[accountsTable] {
		id := account.number("account_id")
		login, valid := accountLogin(account.text("canonical_login"))
		var profile accountProfile
		raw, kind := account.cell("profile"), account.text("account_kind")
		if !valid || login != account.text("canonical_login") || account.text("account_state") != accountActive || id <= 0 || active[id] != "" ||
			account.number("account_version") <= 0 || !validCheckpointAuthorityID(account.cell("account_nonce")) || !validCheckpointAuthorityID(account.cell("operation_id")) ||
			kind != accountProvider && kind != accountLocal || len(raw) > maxAccountProfile || json.Unmarshal(raw, &profile) != nil || profile.CreatedAt.IsZero() || profile.UpdatedAt.IsZero() {
			return nil, ErrFixedNativeApprovalScope
		}
		if name, ok := accountLogin(profile.LoginName); !ok || name != login {
			return nil, ErrFixedNativeApprovalScope
		}
		active[id] = login
	}
	if active[p.OwnerID] == "" {
		return nil, ErrFixedNativeApprovalScope
	}
	// External administrator allowlists are not part of the sealed evidence.
	return func(id int64, login string) bool {
		canonical, ok := accountLogin(login)
		return p.HasWritableMember(id) && active[id] != "" && (login == "" || ok && active[id] == canonical)
	}, nil
}

func (a scyllaReverseArchive) verifyCheckpoints(project string) (reverseCheckpointInventory, error) {
	var zero reverseCheckpointInventory
	inventory := reverseCheckpointInventory{runs: map[string]bool{}}
	bodies := map[gocql.UUID]*reverseCheckpointBody{}
	var authorized func(int64, string) bool
	var total int64
	for _, row := range a.byTable[runCommandTable] {
		if d := row.cell("native_checkpoint_until_ms"); d != nil && (len(d) != 8 || row.number("native_checkpoint_until_ms") != 0) {
			return zero, errScyllaReverseCheckpointHistory
		}
		raw := row.cell("native_script")
		if len(raw) == 0 && len(row.cell("native_checkpoint")) == 0 {
			continue
		}
		script, err := readFixedNativeScriptEvidence(raw)
		if err != nil {
			return zero, err
		}
		if script.lastReworkCheckpoint() == nil {
			if len(row.cell("native_checkpoint")) != 0 {
				return zero, errScyllaReverseCheckpointHistory
			}
			continue
		}
		if authorized == nil {
			authorized, err = a.checkpointAuthority(project)
			if err != nil {
				return zero, err
			}
		}
		cmd, err := readReverseCheckpointCommand(project, row)
		if err != nil {
			return zero, err
		}
		runID := cmd.run.ID
		final := cmd.nativeApproval.Decision.Approver
		if inventory.runs[runID] || !authorized(cmd.run.ExecutionContext.ResponsibleUserID, "") || !authorized(final.UserID, final.Login) {
			return zero, ErrFixedNativeApprovalScope
		}
		inventory.runs[runID] = true
		add := func(c *nativeWorkspaceCheckpointEvidence, attempt int, pending, decided, actor int64, current bool) error {
			if c.State != nativeCheckpointSaved || c.Operation != NativeWorkspaceCapture || c.Archive == nil || c.Abandoned ||
				c.WorkspaceIdentity != cmd.workspaceCleanup.WorkspaceIdentity || c.SavedMS != c.ChangedMS || c.SavedMS < pending || c.SavedMS > decided || bodies[c.ID] != nil ||
				c.Archive.Size > scyllaReverseMaxNativeBytes-total {
				return errScyllaReverseCheckpointHistory
			}
			total += c.Archive.Size
			bodies[c.ID] = &reverseCheckpointBody{runID: runID, evidence: *c, attempt: attempt, actor: actor, decided: decided, current: current, archive: *c.Archive, chunks: make([][]byte, (c.Archive.Size+checkpointArchiveChunkBytes-1)/checkpointArchiveChunkBytes)}
			return nil
		}
		for index, prior := range cmd.nativeScript.Reworks {
			if !authorized(prior.Decision.UserID, prior.Decision.Login) {
				return zero, ErrFixedNativeApprovalScope
			}
			if prior.Checkpoint != nil {
				if err := add(prior.Checkpoint, index+1, prior.Gate.PendingMS, prior.Decision.DecidedMS, prior.Decision.UserID, false); err != nil {
					return zero, err
				}
				inventory.rejected++
			}
		}
		if cmd.nativeCheckpoint != nil {
			if err := add(cmd.nativeCheckpoint, cmd.nativeScript.nodeAttempt(), cmd.nativeApproval.PendingMS, cmd.nativeApproval.Decision.Decided, final.UserID, true); err != nil {
				return zero, err
			}
			inventory.current++
		}
	}
	if err := verifyReverseCheckpointBodies(bodies, a.byTable[checkpointArchiveChunkTable]); err != nil {
		return zero, err
	}
	inventory.bodies = bodies
	return inventory, nil
}

func readReverseCheckpointCommand(project string, row ScyllaMySQLReverseNativeRow) (runCommand, error) {
	var zero runCommand
	cmd := runCommand{state: row.text("command_state"), projectID: project, address: row.text("command_id")}
	if cmd.state != commandActive || row.text("project_id") != project || len(row.cell("mysql_dispatch_origin")) != 0 || row.text("lease_owner") != "" || row.number("lease_until_ms") != 0 ||
		len(row.cell("native_checkpoint_until_ms")) != 8 || row.number("native_checkpoint_until_ms") != 0 || row.text("run_status") != "succeeded" ||
		decodeRunGraph(row.cell("run_payload"), &cmd.run) != nil || cmd.run.ID != runIDPrefix+cmd.address || cmd.run.Status != "succeeded" || cmd.run.ExecutionContext.ProjectID != project ||
		cmd.run.AdmissionState != FixedAdmissionReleased || cmd.run.WorkspaceCleanedAt.IsZero() || cmd.run.Generation != 0 || cmd.run.OwnerInstanceID != "" || !cmd.run.LeaseUntil.IsZero() {
		return zero, errScyllaReverseCheckpointHistory
	}
	cmd.run.Generation = int(row.number("lease_generation"))
	var err error
	cmd.fixedAdmission, err = decodeFixedRunAdmission(row.cell("fixed_admission"), cmd, true)
	if err != nil || cmd.fixedAdmission.Auto != nil || cmd.fixedAdmission.Settled == nil {
		return zero, ErrFixedRunAdmissionConflict
	}
	cmd.workerClaim, err = decodeWorkerClaimEvidence(row.cell("worker_claim"), row.number("worker_claim_until_ms"), cmd)
	if err != nil {
		return zero, err
	}
	cmd.nativeApproval, err = decodeFixedNativeApproval(row.cell("native_approval"), cmd)
	if err != nil || cmd.nativeApproval.Decision == nil {
		return zero, errScyllaReverseCheckpointHistory
	}
	cmd.nativeScript, err = decodeFixedNativeScriptEvidence(row.cell("native_script"), cmd, true)
	if err != nil || validateFixedNativeApproval(cmd, true) != nil {
		return zero, errScyllaReverseCheckpointHistory
	}
	cmd.workspaceCleanup, err = decodeFixedNativeCleanup(row.cell("native_cleanup"), cmd)
	if err != nil || cmd.workspaceCleanup.Receipt == nil {
		return zero, ErrFixedAdmissionCleanupRequired
	}
	if data := row.cell("native_checkpoint"); data != nil {
		cmd.nativeCheckpoint, err = decodeNativeWorkspaceCheckpoint(data, 0, cmd)
		if err != nil {
			return zero, err
		}
		canonical, err := encodeNativeWorkspaceCheckpoint(*cmd.nativeCheckpoint)
		if err != nil || !bytes.Equal(canonical, data) {
			return zero, ErrNativeWorkspaceCheckpointConflict
		}
	}
	return cmd, nil
}

var errReverseCheckpointMaterialization = errors.New("ScyllaDB checkpoint history requires complete bound attempts and original archive bytes")
