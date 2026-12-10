// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/memoryfiles"
)

type workspaceMemorySync struct {
	client apiClient
	root   *os.Root
	state  *sql.DB
	ref    hub.MemoryFileRef
}

type memorySyncReport struct {
	Path       string `json:"path"`
	State      string `json:"state"`
	Version    int    `json:"version,omitempty"`
	ConflictID string `json:"conflict_id,omitempty"`
}

func syncWorkspaceMemory(ctx context.Context, client apiClient, project, machine, directory, stateDir string, watch time.Duration) error {
	if project == "" || machine == "" || strings.ContainsAny(machine, "/\\:.") || directory == "" || watch < 0 {
		return errors.New("memory-sync requires -project, -dir, a safe -machine name and a non-negative -watch interval")
	}
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	canonical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(canonical)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	state, err := openMemorySyncState(ctx, stateDir, strings.Join([]string{client.base, project, machine, canonical}, "\x00"))
	if err != nil {
		return err
	}
	defer func() { _ = state.Close() }()
	workspace := workspaceMemorySync{client: client, root: root, state: state, ref: hub.MemoryFileRef{Project: project, Machine: machine}}
	return repeat(ctx, watch, func() error {
		reports, err := workspace.reconcile(ctx)
		return errors.Join(err, json.NewEncoder(os.Stdout).Encode(reports))
	})
}

func (w workspaceMemorySync) reconcile(ctx context.Context) ([]memorySyncReport, error) {
	paths, err := w.memoryPaths(ctx)
	if err != nil {
		return nil, err
	}
	reports := []memorySyncReport{}
	var failures []error
	for _, name := range paths {
		if err := ctx.Err(); err != nil {
			return reports, err
		}
		report, err := w.reconcileFile(ctx, name)
		if err != nil {
			failures = append(failures, fmt.Errorf("memory %s: %w", name, err))
		} else if report.State != "current" {
			reports = append(reports, report)
		}
	}
	return reports, errors.Join(failures...)
}

func (w workspaceMemorySync) memoryPaths(ctx context.Context) ([]string, error) {
	paths := map[string]struct{}{}
	pending, err := pendingMemoryPaths(ctx, w.state)
	if err != nil {
		return nil, err
	}
	for _, path := range pending {
		if !allowedSyncMemoryPath(path) {
			return nil, errors.New("memory sync state contains an invalid pending path")
		}
		paths[path] = struct{}{}
	}
	if err := fs.WalkDir(w.root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && skipMemoryDirectory(entry.Name()) {
			return fs.SkipDir
		}
		if entry.Type().IsRegular() && allowedSyncMemoryPath(name) {
			paths[name] = struct{}{}
		}
		return ctx.Err()
	}); err != nil {
		return nil, err
	}
	prefix := w.ref.Machine + "/"
	query := hub.MemoryCatalogQuery{Project: w.ref.Project, Scope: "file", KeyPrefix: prefix, Limit: 100}
	for {
		var page hub.MemoryPage
		if err := w.client.call(ctx, http.MethodPost, "/memory/list", query, &page); err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			if name, ok := strings.CutPrefix(item.Key, prefix); ok && allowedSyncMemoryPath(name) {
				paths[name] = struct{}{}
			}
		}
		if page.NextCursor == "" {
			break
		}
		query.Cursor = page.NextCursor
	}
	return slices.Sorted(maps.Keys(paths)), nil
}

func (w workspaceMemorySync) reconcileFile(ctx context.Context, name string) (memorySyncReport, error) {
	tx, err := w.state.BeginTx(ctx, nil)
	if err != nil {
		return memorySyncReport{}, err
	}
	defer func() { _ = tx.Rollback() }()
	base, err := memoryBaseline(ctx, tx, name)
	if err != nil {
		return memorySyncReport{}, err
	}
	ref := w.ref
	ref.LogicalPath = name
	if base.Pending != nil {
		return w.recoverMemoryPush(ctx, tx, ref, base)
	}
	local, err := readWorkspaceMemory(w.root, name)
	if err != nil {
		return memorySyncReport{}, err
	}
	if local.managed {
		return memorySyncReport{Path: name, State: "managed"}, nil
	}
	var head hub.MemoryFileHead
	if err := w.client.call(ctx, http.MethodPost, "/memory/files/head", ref, &head); err != nil {
		return memorySyncReport{}, err
	}
	next, report, err := w.syncFile(ctx, ref, local, base, head)
	if err != nil {
		return report, err
	}
	if next != base {
		if err := saveMemoryBaseline(ctx, tx, name, next); err != nil {
			return report, err
		}
	}
	if err := tx.Commit(); err != nil {
		return report, err
	}
	if next.Pending != nil {
		return w.sendPreparedMemoryPush(ctx, ref, *next.Pending, local.body)
	}
	return report, nil
}

func (w workspaceMemorySync) syncFile(ctx context.Context, ref hub.MemoryFileRef, local workspaceMemoryFile, base memorySyncBaseline,
	head hub.MemoryFileHead) (memorySyncBaseline, memorySyncReport, error) {
	report := memorySyncReport{Path: ref.LogicalPath, State: "current", Version: head.Version}
	if local.block != "" && local.body == "" && base.Version == 0 && base.ConflictID == "" {
		if head.Digest == "" {
			report.State = "managed"
			return base, report, nil
		}
		return w.pullMemory(ctx, ref, local, head)
	}
	if local.info == nil && (base.Version != 0 || base.ConflictID != "") {
		report.State = "local_missing"
		return base, report, nil
	}
	var digest string
	if local.info != nil {
		digest = ruleChecksum(local.body)
	}
	if base.ConflictID != "" && base.ConflictDigest == digest {
		var conflict hub.MemoryFileConflict
		lookup := hub.MemoryFileConflictRef{Project: ref.Project, ConflictID: base.ConflictID}
		if err := w.client.call(ctx, http.MethodPost, "/memory/files/conflicts/get", lookup, &conflict); err != nil {
			return base, report, err
		}
		if conflict.Resolution == "" || conflict.Head.Deleted {
			report.State, report.ConflictID = "conflict", base.ConflictID
			if conflict.Resolution != "" {
				report.State = "remote_deleted"
				base = memorySyncBaseline{Version: conflict.Head.Version, LocalDigest: digest}
			}
			return base, report, nil
		}
		if conflict.Resolution == "incoming" && conflict.Head.Digest == conflict.IncomingDigest && conflict.Head.Version == conflict.ResolvedVersion {
			report.State, report.Version = "approved", conflict.Head.Version
			return memorySyncBaseline{Version: conflict.Head.Version, LocalDigest: digest, RemoteDigest: conflict.Head.Digest}, report, nil
		}
		return w.pullMemory(ctx, ref, local, conflict.Head)
	}
	if head.Digest != "" && digest == head.Digest {
		return memorySyncBaseline{Version: head.Version, RemoteDigest: head.Digest, LocalDigest: digest}, report, nil
	}
	if digest == base.LocalDigest && head.Version == base.Version && !head.Deleted {
		return base, report, nil
	}
	if head.Deleted && (digest == base.LocalDigest || local.info == nil) {
		report.State = "remote_deleted"
		return base, report, nil
	}
	if !head.Deleted && (local.info == nil || (digest == base.LocalDigest && base.LocalDigest == base.RemoteDigest)) {
		return w.pullMemory(ctx, ref, local, head)
	}
	input := memorySyncInput(ref, local.body, base.Version, digest)
	fingerprint, err := memorySyncFingerprint(input)
	if err != nil {
		return base, report, err
	}
	base.Pending = &memorySyncPending{RequestID: input.RequestID, InputSHA256: fingerprint, LocalDigest: digest,
		StoredDigest: ruleChecksum(memoryfiles.RedactSecrets(local.body))}
	return base, report, nil
}

func (w workspaceMemorySync) pullMemory(ctx context.Context, ref hub.MemoryFileRef, local workspaceMemoryFile,
	head hub.MemoryFileHead) (memorySyncBaseline, memorySyncReport, error) {
	report := memorySyncReport{Path: ref.LogicalPath, State: "pulled", Version: head.Version}
	ref.Version = head.Version
	var content hub.Memory
	if err := w.client.call(ctx, http.MethodPost, "/memory/files/get", ref, &content); err != nil {
		return memorySyncBaseline{}, report, err
	}
	if content.Version != head.Version || ruleChecksum(content.Body) != head.Digest {
		return memorySyncBaseline{}, report, errors.New("Hub memory response does not match the requested version and digest")
	}
	if err := writeWorkspaceMemory(w.root, ref.LogicalPath, content.Body, local); err != nil {
		return memorySyncBaseline{}, report, err
	}
	return memorySyncBaseline{Version: head.Version, LocalDigest: head.Digest, RemoteDigest: head.Digest}, report, nil
}

func memorySyncInput(ref hub.MemoryFileRef, body string, version int, digest string) hub.MemoryFileSyncInput {
	requestID := "ms_" + ruleChecksum(strings.Join([]string{ref.Project, ref.Machine, ref.LogicalPath, strconv.Itoa(version), digest}, "\x00"))
	return hub.MemoryFileSyncInput{MemoryFileInput: hub.MemoryFileInput{MemoryFileRef: ref, Content: body, ExpectedVersion: &version}, RequestID: requestID}
}

func memorySyncFingerprint(in hub.MemoryFileSyncInput) (string, error) {
	payload, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	return ruleChecksum(string(payload)), nil
}

func (w workspaceMemorySync) sendPreparedMemoryPush(ctx context.Context, ref hub.MemoryFileRef,
	pending memorySyncPending, body string,
) (memorySyncReport, error) {
	tx, err := w.state.BeginTx(ctx, nil)
	if err != nil {
		return memorySyncReport{}, err
	}
	defer func() { _ = tx.Rollback() }()
	base, err := memoryBaseline(ctx, tx, ref.LogicalPath)
	if err != nil {
		return memorySyncReport{}, err
	}
	if base.Pending == nil || *base.Pending != pending {
		// The write-ahead record was already handled by another process.
		return memorySyncReport{Path: ref.LogicalPath, State: "current", Version: base.Version}, nil
	}
	return w.sendMemoryPush(ctx, tx, ref, base, body)
}

func (w workspaceMemorySync) recoverMemoryPush(ctx context.Context, tx *sql.Tx, ref hub.MemoryFileRef,
	base memorySyncBaseline,
) (memorySyncReport, error) {
	local, localErr := readWorkspaceMemory(w.root, ref.LogicalPath)
	if localErr == nil && local.info != nil && !local.managed && ruleChecksum(local.body) == base.Pending.LocalDigest {
		return w.sendMemoryPush(ctx, tx, ref, base, local.body)
	}
	query := hub.MemoryFileSyncReceiptQuery{
		Project: ref.Project, RequestID: base.Pending.RequestID, InputSHA256: base.Pending.InputSHA256,
	}
	receipt := checkedReceipt[hub.MemoryFileSyncReceipt]{matches: func(got hub.MemoryFileSyncReceipt) bool {
		return got.Result == nil || matchesMemoryPush(ref, base.Version, base.Pending.StoredDigest, *got.Result)
	}}
	if err := w.client.postWithReceipt(ctx, "/memory/files/sync/receipt", query, &receipt); err != nil {
		return memorySyncReport{}, err
	}
	if receipt.value.Result != nil {
		return settleMemoryPush(ctx, tx, ref, base, *receipt.value.Result)
	}
	return memorySyncReport{}, errors.Join(
		fmt.Errorf("memory upload %s is unconfirmed and its original local contents are unavailable", base.Pending.RequestID), localErr)
}

func (w workspaceMemorySync) sendMemoryPush(ctx context.Context, tx *sql.Tx, ref hub.MemoryFileRef,
	base memorySyncBaseline, body string,
) (memorySyncReport, error) {
	in := memorySyncInput(ref, body, base.Version, base.Pending.LocalDigest)
	fingerprint, err := memorySyncFingerprint(in)
	if err != nil {
		return memorySyncReport{}, err
	}
	if in.RequestID != base.Pending.RequestID || fingerprint != base.Pending.InputSHA256 {
		return memorySyncReport{}, errors.New("memory sync upload does not match the prepared request")
	}
	storedDigest := base.Pending.StoredDigest
	if storedDigest == "" {
		// Journals made before stored_digest can still verify a file present locally.
		storedDigest = ruleChecksum(memoryfiles.RedactSecrets(body))
	}
	reply := checkedReceipt[hub.MemoryFileSyncResult]{matches: func(got hub.MemoryFileSyncResult) bool {
		return matchesMemoryPush(ref, base.Version, storedDigest, got)
	}}
	if err := w.client.postWithReceipt(ctx, "/memory/files/sync", in, &reply); err != nil {
		return memorySyncReport{}, err
	}
	return settleMemoryPush(ctx, tx, ref, base, reply.value)
}

func matchesMemoryPush(ref hub.MemoryFileRef, expected int, storedDigest string, reply hub.MemoryFileSyncResult) bool {
	head := reply.Head
	if head.Version <= 0 || head.Version < expected || (head.Deleted && head.Digest != "") ||
		(!head.Deleted && !storage.ValidSHA256(head.Digest)) {
		return false
	}
	switch reply.State {
	case "applied", "unchanged":
		if reply.ConflictID != "" || head.Deleted || (storedDigest != "" && head.Digest != storedDigest) {
			return false
		}
		return reply.State == "unchanged" || head.Version-1 == expected
	case "conflict":
		if !head.Deleted && (head.Version == expected || head.Digest == storedDigest) {
			return false
		}
		if storedDigest != "" {
			return reply.ConflictID == storage.FileMemoryConflictID(ref, expected, head.Version, storedDigest)
		}
		// An older journal with a missing local file has no redacted digest to compare.
		id, hasPrefix := strings.CutPrefix(reply.ConflictID, "mfc_")
		return hasPrefix && storage.ValidSHA256(id)
	default:
		return false
	}
}

func settleMemoryPush(ctx context.Context, tx *sql.Tx, ref hub.MemoryFileRef, base memorySyncBaseline,
	reply hub.MemoryFileSyncResult,
) (memorySyncReport, error) {
	report := memorySyncReport{Path: ref.LogicalPath, State: reply.State, ConflictID: reply.ConflictID, Version: reply.Head.Version}
	digest := base.Pending.LocalDigest
	base.Pending = nil
	switch reply.State {
	case "applied", "unchanged":
		base = memorySyncBaseline{Version: reply.Head.Version, LocalDigest: digest, RemoteDigest: reply.Head.Digest}
	case "conflict":
		base.ConflictID, base.ConflictDigest = reply.ConflictID, digest
	default:
		return report, errors.New("Hub returned an unknown memory synchronization result")
	}
	if err := saveMemoryBaseline(ctx, tx, ref.LogicalPath, base); err != nil {
		return report, err
	}
	return report, tx.Commit()
}
