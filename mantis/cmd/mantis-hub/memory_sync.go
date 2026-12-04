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
	local, err := readWorkspaceMemory(w.root, name)
	if err != nil {
		return memorySyncReport{}, err
	}
	if local.managed {
		return memorySyncReport{Path: name, State: "managed"}, nil
	}
	ref := w.ref
	ref.LogicalPath = name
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
	return report, tx.Commit()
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
	return w.pushMemory(ctx, ref, local.body, digest, base)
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

func (w workspaceMemorySync) pushMemory(ctx context.Context, ref hub.MemoryFileRef, body, digest string,
	base memorySyncBaseline) (memorySyncBaseline, memorySyncReport, error) {
	requestID := "ms_" + ruleChecksum(strings.Join([]string{ref.Project, ref.Machine, ref.LogicalPath, strconv.Itoa(base.Version), digest}, "\x00"))
	in := hub.MemoryFileSyncInput{MemoryFileInput: hub.MemoryFileInput{MemoryFileRef: ref, Content: body, ExpectedVersion: &base.Version}, RequestID: requestID}
	var reply hub.MemoryFileSyncResult
	if err := w.client.call(ctx, http.MethodPost, "/memory/files/sync", in, &reply); err != nil {
		return base, memorySyncReport{}, err
	}
	report := memorySyncReport{Path: ref.LogicalPath, State: reply.State, ConflictID: reply.ConflictID, Version: reply.Head.Version}
	switch reply.State {
	case "applied", "unchanged":
		return memorySyncBaseline{Version: reply.Head.Version, LocalDigest: digest, RemoteDigest: reply.Head.Digest}, report, nil
	case "conflict":
		base.ConflictID, base.ConflictDigest = reply.ConflictID, digest
		return base, report, nil
	default:
		return base, report, errors.New("Hub returned an unknown memory synchronization result")
	}
}
