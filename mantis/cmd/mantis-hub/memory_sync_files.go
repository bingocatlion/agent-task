// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/memoryfiles"
)

type workspaceMemoryFile struct {
	info    fs.FileInfo
	text    string
	body    string
	block   string
	start   int
	managed bool
}

func skipMemoryDirectory(name string) bool {
	return name == ".git" || name == "node_modules" || name == "target"
}

func allowedSyncMemoryPath(name string) bool {
	if !memoryfiles.Allowed(name) {
		return false
	}
	for _, part := range strings.Split(name, "/") {
		if skipMemoryDirectory(part) {
			return false
		}
	}
	return true
}

func checkMemoryParents(root *os.Root, name string) error {
	var prefix string
	parts := strings.Split(name, "/")
	for _, part := range parts[:len(parts)-1] {
		prefix = filepath.Join(prefix, part)
		info, err := root.Lstat(prefix)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("a memory path crosses a symlink or non-directory")
		}
	}
	return nil
}

func readWorkspaceMemory(root *os.Root, name string) (workspaceMemoryFile, error) {
	if err := checkMemoryParents(root, name); err != nil {
		return workspaceMemoryFile{}, err
	}
	info, raw, err := readManagedRuleFile(root, filepath.FromSlash(name))
	if err != nil || info == nil {
		return workspaceMemoryFile{}, err
	}
	out, err := projectWorkspaceMemory(raw)
	out.info = info
	return out, err
}

func projectWorkspaceMemory(raw string) (workspaceMemoryFile, error) {
	out := workspaceMemoryFile{text: raw, body: raw}
	if strings.Contains(raw, sidecarMarker) {
		out.managed = true
		return out, nil
	}
	if strings.Contains(raw, ruleBlockBegin) || strings.Contains(raw, ruleBlockEnd) {
		markerAt := strings.Index(raw, ruleBlockBegin)
		if markerAt == -1 {
			return out, errors.New("unmatched managed rule markers")
		}
		line, _, _ := strings.Cut(raw[markerAt:], "\n")
		marker := ruleBlockHeader.FindStringSubmatch(strings.TrimSuffix(line, "\r"))
		if len(marker) != 4 {
			return out, errors.New("invalid managed rule marker")
		}
		start, end, _, _, _, err := locateManagedRuleBlock(raw, marker[1])
		if err != nil {
			return out, err
		}
		out.start, out.block = start, raw[start:end]
		out.body = raw[:start] + raw[end:]
	}
	if len(out.body) > maxBackupBytes || !utf8.ValidString(out.body) {
		return out, errors.New("memory file must contain at most 256 KiB of UTF-8 text")
	}
	return out, nil
}

func writeWorkspaceMemory(root *os.Root, name, body string, local workspaceMemoryFile) error {
	if err := checkMemoryParents(root, name); err != nil {
		return err
	}
	remote, err := projectWorkspaceMemory(body)
	if err != nil {
		return err
	}
	if remote.managed || remote.block != "" {
		return errors.New("remote memory contains a managed rule; inspect or restore it manually")
	}
	if local.block != "" {
		before := strings.LastIndexByte(body[:min(local.start, len(body))], '\n') + 1
		if local.start+len(local.block) == len(local.text) && (body == "" || strings.HasSuffix(body, "\n")) {
			before = len(body)
		}
		block := local.block
		if before < len(body) && !strings.HasSuffix(block, "\n") {
			block += ruleLineEnding(local.text)
		}
		body = body[:before] + block + body[before:]
	}
	if local.info != nil && local.text == body {
		return nil
	}
	return (ruleFilePlan{ruleSyncView: ruleSyncView{Filename: name}, info: local.info,
		createMode: 0600, original: local.text, updated: body}).apply(root)
}
