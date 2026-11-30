package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub"
)

const maxBackupBytes = 256 * 1024

func memoryFileAllowed(relative string) bool {
	base := filepath.Base(relative)
	if base == "AGENTS.md" || base == "CLAUDE.md" || base == "CLAUDE.local.md" {
		return true
	}
	parts := strings.Split(filepath.ToSlash(relative), "/")
	for i, part := range parts {
		if part == ".cursor" && i+2 < len(parts) && parts[i+1] == "rules" && strings.HasSuffix(base, ".mdc") {
			return true
		}
		if part == "memory" && strings.HasSuffix(base, ".md") {
			return true
		}
	}
	return false
}

func backup(ctx context.Context, c apiClient, project, machine, root string, watch time.Duration) error {
	if machine == "" || strings.ContainsAny(machine, "/\\:.") || root == "" || watch < 0 {
		return errors.New("backup requires -dir and a safe -machine name")
	}
	sync := func() error {
		saved := 0
		err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if file != root && (d.Name() == ".git" || d.Name() == "node_modules" || d.Name() == "target") {
					return filepath.SkipDir
				}
				return nil
			}
			if !d.Type().IsRegular() {
				return nil
			}
			rel, err := filepath.Rel(root, file)
			if err != nil {
				return err
			}
			if !memoryFileAllowed(rel) {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if info.Size() > maxBackupBytes {
				return fmt.Errorf("backup entry exceeds limit: %s", rel)
			}
			data, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			if len(data) > maxBackupBytes || !utf8.Valid(data) {
				return fmt.Errorf("backup entry is not eligible: %s", rel)
			}
			var out hub.Memory
			in := hub.MemoryInput{MemoryQuery: hub.MemoryQuery{Project: project, Scope: "file", Key: machine + "/" + filepath.ToSlash(rel)}, Body: string(data)}
			if err := c.call(ctx, http.MethodPost, "/memory", in, &out); err != nil {
				return err
			}
			saved++
			return nil
		})
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]int{"backed_up": saved})
	}
	return repeat(ctx, watch, sync)
}

func restore(ctx context.Context, c apiClient, project, machine, root, rel string) error {
	if root == "" || machine == "" || strings.ContainsAny(machine, "/\\:.") || !filepath.IsLocal(rel) || filepath.Clean(rel) != rel || !memoryFileAllowed(rel) {
		return errors.New("restore requires -dir, -machine, and a supported relative -file")
	}
	var saved []hub.Memory
	in := hub.MemoryQuery{Project: project, Scope: "file", Key: machine + "/" + filepath.ToSlash(rel)}
	if err := c.call(ctx, http.MethodPost, "/memory/search", in, &saved); err != nil {
		return err
	}
	if len(saved) != 1 {
		return errors.New("backup was not found")
	}
	localRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	current := localRoot
	parts := strings.Split(rel, string(filepath.Separator))
	for _, part := range parts[:len(parts)-1] {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(current, 0700); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("restore path crosses a non-directory or symlink")
		}
	}
	destination := filepath.Join(localRoot, rel)
	handle, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		destination += ".mantis-restore"
		handle, err = os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	}
	if err != nil {
		return err
	}
	_, werr := handle.WriteString(saved[0].Body)
	if err := errors.Join(werr, handle.Close()); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]string{"restored": destination})
}
