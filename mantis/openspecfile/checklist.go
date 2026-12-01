// Package openspecfile reads and rewrites only Markdown checklist markers.
package openspecfile

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"mantis.local/mantis/hub"
)

var checkbox = regexp.MustCompile(`^[ \t]*[-+*][ \t]+\[([ xX])\][ \t]+(.+)`)
var numbered = regexp.MustCompile(`^(\d+(?:\.\d+)+)[ \t]+`)
var heading = regexp.MustCompile(`^ {0,3}#{1,6}[ \t]+(.*)`)
var fencePattern = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})(.*)$")

type Item struct {
	Entry  hub.ImportEntry
	marker int
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func Parse(data []byte, sequential bool) ([]Item, error) {
	var out []Item
	seen := map[string]bool{}
	offset := 0
	section, previous, fence := "", "", ""
	for _, line := range strings.Split(string(data), "\n") {
		start := offset
		offset += len(line) + 1
		if start == 0 && strings.HasPrefix(line, "\ufeff") {
			line = strings.TrimPrefix(line, "\ufeff")
			start += 3
		}
		if match := fencePattern.FindStringSubmatch(line); match != nil {
			if fence == "" {
				fence = match[1]
			} else if match[1][0] == fence[0] && len(match[1]) >= len(fence) && strings.TrimSpace(match[2]) == "" {
				fence = ""
			}
			continue
		}
		if fence != "" {
			continue
		}
		if match := heading.FindStringSubmatch(line); match != nil {
			section = strings.TrimSpace(match[1])
			previous = ""
			continue
		}
		match := checkbox.FindStringSubmatchIndex(line)
		if match == nil {
			continue
		}
		body := strings.TrimSpace(line[match[4]:match[5]])
		if body == "" {
			return nil, errors.New("empty checklist entry")
		}
		fingerprint := digest(section + "\x00" + body)
		key := "task-" + fingerprint
		if explicit := numbered.FindStringSubmatch(body); explicit != nil {
			key = explicit[1]
		}
		if seen[key] {
			return nil, fmt.Errorf("duplicate checklist identity %s", key)
		}
		seen[key] = true
		e := hub.ImportEntry{Key: key, Title: body, Fingerprint: fingerprint, Done: line[match[2]] != ' '}
		if sequential && previous != "" {
			e.Dependencies = []string{previous}
		}
		out = append(out, Item{e, start + match[2]})
		previous = key
	}
	if len(out) == 0 {
		return nil, errors.New("no OpenSpec checklist entries found")
	}
	return out, nil
}

// Conflict identifies approved entries that no longer match their working copy.
type Conflict struct {
	Tasks   []hub.PendingTask
	message string
}

func (c *Conflict) Error() string { return c.message }

func Writeback(path string, pending []hub.PendingTask) (int, error) {
	if len(pending) == 0 {
		return 0, nil
	}
	stat, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !stat.Mode().IsRegular() {
		return 0, errors.New("tasks.md must be a regular file")
	}
	original, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	items, err := Parse(original, false)
	if err != nil {
		return 0, &Conflict{Tasks: pending, message: err.Error()}
	}
	byKey := map[string]Item{}
	for _, i := range items {
		byKey[i.Entry.Key] = i
	}
	output := bytes.Clone(original)
	changed := 0
	var mismatched []hub.PendingTask
	for _, p := range pending {
		i, ok := byKey[p.Key]
		if !ok || i.Entry.Fingerprint != p.Fingerprint {
			mismatched = append(mismatched, p)
			continue
		}
		if output[i.marker] == ' ' {
			output[i.marker] = 'x'
			changed++
		}
	}
	if len(mismatched) > 0 {
		return 0, &Conflict{Tasks: mismatched, message: fmt.Sprintf("source changed for %s; no checkboxes were written", mismatched[0].Key)}
	}
	if changed == 0 {
		return 0, nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".mantis-tasks-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := tmp.Chmod(stat.Mode().Perm()); err != nil {
		return 0, err
	}
	if _, err := tmp.Write(output); err != nil {
		return 0, err
	}
	if err := tmp.Sync(); err != nil {
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	currentStat, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !currentStat.Mode().IsRegular() || !os.SameFile(stat, currentStat) {
		return 0, &Conflict{Tasks: pending, message: "tasks.md was replaced during writeback; retry after inspecting the file"}
	}
	current, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(original, current) {
		return 0, &Conflict{Tasks: pending, message: "tasks.md changed during writeback; retry after inspecting the file"}
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return 0, err
	}
	return changed, nil
}
