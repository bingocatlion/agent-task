package openspecfile

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mantis.local/mantis/hub/storage"
)

// Conflict identifies approved entries that no longer match their working copy.
type Conflict struct {
	Tasks       []storage.PendingTask           `json:"tasks"`
	Fingerprint string                          `json:"file_sha256"`
	Mismatches  []storage.TaskWritebackMismatch `json:"mismatches,omitempty"`
	message     string
}

func (c *Conflict) Error() string { return c.message }

// LineChange shows the exact approved line before and after a checkbox edit.
type LineChange struct {
	Key    string `json:"key"`
	Line   int    `json:"line"`
	Before string `json:"before"`
	After  string `json:"after"`
}

// WritebackPlan contains the visible diff and the candidate file images.
type WritebackPlan struct {
	BeforeSHA256 string       `json:"before_sha256"`
	AfterSHA256  string       `json:"after_sha256"`
	Changes      []LineChange `json:"changes"`

	path             string
	info             os.FileInfo
	original, output []byte
	pending          []storage.PendingTask
}

// PreviewWriteback computes a byte-preserving edit without modifying the file.
func PreviewWriteback(path string, pending []storage.PendingTask) (WritebackPlan, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return WritebackPlan{}, err
	}
	if !info.Mode().IsRegular() {
		return WritebackPlan{}, errors.New("tasks.md must be a regular file")
	}
	original, err := os.ReadFile(path)
	if err != nil {
		return WritebackPlan{}, err
	}
	p := WritebackPlan{
		path: path, info: info, original: original, output: bytes.Clone(original),
		pending: pending, BeforeSHA256: digest(string(original)), Changes: []LineChange{},
	}
	if len(pending) != 0 {
		if err := p.planChanges(); err != nil {
			return WritebackPlan{}, err
		}
	}
	p.AfterSHA256 = digest(string(p.output))
	return p, nil
}

// planChanges changes only the markers of still-matching approved items.
func (p *WritebackPlan) planChanges() error {
	items, err := Parse(p.original, false)
	if err != nil {
		return &Conflict{Tasks: p.pending, Fingerprint: p.BeforeSHA256, message: err.Error()}
	}
	byKey := make(map[string]Item, len(items))
	for _, item := range items {
		byKey[item.Entry.Key] = item
	}
	var mismatched []storage.PendingTask
	var details []storage.TaskWritebackMismatch
	for _, approved := range p.pending {
		item, ok := byKey[approved.Key]
		if !ok || item.Entry.Fingerprint != approved.Fingerprint {
			mismatched = append(mismatched, approved)
			detail := storage.TaskWritebackMismatch{TaskID: approved.TaskID, Reason: "missing"}
			if ok {
				detail.Reason = "edited"
				detail.Line = item.Line
				detail.ObservedFingerprint = item.Entry.Fingerprint
			}
			details = append(details, detail)
			continue
		}
		if p.output[item.Marker] == ' ' {
			p.output[item.Marker] = 'x'
			start := bytes.LastIndexByte(p.original[:item.Marker], '\n') + 1
			end := len(p.original)
			if next := bytes.IndexByte(p.original[item.Marker:], '\n'); next >= 0 {
				end = item.Marker + next
			}
			p.Changes = append(p.Changes, LineChange{
				Key: approved.Key, Line: item.Line,
				Before: string(bytes.TrimSuffix(p.original[start:end], []byte{'\r'})),
				After:  string(bytes.TrimSuffix(p.output[start:end], []byte{'\r'})),
			})
		}
	}
	if len(mismatched) != 0 {
		return &Conflict{Tasks: mismatched, Fingerprint: p.BeforeSHA256, Mismatches: details,
			message: fmt.Sprintf("source changed for %s; no checkboxes were written", mismatched[0].Key)}
	}
	return nil
}

// Apply replaces the original with the previewed image and checks the written
// fingerprint before the caller acknowledges it to the Hub.
func (p WritebackPlan) Apply() (int, error) {
	if len(p.Changes) == 0 {
		return 0, p.verifyFile(p.original)
	}
	tmp, err := os.CreateTemp(filepath.Dir(p.path), ".mantis-tasks-*")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	defer func() { _ = tmp.Close() }()
	if err := tmp.Chmod(p.info.Mode().Perm()); err != nil {
		return 0, err
	}
	if _, err := tmp.Write(p.output); err != nil {
		return 0, err
	}
	if err := tmp.Sync(); err != nil {
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	if err := p.verifyFile(p.original); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp.Name(), p.path); err != nil {
		return 0, err
	}
	if err := p.verifyFile(p.output); err != nil {
		return 0, err
	}
	return len(p.Changes), nil
}

// verifyFile detects an edited, moved or replaced source before commit or ack.
func (p WritebackPlan) verifyFile(expected []byte) error {
	info, err := os.Lstat(p.path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != p.info.Mode().Perm() ||
		(bytes.Equal(expected, p.original) && !os.SameFile(p.info, info)) {
		return &Conflict{Tasks: p.pending, Fingerprint: p.BeforeSHA256, message: "tasks.md was replaced during writeback"}
	}
	data, err := os.ReadFile(p.path)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, expected) {
		return &Conflict{Tasks: p.pending, Fingerprint: digest(string(data)), message: "tasks.md changed during writeback"}
	}
	return nil
}

// Writeback retains the original API for callers that only need edit counts.
func Writeback(path string, pending []storage.PendingTask) (int, error) {
	if len(pending) == 0 {
		return 0, nil
	}
	plan, err := PreviewWriteback(path, pending)
	if err != nil {
		return 0, err
	}
	return plan.Apply()
}
