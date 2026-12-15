// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

type checklistFileResult struct {
	Written  int                    `json:"written"`
	SHA256   string                 `json:"file_sha256,omitempty"`
	Conflict *openspecfile.Conflict `json:"conflict,omitempty"`
	Message  string                 `json:"message,omitempty"`
}

// applyChecklistFileCommand shares the CLI's local parser, checkout validation,
// and atomic file edit with the desktop. Hub credentials and network access are
// handled by the caller. The desktop submits one approved task at a time.
func applyChecklistFileCommand(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	var input struct {
		File string          `json:"file"`
		Task hub.PendingTask `json:"task"`
	}
	decoder := json.NewDecoder(io.LimitReader(in, 64<<10))
	if len(args) != 0 || decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF ||
		!filepath.IsAbs(input.File) || filepath.Base(input.File) != "tasks.md" || input.Task.TaskID == "" {
		return errors.New("an absolute tasks.md path and one approved task are required")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	result, _, err := applyChecklistFile(ctx, input.File, []hub.PendingTask{input.Task})
	if err != nil {
		result.Message = err.Error()
	}
	return json.NewEncoder(out).Encode(result)
}

func applyChecklistFile(ctx context.Context, file string, pending []hub.PendingTask) (checklistFileResult, *hub.PlanSource, error) {
	origin, err := checkPendingSource(ctx, file, pending)
	if err != nil {
		return checklistFileResult{}, nil, err
	}
	plan, err := openspecfile.PreviewWriteback(file, pending)
	var changed int
	if err == nil {
		changed, err = plan.Apply()
	}
	if err != nil {
		var conflict *openspecfile.Conflict
		if errors.As(err, &conflict) {
			return checklistFileResult{Conflict: conflict}, origin, err
		}
		return checklistFileResult{}, origin, err
	}
	return checklistFileResult{Written: changed, SHA256: plan.AfterSHA256}, origin, nil
}
