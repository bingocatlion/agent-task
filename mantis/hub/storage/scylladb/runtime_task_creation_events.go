// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const taskCreationEventBlockSize = 32
const taskCreationEventBlockFamily = "task-create-events"

func packedTaskRecord(key string, body []byte) bool {
	if strings.HasPrefix(key, taskCreationEventBlockFamily+"/") {
		return true
	}
	if !strings.HasPrefix(key, "receipt/create-task/") {
		return false
	}
	var receipt taskReceipt
	return json.Unmarshal(body, &receipt) == nil && receipt.Single != nil
}

func taskCreationEventBlock(cursor int64) int64 { return (cursor - 1) / taskCreationEventBlockSize }

func taskCreationEventBlockKey(project string, block int64) string {
	return taskCreationEventBlockFamily + "/" + project + "/" + strconv.FormatInt(block, 10)
}

func validTaskCreationEvents(project runtimeProject, block int64, rows []storage.RuntimeProjectEvent) bool {
	if project.TaskEventPagesFrom < 1 || len(rows) == 0 || len(rows) > taskCreationEventBlockSize {
		return false
	}
	var previous int64
	for _, row := range rows {
		if row.Cursor <= previous || row.Cursor < project.TaskEventPagesFrom || row.Cursor > project.Cursor ||
			taskCreationEventBlock(row.Cursor) != block || row.Kind != "task_created" || row.Status != "todo" ||
			!storage.ValidRuntimeIdentifier(row.TaskID) || row.Actor == "" || row.At.IsZero() {
			return false
		}
		previous = row.Cursor
	}
	return true
}

func (tx *runtimeMutation) putTaskCreationEvents(ctx context.Context, project *runtimeProject, events []storage.RuntimeProjectEvent) error {
	if project.TaskEventPagesFrom == 0 {
		project.TaskEventPagesFrom = events[0].Cursor
	}
	for len(events) > 0 {
		block := taskCreationEventBlock(events[0].Cursor)
		end := 1
		for end < len(events) && taskCreationEventBlock(events[end].Cursor) == block {
			end++
		}
		key := taskCreationEventBlockKey(project.ID, block)
		previous, found, err := record[[]storage.RuntimeProjectEvent](ctx, tx.snapshot, key)
		if err != nil {
			return err
		}
		if found && (!validTaskCreationEvents(*project, block, previous) || previous[len(previous)-1].Cursor >= events[0].Cursor) {
			return ErrNodeIntegrity
		}
		if err := tx.put(key, append(previous, events[:end]...)); err != nil {
			return err
		}
		events = events[end:]
	}
	return nil
}

// readProjectEvents reads legacy leaves and sparse creation blocks from one pinned root.
func readProjectEvents(ctx context.Context, snapshot Snapshot, project runtimeProject, after int64, count int) ([]storage.RuntimeProjectEvent, error) {
	items := make([]storage.RuntimeProjectEvent, count)
	blocks := make([]int64, 0, 1+count/taskCreationEventBlockSize)
	keys := make([]string, 0, count)
	for i := range items {
		cursor := after + int64(i) + 1
		if project.TaskEventPagesFrom == 0 || cursor < project.TaskEventPagesFrom {
			keys = append(keys, eventKey(project.ID, cursor))
			continue
		}
		block := taskCreationEventBlock(cursor)
		if len(blocks) == 0 || blocks[len(blocks)-1] != block {
			blocks = append(blocks, block)
			keys = append(keys, taskCreationEventBlockKey(project.ID, block))
		}
	}
	if err := snapshot.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	for _, block := range blocks {
		rows, found, err := record[[]storage.RuntimeProjectEvent](ctx, snapshot, taskCreationEventBlockKey(project.ID, block))
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if !validTaskCreationEvents(project, block, rows) {
			return nil, ErrNodeIntegrity
		}
		for _, row := range rows {
			if row.Cursor > after && row.Cursor <= after+int64(count) {
				items[row.Cursor-after-1] = row
			}
		}
	}
	// Other event kinds still have one leaf per event, including after creation blocks start.
	var fallback []string
	for i := range items {
		cursor := after + int64(i) + 1
		if items[i].Cursor == 0 && project.TaskEventPagesFrom > 0 && cursor >= project.TaskEventPagesFrom {
			fallback = append(fallback, eventKey(project.ID, cursor))
		}
	}
	if err := snapshot.prefetchKeys(ctx, fallback); err != nil {
		return nil, err
	}
	for i := range items {
		if items[i].Cursor != 0 {
			continue
		}
		cursor := after + int64(i) + 1
		row, found, err := record[storage.RuntimeProjectEvent](ctx, snapshot, eventKey(project.ID, cursor))
		if err != nil {
			return nil, err
		}
		if !found || row.Cursor != cursor {
			return nil, ErrNodeIntegrity
		}
		items[i] = row
	}
	return items, nil
}

// Expand the on-disk blocks before projecting the engine-independent archive.
func expandTaskCreationEventBlocks(ctx context.Context, records map[string][]byte, projects map[string]*archiveProject) error {
	for key, body := range records {
		coordinate, blockKey := strings.CutPrefix(key, taskCreationEventBlockFamily+"/")
		if !blockKey {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		project, blockText, _ := strings.Cut(coordinate, "/")
		block, err := strconv.ParseInt(blockText, 10, 64)
		if err != nil || block < 0 || projects[project] == nil || taskCreationEventBlockKey(project, block) != key {
			return ErrNodeIntegrity
		}
		rows, err := decodeArchiveValue[[]storage.RuntimeProjectEvent](body)
		if err != nil || !validTaskCreationEvents(projects[project].source, block, rows) {
			return ErrNodeIntegrity
		}
		for _, event := range rows {
			scalar := eventKey(project, event.Cursor)
			if _, exists := records[scalar]; exists {
				return ErrNodeIntegrity
			}
			raw, err := json.Marshal(event)
			if err != nil {
				return err
			}
			records[scalar] = raw
		}
		delete(records, key)
	}
	return nil
}
