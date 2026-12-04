// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

const taskOrderFamily = "task-order"
const taskOrderPageSize = 128

func taskOrderKey(project string, cursor int64) string {
	return taskOrderFamily + "/" + project + "/" + strconv.FormatInt(cursor, 10)
}

func taskOrderPageKey(root string, index int) string {
	return root + "/" + strconv.Itoa(index/taskOrderPageSize)
}

func (tx *runtimeMutation) writeTaskOrderEvent(project runtimeProject, moves []storage.TaskQueuePosition) error {
	root := taskOrderKey(project.ID, project.Cursor)
	if err := tx.put(root, len(moves)); err != nil {
		return err
	}
	for start := 0; start < len(moves); start += taskOrderPageSize {
		if err := tx.put(taskOrderPageKey(root, start), moves[start:min(start+taskOrderPageSize, len(moves))]); err != nil {
			return err
		}
	}
	return nil
}

// replayTaskOrderEvent is shared by index rebuild and cross-engine projection.
func replayTaskOrderEvent(ctx context.Context, project string, event storage.RuntimeProjectEvent, positions []taskPosition,
	get func(context.Context, string) ([]byte, bool, error)) error {
	root := taskOrderKey(project, event.Cursor)
	body, found, err := get(ctx, root)
	if err != nil {
		return err
	}
	var count int
	if !found || json.Unmarshal(body, &count) != nil || count < 2 || count > len(positions) {
		return ErrNodeIntegrity
	}
	moves := make([]storage.TaskQueuePosition, 0, count)
	for start := 0; start < count; start += taskOrderPageSize {
		body, found, err = get(ctx, taskOrderPageKey(root, start))
		if err != nil {
			return err
		}
		var page []storage.TaskQueuePosition
		if !found || json.Unmarshal(body, &page) != nil || len(page) != min(taskOrderPageSize, count-start) {
			return ErrNodeIntegrity
		}
		moves = append(moves, page...)
	}
	return applyTaskOrderMoves(positions, moves, event.TaskID)
}

// applyTaskOrderMoves checks that the patch permutes the original tasks over exactly the affected slots.
func applyTaskOrderMoves(positions []taskPosition, moves []storage.TaskQueuePosition, target string) error {
	prior := make(map[string]bool, len(moves))
	previous := int64(-1)
	for _, move := range moves {
		if move.Position <= previous || move.Position >= int64(len(positions)) || !storage.ValidRuntimeIdentifier(move.ID) {
			return ErrNodeIntegrity
		}
		id := positions[move.Position].TaskID
		if id == move.ID || prior[id] {
			return ErrNodeIntegrity
		}
		previous, prior[id] = move.Position, true
	}
	if !prior[target] {
		return ErrNodeIntegrity
	}
	for _, move := range moves {
		if !prior[move.ID] {
			return ErrNodeIntegrity
		}
		delete(prior, move.ID)
	}
	for _, move := range moves {
		positions[move.Position].TaskID = move.ID
	}
	return nil
}
