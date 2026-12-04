// SPDX-License-Identifier: GPL-3.0-only
package storage

import "encoding/json"

func SQLiteMemoryBodyBinding(ref MemoryRef) ([]byte, error) {
	return json.Marshal([]any{"memory-body/v1", ref.Scope, ref.TaskID, ref.Owner, ref.Key, ref.Version})
}

func SQLiteMemoryConflictBinding(id, machine, logicalPath string, base, observed int, digest string) ([]byte, error) {
	return json.Marshal([]any{"memory-conflict/v1", id, machine, logicalPath, base, observed, digest})
}
