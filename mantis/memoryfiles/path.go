// SPDX-License-Identifier: GPL-3.0-only
package memoryfiles

import (
	"path"
	"strings"
)

// Allowed classifies a canonical repository-relative backup path shared by
// local workspace clients and the Hub's file backup API.
func Allowed(relative string) bool {
	if relative == "" || relative == "." || path.IsAbs(relative) || path.Clean(relative) != relative ||
		strings.HasPrefix(relative, "../") || relative == ".." || strings.ContainsAny(relative, "\\\x00\r\n:") {
		return false
	}
	base := path.Base(relative)
	switch base {
	case "AGENTS.md", "CLAUDE.md", "CLAUDE.local.md":
		return true
	}
	parts := strings.Split(relative, "/")
	for i, item := range parts[:len(parts)-1] {
		if item == ".cursor" && i+2 < len(parts) && parts[i+1] == "rules" && strings.HasSuffix(base, ".mdc") {
			return true
		}
		if item == "memory" && strings.HasSuffix(base, ".md") {
			return true
		}
	}
	return false
}
