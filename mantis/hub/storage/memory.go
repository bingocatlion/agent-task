// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"path"
	"strings"
	"time"
)

// MemoryRef identifies a logical memory or a specific revision inside a project.
type MemoryRef struct {
	Project string `json:"project"`
	Scope   string `json:"scope,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
	Key     string `json:"key"`
	Owner   string `json:"owner,omitempty"`
	Version int    `json:"version,omitempty"`
}

type MemoryDeletion struct {
	MemoryRef
	ThroughVersion int       `json:"deleted_through_version"`
	DeletedAt      time.Time `json:"deleted_at"`
}

type RuntimeMemoryRecord struct {
	MemoryRef
	Body, Author string
	Created      time.Time
}

// MemoryCatalogAnchor is the last accepted revision in a catalog page.
type MemoryCatalogAnchor struct {
	Time        int64
	Task, Scope string
	Owner, Key  string
}

type MemoryCatalogFilter struct {
	Scope, TaskID, Key, KeyPrefix string
	UpdatedAfter                  *time.Time
	After                         *MemoryCatalogAnchor
	Limit                         int
	IncludeFiles                  bool
	SearchText                    string
}

type RuntimeMemoryWrite struct {
	MemoryRef
	Body            string
	ExpectedVersion *int
	ClaimToken      string `json:"-"`
	RequestID       string
}

type RuntimeMemoryDelete struct {
	MemoryRef
	ExpectedVersion        int
	LeaseGeneration        int64
	RequestID, InputSHA256 string
	ClaimToken             string `json:"-"`
}

type RuntimeMemories interface {
	PutRuntimeMemory(context.Context, ProjectKey, string, RuntimeMemoryWrite) (RuntimeMemoryRecord, error)
	ReadRuntimeMemory(context.Context, ProjectKey, string, MemoryRef) (RuntimeMemoryRecord, error)
	ListRuntimeMemoryHistory(context.Context, ProjectKey, string, MemoryRef, string) ([]RuntimeMemoryRecord, error)
	DeleteRuntimeMemory(context.Context, ProjectKey, string, RuntimeMemoryDelete) (MemoryDeletion, error)
}

// RuntimeMemoryReader reads visible authoritative revisions, with optional indexed candidates.
type RuntimeMemoryReader interface {
	WalkRuntimeMemoryCatalog(context.Context, ProjectKey, string, MemoryCatalogFilter, func(RuntimeMemoryRecord) (bool, error)) error
}

// RuntimeMemorySearchIndex owns maintenance of a rebuildable search projection.
type RuntimeMemorySearchIndex interface {
	RebuildRuntimeMemorySearch(context.Context, ProjectKey, string) (MemorySearchIndexReport, error)
}

// RuntimeMemoryCatalog provides both authorized memory queries and index maintenance.
type RuntimeMemoryCatalog interface {
	RuntimeMemoryReader
	RuntimeMemorySearchIndex
}

// ValidMemoryKey accepts normalized relative keys, including nested key paths.
func ValidMemoryKey(key string) bool {
	if key == "" || len(key) > 512 || strings.ContainsAny(key, "\\\x00\r\n:") || path.IsAbs(key) || path.Clean(key) != key {
		return false
	}
	for _, part := range strings.Split(key, "/") {
		if part == ".." || part == "." || part == "" {
			return false
		}
	}
	return true
}

type MemorySearchIndexReport struct {
	Project    string `json:"project"`
	Generation int64  `json:"generation"`
	Indexed    int    `json:"indexed"`
}
