// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryCatalogQuery struct {
	Project      string     `json:"project"`
	Scope        string     `json:"scope,omitempty"`
	TaskID       string     `json:"task_id,omitempty"`
	KeyPrefix    string     `json:"key_prefix,omitempty"`
	UpdatedAfter *time.Time `json:"updated_after,omitempty"`
	Limit        int        `json:"limit,omitempty"`
	Cursor       string     `json:"cursor,omitempty"`
}

type MemoryListItem struct {
	MemoryRef
	Author  string    `json:"author"`
	Created time.Time `json:"created_at"`
	Preview string    `json:"preview"`
	Size    int       `json:"size"`
}

type MemoryPage struct {
	Items      []MemoryListItem `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type MemoryExportInput struct {
	MemoryCatalogQuery
	Format       string `json:"format,omitempty"`
	IncludeFiles bool   `json:"include_files,omitempty"`
}

type MemoryExport struct {
	Format     string `json:"format"`
	Content    string `json:"content"`
	Count      int    `json:"count"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type memoryAnchor = storage.MemoryCatalogAnchor

type memoryCursor struct {
	Binding string
	Anchor  memoryAnchor
}

type memoryCatalog struct {
	MemoryCatalogQuery
	binding      string
	start        memoryAnchor
	hasStart     bool
	includeFiles bool
	fullBody     bool
}

func prepareMemoryCatalog(actor Actor, query MemoryCatalogQuery, contents string, includeFiles bool, namespace string) (memoryCatalog, error) {
	out := memoryCatalog{MemoryCatalogQuery: query, includeFiles: includeFiles || query.Scope == "file", fullBody: contents != "list"}
	if err := projectAccess(actor, query.Project); err != nil {
		return out, err
	}
	if out.includeFiles && !actor.Owner {
		return out, fault("FORBIDDEN", "Backup access requires the Owner.")
	}
	switch query.Scope {
	case "", "project", "task", "agent", "file":
	default:
		return out, fault("VALIDATION", "Unknown memory scope.")
	}
	if (query.TaskID != "" && (!validID(query.TaskID) || (query.Scope != "" && query.Scope != "task"))) ||
		(query.KeyPrefix != "" && !validMemoryKey(strings.TrimSuffix(query.KeyPrefix, "/"))) ||
		query.Limit < 0 || query.Limit > 100 {
		return out, fault("VALIDATION", "Invalid task, key prefix, or page size.")
	}
	if out.Limit == 0 {
		out.Limit = 20
	}
	fields := []any{query.Project, query.Scope, query.TaskID, query.KeyPrefix, query.UpdatedAfter,
		actor.ID, actor.Scope, actor.Owner, actor.Reviewer, contents, out.includeFiles}
	if namespace != "" {
		fields = append(fields, namespace)
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return out, err
	}
	out.binding = hash(string(payload))
	if query.Cursor == "" {
		return out, nil
	}
	if len(query.Cursor) > 4096 {
		return out, fault("VALIDATION", "Invalid memory cursor.")
	}
	raw, err := base64.RawURLEncoding.DecodeString(query.Cursor)
	var prior memoryCursor
	if err != nil || json.Unmarshal(raw, &prior) != nil || prior.Binding != out.binding || !validMemoryKey(prior.Anchor.Key) {
		return out, fault("VALIDATION", "The memory cursor does not match this query and identity.")
	}
	out.hasStart, out.start = true, prior.Anchor
	return out, nil
}

func (c memoryCatalog) seekAfter(anchor memoryAnchor) (string, error) {
	raw, err := json.Marshal(memoryCursor{Binding: c.binding, Anchor: anchor})
	return base64.RawURLEncoding.EncodeToString(raw), err
}

func memoryListItem(row storage.RuntimeMemoryRecord, fullBody bool) MemoryListItem {
	item := MemoryListItem{MemoryRef: row.MemoryRef, Author: row.Author, Created: row.Created, Preview: row.Body, Size: len(row.Body)}
	if !fullBody {
		const maxPreviewRunes = 200
		count := 0
		for offset := range row.Body {
			if count == maxPreviewRunes {
				item.Preview = row.Body[:offset]
				break
			}
			count++
		}
	}
	return item
}

type memoryCatalogVisitor func(MemoryListItem) (bool, error)
type memoryCatalogWalk func(context.Context, Actor, memoryCatalog, memoryCatalogVisitor) error

// visitMemoryPage shares pagination and the export byte boundary across stores.
func visitMemoryPage(ctx context.Context, actor Actor, c memoryCatalog, walk memoryCatalogWalk, consume memoryCatalogVisitor) (string, error) {
	var last memoryAnchor
	var count int
	var more bool
	err := walk(ctx, actor, c, func(item MemoryListItem) (bool, error) {
		if count == c.Limit {
			more = true
			return false, nil
		}
		accepted, err := consume(item)
		if err != nil {
			return false, err
		}
		if !accepted {
			if count == 0 {
				return false, fault("VALIDATION", "Memory exceeds the export page size.")
			}
			more = true
			return false, nil
		}
		count++
		last = memoryAnchor{Time: item.Created.UnixMilli(), Task: item.TaskID, Scope: item.Scope, Owner: item.Owner, Key: item.Key}
		return true, nil
	})
	if err != nil || !more {
		return "", err
	}
	return c.seekAfter(last)
}

func (s *Store) walkMemoryCatalog(ctx context.Context, actor Actor, c memoryCatalog, visit memoryCatalogVisitor) error {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	_, err := inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (struct{}, error) {
		var out struct{}
		if err := s.authorizeReadProjectTx(ctx, tx, actor, c.Project); err != nil {
			return out, err
		}
		p, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return out, err
		}
		filter := storage.MemoryCatalogFilter{Scope: c.Scope, TaskID: c.TaskID, KeyPrefix: c.KeyPrefix,
			UpdatedAfter: c.UpdatedAfter, IncludeFiles: c.includeFiles, Limit: c.Limit}
		if c.hasStart {
			filter.After = &c.start
		}
		identity := storage.RuntimeActor{ID: actor.ID, Owner: actor.Owner}
		return out, sqlite.VisitMemoryCatalog(ctx, tx, c.Project, identity, filter, p.openMemoryBody,
			func(row storage.RuntimeMemoryRecord) (bool, error) {
				return visit(memoryListItem(row, c.fullBody))
			})
	})
	return err
}

func (s *Store) ListMemory(ctx context.Context, actor Actor, query MemoryCatalogQuery) (MemoryPage, error) {
	return listMemoryPage(ctx, actor, query, "", s.walkMemoryCatalog)
}

func listMemoryPage(ctx context.Context, actor Actor, query MemoryCatalogQuery, namespace string, walk memoryCatalogWalk) (MemoryPage, error) {
	c, err := prepareMemoryCatalog(actor, query, "list", false, namespace)
	if err != nil {
		return MemoryPage{}, err
	}
	page := MemoryPage{Items: []MemoryListItem{}}
	page.NextCursor, err = visitMemoryPage(ctx, actor, c, walk, func(item MemoryListItem) (bool, error) {
		page.Items = append(page.Items, item)
		return true, nil
	})
	if err != nil {
		return MemoryPage{}, err
	}
	return page, nil
}

func (s *Store) ExportMemory(ctx context.Context, actor Actor, in MemoryExportInput) (MemoryExport, error) {
	return exportMemoryPage(ctx, actor, in, "", s.walkMemoryCatalog)
}

func exportMemoryPage(ctx context.Context, actor Actor, in MemoryExportInput, namespace string, walk memoryCatalogWalk) (MemoryExport, error) {
	if in.Format == "" {
		in.Format = "jsonl"
	}
	if in.Format != "jsonl" && in.Format != "markdown" {
		return MemoryExport{}, fault("VALIDATION", "Choose jsonl or markdown.")
	}
	c, err := prepareMemoryCatalog(actor, in.MemoryCatalogQuery, in.Format, in.IncludeFiles, namespace)
	if err != nil {
		return MemoryExport{}, err
	}
	const maxExportPageBytes = 2 << 20
	var content bytes.Buffer
	out := MemoryExport{Format: in.Format}
	out.NextCursor, err = visitMemoryPage(ctx, actor, c, walk, func(item MemoryListItem) (bool, error) {
		entry, err := formatMemoryExport(item, in.Format)
		if err != nil || len(entry) > maxExportPageBytes-content.Len() {
			return false, err
		}
		content.Write(entry)
		out.Count++
		return true, nil
	})
	if err != nil {
		return MemoryExport{}, err
	}
	out.Content = content.String()
	return out, nil
}

func formatMemoryExport(item MemoryListItem, format string) ([]byte, error) {
	if format == "markdown" {
		return fmt.Appendf(nil, "## %s\n\n%s · version %d · %s\n\n%s\n\n",
			item.Key, item.Scope, item.Version, item.Created.Format(time.RFC3339), item.Preview), nil
	}
	out := newMemory(item.MemoryRef)
	out.Author, out.Created, out.Version, out.Body = item.Author, item.Created, item.Version, item.Preview
	row, err := json.Marshal(out)
	return append(row, '\n'), err
}
