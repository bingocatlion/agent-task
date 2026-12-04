// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestSQLiteKnowledgeReadsUseCommittedSnapshotWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "knowledge.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	writer, reader := open(), open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=100"); err != nil {
		t.Fatal(err)
	}
	const project, body = "demo", "Committed project handoff notes"
	owner := Actor{ID: "owner", Owner: true}
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	doc := DocumentRef{DocumentScope: DocumentScope{Project: project}, Name: "handoff.md"}
	if _, err := writer.PutDocument(ctx, owner, DocumentInput{
		DocumentRef: doc, Content: base64.StdEncoding.EncodeToString([]byte(body)),
	}); err != nil {
		t.Fatal(err)
	}
	memory := MemoryRef{Project: project, Scope: "project", Key: "handoff"}
	if _, err := writer.PutMemory(ctx, owner, MemoryInput{
		MemoryQuery: MemoryQuery{Project: project, Scope: memory.Scope, Key: memory.Key}, Body: body,
	}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := reader.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	pending, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pending.Rollback() }()
	if _, err := pending.ExecContext(ctx, "UPDATE documents SET content_size=1 WHERE project=?", project); err != nil {
		t.Fatal(err)
	}
	if _, err := pending.ExecContext(ctx, "UPDATE memories SET body_size=1 WHERE project=?", project); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		read func(context.Context) (string, error)
		want string
	}{
		{"document", func(ctx context.Context) (string, error) {
			got, err := reader.GetDocument(ctx, actor, doc)
			return string(got.Content), err
		}, body},
		{"document catalog", func(ctx context.Context) (string, error) {
			items, err := reader.ListDocuments(ctx, actor, doc.DocumentScope)
			if err != nil || len(items) != 1 {
				return "", fmt.Errorf("expected one document, got %d: %v", len(items), err)
			}
			return fmt.Sprint(items[0].Size), nil
		}, fmt.Sprint(len(body))},
		{"memory", func(ctx context.Context) (string, error) {
			got, err := reader.GetMemory(ctx, actor, memory)
			return got.Body, err
		}, body},
		{"memory catalog", func(ctx context.Context) (string, error) {
			page, err := reader.ListMemory(ctx, actor, MemoryCatalogQuery{Project: project})
			if err != nil || len(page.Items) != 1 {
				return "", fmt.Errorf("expected one memory, got %d: %v", len(page.Items), err)
			}
			return page.Items[0].Preview, nil
		}, body},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			readCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			got, err := check.read(readCtx)
			if err != nil || got != check.want {
				t.Fatalf("committed snapshot returned %q, %v", got, err)
			}
		})
	}
}
