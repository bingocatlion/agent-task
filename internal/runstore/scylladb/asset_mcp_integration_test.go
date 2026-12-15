// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

func TestScyllaExecutionAssetMCPBatchAndPackageScope(t *testing.T) {
	ctx, first, peer := testScyllaAssetPackages(t)
	server := domain.MCPServerDefinition{ID: "Fixture-MCP", Name: "MCP fixture", Scope: "project", ProjectID: "scope-one",
		Transport: "stdio", Command: "node", Environment: map[string]string{"FIXTURE_TOKEN": "disposable-synthetic-token", "MODE": "fixture"}}
	if _, err := first.SaveMCPServers(assetstore.MCPServerChange{Definition: server}); err != nil {
		t.Fatal(err)
	}
	contents := bytes.Repeat([]byte{3, 255, 0, 1}, packageAssetChunkBytes/4+9)
	upload := []assetstore.FileInput{{Path: "package/data.bin", Content: contents, Mode: 0o600},
		{Path: "start.js", Content: []byte("// fixture"), Mode: 0o755}}
	initial, found := peer.MCPServer("fixture-mcp")
	if !found || initial.ID != server.ID {
		t.Fatal("failed to read MCP with canonical case-insensitive ID")
	}
	if err := peer.PutMCPFilesForSnapshot(initial, upload); err != nil {
		t.Fatal(err)
	}
	previous, _ := peer.MCPServer(server.ID)
	withFiles := readScyllaPackageAssetRefs(t, ctx, first, mcpAssetKey(server.ID), mcpPackageLimits)
	if len(withFiles) != 2 || len(previous.FileRefs) != 2 {
		t.Fatal("MCP package did not expose its metadata")
	}

	edited := domain.PublicMCPServer(previous)
	edited.ID, edited.Name = "fixture-MCP", "Edited MCP"
	second := domain.MCPServerDefinition{ID: "http-batch-second", Name: "HTTP fixture", Scope: "project", ProjectID: "scope-one",
		Transport: "http", URL: "https://mcp.fixture.invalid/"}
	saved, err := first.SaveMCPServers(
		assetstore.MCPServerChange{Definition: edited, Previous: previous},
		assetstore.MCPServerChange{Definition: second},
	)
	if err != nil || len(saved) != 2 || saved[0].ID != server.ID ||
		saved[0].Environment["FIXTURE_TOKEN"] != server.Environment["FIXTURE_TOKEN"] || saved[1].ID != second.ID {
		t.Fatalf("mixed update/create did not preserve same-scope masked values: %v", err)
	}
	if _, found := peer.MCPServer(second.ID); !found {
		t.Fatal("successful MCP batch did not publish its created definition")
	}
	if current := readScyllaPackageAssetRefs(t, ctx, peer, mcpAssetKey(server.ID), mcpPackageLimits); !slices.Equal(current, withFiles) {
		t.Fatal("definition batch rewrote a package body or its metadata")
	}
	if _, err := peer.MCPFileContentsForSnapshot(previous); !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("old authorized package carried stale metadata through an edit: %v", err)
	}

	failedFirst := saved[0]
	failedFirst.Name = "must not be published"
	badCreate := second
	badCreate.ID, badCreate.URL = "invalid-batch-create", "bad URL"
	if _, err := peer.SaveMCPServers(assetstore.MCPServerChange{Definition: failedFirst, Previous: saved[0]},
		assetstore.MCPServerChange{Definition: badCreate}); err == nil {
		t.Fatal("invalid second definition was accepted in a mixed batch")
	}
	intact, _ := first.MCPServer(server.ID)
	if intact.Name != saved[0].Name || !intact.UpdatedAt.Equal(saved[0].UpdatedAt) {
		t.Fatal("failed batch had a visible partial update")
	}
	if _, found := first.MCPServer(badCreate.ID); found {
		t.Fatal("failed batch published its invalid new row")
	}
	duplicate := second
	duplicate.ID = "HTTP-BATCH-SECOND"
	if _, err := first.SaveMCPServers(assetstore.MCPServerChange{Definition: second},
		assetstore.MCPServerChange{Definition: duplicate}); !errors.Is(err, assetstore.ErrMCPImportDuplicateID) {
		t.Fatalf("case-folded duplicate MCP ID was not detected: %v", err)
	}

	moved := domain.PublicMCPServer(intact)
	moved.Scope, moved.ProjectID, moved.OwnerUserID = "personal", "", 7
	private, err := peer.SaveMCPServers(assetstore.MCPServerChange{Definition: moved, Previous: intact})
	if err != nil || len(private) != 1 || private[0].OwnerUserID != 7 {
		t.Fatalf("valid MCP project-to-personal transfer did not commit: %v", err)
	}
	if _, exists := private[0].Environment["FIXTURE_TOKEN"]; exists || private[0].Environment["MODE"] != "fixture" {
		t.Fatal("masked credential was restored across the authorization scope change")
	}
	if _, found := first.MCPFileContentForSnapshot(intact, "package/data.bin"); found {
		t.Fatal("old project retained access to an MCP file after transfer")
	}
	if err := first.PutMCPFilesForSnapshot(intact, upload); !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("old project was allowed to replace MCP files after transfer: %v", err)
	}
	if err := first.DeleteMCPFileForSnapshot(intact, "start.js"); !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("old project was allowed to delete MCP files after transfer: %v", err)
	}
	loaded, err := first.MCPFileContentsForSnapshot(private[0])
	if err != nil || !bytes.Equal(loaded["package/data.bin"], contents) || string(loaded["start.js"]) != "// fixture" {
		t.Fatalf("current MCP scope could not recover its original file package: %v", err)
	}
	if err := first.DeleteMCPFileForSnapshot(private[0], "start.js"); err != nil {
		t.Fatal(err)
	}
	remaining := readScyllaPackageAssetRefs(t, ctx, peer, mcpAssetKey(server.ID), mcpPackageLimits)
	if len(remaining) != 1 || remaining[0] != withFiles[0] {
		t.Fatal("deleting one file changed the unaffected body or metadata")
	}
}
