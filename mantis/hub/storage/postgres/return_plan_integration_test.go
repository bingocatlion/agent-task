//go:build integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func newReturnTestContentKeys(t *testing.T) (runtimePlanKeys, returnContentKeys) {
	t.Helper()
	keyFile := filepath.Join(t.TempDir(), "content-keys.json")
	material := base64.StdEncoding.EncodeToString(make([]byte, 32))
	config := fmt.Sprintf(`{"active":"fixture","keys":{"fixture":%q}}`, material)
	if err := os.WriteFile(keyFile, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	ring, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	source := runtimePlanKeys{keyring: ring, project: "demo", scope: "return-content-fixture"}
	verified := returnContentKeys{ledger: cutoverTargetKeys{"demo": {"fixture": true}}, keys: ring, scope: source.scope}
	return source, verified
}

func TestProtectedReturnPlan_RejectsAuthenticContentWithWrongCoordinates(t *testing.T) {
	source, verified := newReturnTestContentKeys(t)
	seal := func(t *testing.T, body string, coordinates ...string) []byte {
		t.Helper()
		ciphertext, err := source.seal([]byte(body), coordinates...)
		if err != nil {
			t.Fatal(err)
		}
		return ciphertext
	}
	verifyError := func(t *testing.T, err error, message string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), message) {
			t.Fatalf("expected %q, got %v", message, err)
		}
	}

	t.Run("project is missing the envelope key registration", func(t *testing.T) {
		ciphertext := seal(t, `{"bundle":{"project":"demo","change":"fixture"}}`, "manifest", "fixture", "archive")
		_, err := verified.open("other", ciphertext, "manifest", "fixture", "archive")
		verifyError(t, err, "ledger does not cover")
	})
	t.Run("manifest belongs to a different project", func(t *testing.T) {
		ciphertext := seal(t, `{"bundle":{"project":"other","change":"fixture"}}`, "manifest", "fixture", "archive")
		_, _, err := openReturnPlanManifest(verified, "demo", "fixture", "archive", ciphertext)
		verifyError(t, err, "manifest does not match its stage")
	})
	t.Run("preview points to a different candidate", func(t *testing.T) {
		ciphertext := seal(t, `{"import_id":"other","manifest_sha256":"hash","expected_plan_version":1}`, "preview-view", "fixture", "archive")
		_, _, err := returnPreviewReceipt(verified, "demo", "fixture", "archive", "hash", 1, nil, ciphertext, nil)
		verifyError(t, err, "preview does not match its candidate")
	})
	t.Run("publication points to a different version", func(t *testing.T) {
		view := seal(t, `{"import_id":"archive","manifest_sha256":"hash","expected_plan_version":1}`, "preview-view", "fixture", "archive")
		result := seal(t, `{"ImportID":"archive","PlanVersion":3}`, "preview-result", "fixture", "archive")
		published := int64(2)
		_, _, err := returnPreviewReceipt(verified, "demo", "fixture", "archive", "hash", 1, &published, view, result)
		verifyError(t, err, "publication does not match its candidate")
	})
	t.Run("staged file content fails the declared file proof", func(t *testing.T) {
		body := seal(t, "changed", "file", "fixture", "archive", "tasks.md")
		manifest := seal(t, `{"bundle":{"project":"demo","change":"fixture"},"file_proofs":{"tasks.md":{"sha256":"original","size":7}}}`,
			"manifest", "fixture", "archive")
		_, err := returnStageFile(verified, protectedStageFileFixture{body: body, manifest: manifest})
		verifyError(t, err, "file does not match its manifest")
	})
}

type protectedStageFileFixture struct {
	pgx.Rows
	body, manifest []byte
}

func (r protectedStageFileFixture) Scan(columns ...any) error {
	for i, field := range []string{"demo", "fixture", "archive", "tasks.md"} {
		*columns[i].(*string) = field
	}
	*columns[4].(*[]byte) = r.body
	*columns[5].(*[]byte) = r.manifest
	return nil
}
