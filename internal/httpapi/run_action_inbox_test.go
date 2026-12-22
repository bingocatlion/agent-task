// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"
)

func TestExecutionInboxCursorBindsProjectFilterAndIdentity(t *testing.T) {
	aead, err := runInboxCursorCipher("test-execution-inbox-cursor-secret")
	if err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 11, 2, 3, 4, 5, 6, time.UTC)
	id, err := scylladb.RunIDForDispatch("inbox-test", "cursor-test")
	if err != nil {
		t.Fatal(err)
	}
	address := id[strings.LastIndex(id, "-")+1:]
	// Native run IDs use base32 for the digest, so all hyphens belong to
	// the stable prefix.
	want := scylladb.RunActionInboxSeek{Month: 202611, AtKey: true, CreatedNS: created.UnixNano(), Address: address}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	scope := []byte(`["inbox-test","execution_approval","42"]`)
	next := base64.RawURLEncoding.EncodeToString(aead.Seal(nil, nil, data, scope))
	if got, ok := decodeRunInboxCursor(aead, next, scope); !ok || got != want {
		t.Fatalf("cursor round trip = %+v, %v", got, ok)
	}
	for _, other := range []string{
		`["inbox-other","execution_approval","42"]`,
		`["inbox-test","failed_run","42"]`,
		`["inbox-test","execution_approval","18"]`,
	} {
		if _, ok := decodeRunInboxCursor(aead, next, []byte(other)); ok {
			t.Fatalf("cursor accepted an unrelated scope %s", other)
		}
	}
	damaged, _ := base64.RawURLEncoding.DecodeString(next)
	damaged[len(damaged)-1] ^= 1
	if _, ok := decodeRunInboxCursor(aead, base64.RawURLEncoding.EncodeToString(damaged), scope); ok {
		t.Fatal("cursor accepted an altered index position")
	}
}

func TestExecutionInboxCursorRequiresConfiguredSigningSecret(t *testing.T) {
	for _, secret := range []string{"", " 	"} {
		if aead, err := runInboxCursorCipher(secret); err == nil || aead != nil {
			t.Fatal("blank session signing secret enabled inbox cursors")
		}
	}
}
