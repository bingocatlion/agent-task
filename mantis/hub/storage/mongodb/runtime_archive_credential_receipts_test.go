// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchive_RejectsMalformedCredentialReceipts(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*taskResultReceipt)
	}{
		{"ordinary principal", func(r *taskResultReceipt) { r.ID.Principal = "builder" }},
		{"truncated ciphertext", func(r *taskResultReceipt) {
			r.ID.Kind, r.Body = storage.CredentialIssuanceKind, []byte("invalid")
		}},
		{"receipt for another project", func(r *taskResultReceipt) {
			r.Body = bytes.Replace(r.Body, []byte(`"Project":"build"`), []byte(`"Project":"foreign"`), 1)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			body, err := json.Marshal(storage.RuntimeCredentialMetadata{
				Actor: storage.RuntimeActor{ID: "builder", Project: "build"}, TokenID: "builder",
				Generation: 1, Expires: time.Unix(1700005000, 0).UTC(),
			})
			if err != nil {
				t.Fatal(err)
			}
			prior := taskResultReceipt{ID: receiptID{Scope: projectID{Tenant: tenant, Project: "build"},
				Principal: "@owner", Kind: storage.CredentialRenewalKind, Request: "renew"},
				Fingerprint: strings.Repeat("a", 64), Count: 1, Body: body}
			test.edit(&prior)
			rows[receiptCollection] = append(rows[receiptCollection], prior)
			data := encodeRuntimeArchive(t, rows)

			// when
			image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

			// then
			if err == nil || !strings.Contains(err.Error(), "archive credential") || image.Tenant != "" {
				t.Fatalf("malformed credential receipt survived projection: %q %v", image.Tenant, err)
			}
		})
	}
}
