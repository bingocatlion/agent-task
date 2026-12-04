// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoSealedArchive_RequiresTheMatchingSourceAndEpoch(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(map[string][]any, mongoCutoverSealDocument)
	}{
		{name: "complete seal"},
		{name: "missing seal", edit: func(rows map[string][]any, _ mongoCutoverSealDocument) {
			delete(rows, tenantCutoverSealCollection)
		}},
		{name: "different source", edit: func(rows map[string][]any, row mongoCutoverSealDocument) {
			row.Source.SourceID = strings.Repeat("f", 32)
			rows[tenantCutoverSealCollection][0] = row
		}},
		{name: "different epoch", edit: func(rows map[string][]any, row mongoCutoverSealDocument) {
			row.SealedEpoch++
			row.Source.Epoch++
			rows[tenantCutoverSealCollection][0] = row
		}},
		{name: "thawable lanes", edit: func(rows map[string][]any, row mongoCutoverSealDocument) {
			rows[tenantWriteCollection] = mongoWriteLanesFixture(row.Tenant, tenantWriteFrozen, 2, row.Operation)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			source, operation := strings.Repeat("a", 32), "move"
			row := mongoCutoverSealDocument{ID: mongoFreezeOriginID{Tenant: tenant}, MongoCutoverSeal: storage.MongoCutoverSeal{
				MongoCutoverTarget: storage.MongoCutoverTarget{Tenant: tenant, TargetID: "destination", Operation: operation,
					ManifestSHA256: strings.Repeat("b", 64), Source: storage.MongoCutoverSource{SourceID: source,
						TenantSHA256: strings.Repeat("c", 64), CatalogVersion: 28, Epoch: 2}},
				SealedEpoch: 3, SealedAt: time.Unix(1700000200, 0).UTC()}}
			rows[tenantFreezeOriginCollection] = []any{mongoFreezeOrigin{ID: row.ID, SourceID: source, Operation: operation, Epoch: 2}}
			rows[tenantWriteCollection] = mongoWriteLanesFixture(tenant, tenantWriteSealed, 3, operation)
			rows[tenantCutoverSealCollection] = []any{row}
			if test.edit != nil {
				test.edit(rows, row)
			}
			data := encodeRuntimeArchive(t, rows)
			// when
			archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
			// then
			if test.edit != nil {
				if err == nil || !strings.Contains(err.Error(), "seal") || archive.Seal != nil {
					t.Fatalf("inconsistent seal survived inspection: %v", err)
				}
				return
			}
			if err != nil || archive.Seal == nil || *archive.Seal != row.MongoCutoverSeal || archive.WriteFreeze.Phase != tenantWriteSealed {
				t.Fatalf("valid sealed archive lost the original receipt: %v", err)
			}
		})
	}
}
