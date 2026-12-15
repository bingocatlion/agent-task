// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import "testing"

func TestMySQLMigrationPortableValues(t *testing.T) {
	for _, tc := range []struct {
		name     string
		value    string
		shape    byte
		required bool
		want     bool
	}{
		{"legitimate UTF-8", `{"field":"旧𠮷�"}`, '{', true, true},
		{"literal backslash", `{"field":"\\u0000"}`, '{', true, true},
		{"real surrogate pair", `{"field":"\uD842\udfb7"}`, '{', true, true},
		{"escaped NUL as object key", `{"\u0000":"text"}`, '{', true, false},
		{"unpaired leading surrogate", `{"field":"\uD842"}`, '{', true, false},
		{"unpaired trailing surrogate", `{"field":"\uDFB7"}`, '{', true, false},
		{"invalid UTF-8", "{\"field\":\"\xff\"}", '{', true, false},
		{"wrong JSON shape", `[]`, '{', true, false},
		{"optional SQL null", "", '[', false, true},
		{"optional JSON null", `null`, '[', false, true},
		{"required JSON null", `null`, '{', true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkMySQLMigrationJSON("fixture", []byte(tc.value), tc.shape, tc.required)
			if (err == nil) != tc.want {
				t.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
	for _, value := range []string{"fixture\x00", "fixture\xff"} {
		if checkMySQLMigrationText("fixture", value) == nil {
			t.Fatal("invalid text passed PostgreSQL source preflight")
		}
	}
}
