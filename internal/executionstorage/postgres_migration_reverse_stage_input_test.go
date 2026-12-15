// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPostgresReverseStageJSONNumbers(t *testing.T) {
	for _, tc := range []struct {
		value string
		exact bool
	}{
		{`{"ids":[-9223372036854775808,9007199254740993,18446744073709551615]}`, true},
		{`{"amount":[0.125,-0.5,3.75]}`, true},
		{`{"text":"18446744073709551616","zero":0,"empty":null,"active":false}`, true},
		{`{"id":18446744073709551616}`, false},
		{`{"id":-9223372036854775809}`, false},
		{`{"amount":[0.125,9007199254740993.5]}`, false},
		{`{"amount":0.1}`, false},
		{`{"amount":1e400}`, false},
	} {
		decoder := json.NewDecoder(strings.NewReader(tc.value))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			t.Fatal(err)
		}
		if actual := postgresReverseStageJSONNumbers(value); actual != tc.exact {
			t.Errorf("exact representation for %s = %v, want %v", tc.value, actual, tc.exact)
		}
	}
}
