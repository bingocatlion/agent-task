// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

func checkMySQLMigrationText(field, value string) error {
	if !utf8.ValidString(value) || strings.IndexByte(value, 0) >= 0 {
		return fmt.Errorf("%s contains text incompatible with PostgreSQL UTF-8", field)
	}
	return nil
}

// MySQL JSON numbers are native integers/doubles in PostgreSQL numeric range.
// Reject shape and Unicode incompatibilities without re-encoding the original.
// A future staging transaction still performs the target's actual jsonb cast.
func checkMySQLMigrationJSON(field string, raw []byte, shape byte, required bool) error {
	value := bytes.TrimSpace(raw)
	if !required && (len(value) == 0 || bytes.Equal(value, []byte("null"))) {
		return nil
	}
	if len(value) == 0 || value[0] != shape || !utf8.Valid(value) || !json.Valid(value) || !mysqlMigrationJSONUnicode(value) {
		return fmt.Errorf("%s contains JSON incompatible with PostgreSQL UTF-8 or its expected shape", field)
	}
	return nil
}

func mysqlMigrationJSONUnicode(value []byte) bool {
	// json.Valid ensures escapes are complete; unicode escapes can still
	// encode NUL or unpaired surrogates that PostgreSQL jsonb rejects.
	for i := 0; i < len(value); i++ {
		if value[i] != '\\' {
			continue
		}
		i++
		if value[i] != 'u' {
			continue
		}
		code, _ := strconv.ParseUint(string(value[i+1:i+5]), 16, 16)
		i += 4
		if code == 0 || code >= 0xdc00 && code <= 0xdfff {
			return false
		}
		if code >= 0xd800 && code <= 0xdbff {
			if i+6 >= len(value) || value[i+1] != '\\' || value[i+2] != 'u' {
				return false
			}
			trail, _ := strconv.ParseUint(string(value[i+3:i+7]), 16, 16)
			if trail < 0xdc00 || trail > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}
