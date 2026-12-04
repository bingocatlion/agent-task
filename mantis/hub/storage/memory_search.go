// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"strings"
)

const maxMemorySearchTokens = 4096

// MemorySearchTrigrams returns protected candidate terms and whether the projection is complete.
// Callers still verify every search result against the original body.
func MemorySearchTrigrams(key []byte, body string) ([][]byte, bool) {
	tokens := [][]byte{}
	text := []rune(strings.ToLower(body))
	seen := make(map[[3]rune]struct{})
	for i := 0; i+2 < len(text); i++ {
		gram := [3]rune{text[i], text[i+1], text[i+2]}
		if _, exists := seen[gram]; exists {
			continue
		}
		if len(tokens) == maxMemorySearchTokens {
			return [][]byte{}, false
		}
		seen[gram] = struct{}{}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(string(gram[:])))
		tokens = append(tokens, mac.Sum(nil))
	}
	return tokens, true
}
