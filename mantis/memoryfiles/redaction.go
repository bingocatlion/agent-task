// SPDX-License-Identifier: GPL-3.0-only
package memoryfiles

import "regexp"

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:bearer\s+|(?:api[_ -]?key|password|secret|access[_ -]?token)\s*[:=]\s*)[^\s,"';]{8,}`),
	regexp.MustCompile(`\b(?:mt_|claim_|enroll_|recovery_)[a-fA-F0-9]{48,}\b`),
	regexp.MustCompile(`(?s)-----BEGIN [^-\n]*PRIVATE KEY-----.*?-----END [^-\n]*PRIVATE KEY-----`),
}

// RedactSecrets returns the stored representation of a workspace memory body.
func RedactSecrets(body string) string {
	for _, pattern := range secretPatterns {
		body = pattern.ReplaceAllString(body, "[REDACTED]")
	}
	return body
}
