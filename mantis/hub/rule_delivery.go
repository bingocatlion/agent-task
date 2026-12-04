// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/json"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type RuleDelivery = storage.RuleDelivery

var ruleGlobCharacters = regexp.MustCompile(`^[A-Za-z0-9._~/\[\]*?-]+$`)

func normalizeRuleDelivery(in *RuleDelivery, target, mergeMode string) (string, error) {
	in.Description = strings.TrimSpace(in.Description)
	if len(in.Description) > 256 || !utf8.ValidString(in.Description) || strings.ContainsAny(in.Description, "\r\n\x00") ||
		(mergeMode == "remove" && in.ApplyMode != "") {
		return "", fault("VALIDATION", "Use a single-line rule description, and omit delivery settings for removal.")
	}
	switch in.ApplyMode {
	case "", "always":
		if len(in.Globs) != 0 || (in.ApplyMode == "" && in.Description != "") {
			return "", fault("VALIDATION", "Path patterns require the globs apply mode.")
		}
	case "globs":
		if len(in.Globs) == 0 || len(in.Globs) > 32 {
			return "", fault("VALIDATION", "Supply one to 32 repository-relative glob patterns.")
		}
		for _, pattern := range in.Globs {
			if len(pattern) > 256 || pattern == "." || !fs.ValidPath(pattern) || !ruleGlobCharacters.MatchString(pattern) {
				return "", fault("VALIDATION", "Use repository-relative glob patterns without traversal or commas.")
			}
			if _, err := path.Match(pattern, ""); err != nil {
				return "", fault("VALIDATION", "A rule glob is not valid.")
			}
		}
		in.Globs = slices.Clone(in.Globs)
		slices.Sort(in.Globs)
		in.Globs = slices.Compact(in.Globs)
	case "manual", "intelligent":
		if target != "cursor" || len(in.Globs) != 0 || (in.ApplyMode == "intelligent") != (in.Description != "") {
			return "", fault("VALIDATION", "Manual and intelligent rules require the Cursor target. Only intelligent mode uses a description.")
		}
	default:
		return "", fault("VALIDATION", "Use always, globs, intelligent, or manual for rule delivery.")
	}
	raw, err := json.Marshal(in)
	return string(raw), err
}

type RuleOutputFile struct {
	Filename string `json:"filename"`
	Content  string `json:"content"`
	Digest   string `json:"digest"`
}

// RuleFilesDigest hashes every filename and its content digest in path order.
func RuleFilesDigest(files []RuleOutputFile) string {
	ordered := slices.Clone(files)
	slices.SortFunc(ordered, func(a, b RuleOutputFile) int { return strings.Compare(a.Filename, b.Filename) })
	var manifest strings.Builder
	for _, file := range ordered {
		manifest.WriteString(file.Filename)
		manifest.WriteByte(0)
		manifest.WriteString(file.Digest)
		manifest.WriteByte(0)
	}
	return hash(manifest.String())
}

func nativeRuleFilename(target, logicalPath string, delivery RuleDelivery) (string, bool) {
	identity := logicalPath + "\x00" + delivery.ApplyMode + "\x00" + strings.Join(delivery.Globs, ",") + "\x00" + delivery.Description
	switch {
	case target == "claude" && delivery.ApplyMode == "globs":
		return ".claude/rules/mantis-" + hash(identity) + ".md", true
	case target == "cursor" && delivery.ApplyMode != "":
		return ".cursor/rules/mantis-" + hash(identity) + ".mdc", true
	default:
		return "", false
	}
}

func nativeRuleFrontMatter(target string, delivery RuleDelivery) string {
	var out strings.Builder
	out.WriteString("---\n")
	if target == "claude" {
		out.WriteString("paths:\n")
		for _, pattern := range delivery.Globs {
			out.WriteString("  - " + strconv.Quote(pattern) + "\n")
		}
	} else {
		if delivery.ApplyMode == "intelligent" {
			out.WriteString("description: " + strconv.Quote(delivery.Description) + "\n")
		}
		if len(delivery.Globs) != 0 {
			out.WriteString("globs: " + strconv.Quote(strings.Join(delivery.Globs, ", ")) + "\n")
		}
		out.WriteString("alwaysApply: " + strconv.FormatBool(delivery.ApplyMode == "always") + "\n")
	}
	out.WriteString("---\n\n")
	return out.String()
}

func deliveryHint(delivery RuleDelivery) string {
	switch delivery.ApplyMode {
	case "globs":
		return "Apply only to paths matching: " + strings.Join(delivery.Globs, ", ") + ".\n\n"
	case "intelligent":
		return "Apply when relevant: " + delivery.Description + ".\n\n"
	case "manual":
		return "Apply only when explicitly requested.\n\n"
	default:
		return ""
	}
}
