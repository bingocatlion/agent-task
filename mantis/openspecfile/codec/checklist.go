// Package codec parses byte-preserving OpenSpec checklists.
package codec

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

var checkbox = regexp.MustCompile(`^[ \t]*[-+*][ \t]+\[([ xX])\][ \t]+(.+)`)
var numbered = regexp.MustCompile(`^(\d+(?:\.\d+)+)[ \t]+`)
var heading = regexp.MustCompile(`^ {0,3}#{1,6}[ \t]+(.*)`)
var fencePattern = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})(.*)$")

type Entry struct {
	Key          string   `json:"key"`
	Title        string   `json:"title"`
	Fingerprint  string   `json:"fingerprint"`
	Done         bool     `json:"done"`
	Priority     int      `json:"priority,omitempty"`
	Dependencies []string `json:"depends_on,omitempty"`
}

type Item struct {
	Entry  Entry
	Marker int
	Line   int
}

func Digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func Parse(data []byte, sequential bool) ([]Item, error) {
	var out []Item
	seen := map[string]bool{}
	offset := 0
	section, previous, fence := "", "", ""
	for lineNumber, line := range strings.Split(string(data), "\n") {
		start := offset
		offset += len(line) + 1
		if start == 0 && strings.HasPrefix(line, "\ufeff") {
			line = strings.TrimPrefix(line, "\ufeff")
			start += 3
		}
		if match := fencePattern.FindStringSubmatch(line); match != nil {
			if fence == "" {
				fence = match[1]
			} else if match[1][0] == fence[0] && len(match[1]) >= len(fence) && strings.TrimSpace(match[2]) == "" {
				fence = ""
			}
			continue
		}
		if fence != "" {
			continue
		}
		if match := heading.FindStringSubmatch(line); match != nil {
			section = strings.TrimSpace(match[1])
			previous = ""
			continue
		}
		match := checkbox.FindStringSubmatchIndex(line)
		if match == nil {
			continue
		}
		body := strings.TrimSpace(line[match[4]:match[5]])
		if body == "" {
			return nil, errors.New("empty checklist entry")
		}
		fingerprint := Digest(section + "\x00" + body)
		key := "task-" + fingerprint
		if explicit := numbered.FindStringSubmatch(body); explicit != nil {
			key = explicit[1]
		}
		if seen[key] {
			return nil, fmt.Errorf("duplicate checklist identity %s", key)
		}
		seen[key] = true
		e := Entry{Key: key, Title: body, Fingerprint: fingerprint, Done: line[match[2]] != ' '}
		if sequential && previous != "" {
			e.Dependencies = []string{previous}
		}
		out = append(out, Item{Entry: e, Marker: start + match[2], Line: lineNumber + 1})
		previous = key
	}
	if len(out) == 0 {
		return nil, errors.New("no OpenSpec checklist entries found")
	}
	return out, nil
}
