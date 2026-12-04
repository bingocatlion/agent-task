// Package openspecfile reads and rewrites only Markdown checklist markers.
package openspecfile

import "mantis.local/mantis/openspecfile/codec"

// Item preserves the checked position and original task payload.
type Item = codec.Item

// Parse recognizes OpenSpec checkboxes and their original byte positions.
func Parse(data []byte, sequential bool) ([]Item, error) {
	return codec.Parse(data, sequential)
}

func digest(text string) string {
	return codec.Digest(text)
}
