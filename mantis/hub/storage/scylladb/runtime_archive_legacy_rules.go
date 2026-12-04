// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func projectArchiveLegacyRules(ctx context.Context, out *storage.RuntimeArchive, records map[string][]byte) error {
	if len(records) == 0 {
		return nil
	}
	heads := make(map[string]int)
	series := make(map[string][]runtimeLegacyRule)
	bindings := make(map[string][]storage.RuleBinding)
	for key, body := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		switch family {
		case legacyRuleHeadFamily:
			head, err := decodeArchiveValue[int](body)
			if err != nil || !storage.ValidRuntimeIdentifier(coordinate) || head < 1 {
				return ErrNodeIntegrity
			}
			heads[coordinate] = head
		case legacyRuleVersionFamily:
			row, err := decodeArchiveValue[runtimeLegacyRule](body)
			ref := storage.RuleVersionReference{Slug: row.Slug, Version: row.Version}
			if err != nil || !storage.ValidRuntimeIdentifier(ref.Slug) || ref.Version < 1 || !row.matches(ref) ||
				key != legacyRuleVersionKey(ref) {
				return ErrNodeIntegrity
			}
			series[ref.Slug] = append(series[ref.Slug], row)
		case legacyRuleBindingFamily:
			rows, err := decodeArchiveValue[[]storage.RuleBinding](body)
			if err != nil || !storage.ValidRuntimeIdentifier(coordinate) || !validLegacyRuleBindings(coordinate, rows) {
				return ErrNodeIntegrity
			}
			bindings[coordinate] = rows
		}
	}
	for _, slug := range slices.Sorted(maps.Keys(heads)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		versions := series[slug]
		if len(versions) != heads[slug] {
			return ErrNodeIntegrity
		}
		slices.SortFunc(versions, func(a, b runtimeLegacyRule) int { return cmp.Compare(a.Version, b.Version) })
		for i, version := range versions {
			if version.Version != i+1 {
				return ErrNodeIntegrity
			}
			out.LegacyRules = append(out.LegacyRules, version.public())
		}
		delete(series, slug)
	}
	for i := range out.Projects {
		project := &out.Projects[i]
		rows := bindings[project.Project.ID]
		for _, row := range rows {
			head := heads[row.Slug]
			if head == 0 || (row.Version != nil && *row.Version > head) {
				return ErrNodeIntegrity
			}
		}
		project.LegacyBindings = rows
		delete(bindings, project.Project.ID)
	}
	if len(series) != 0 || len(bindings) != 0 {
		return ErrNodeIntegrity
	}
	return nil
}
