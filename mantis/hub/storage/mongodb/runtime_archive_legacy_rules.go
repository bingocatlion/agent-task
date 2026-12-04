// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// projectLegacyRules preserves immutable rule revisions and the project's choice
// to pin a revision or keep following its publication head.
func (rows *mongoArchiveRows) projectLegacyRules(ctx context.Context, image *RuntimeArchive) error {
	seen := make(map[legacyRuleID]int, len(rows.legacyRuleHeads))
	versions := slices.SortedFunc(maps.Keys(rows.legacyRuleVersions), compareLegacyRuleVersions)
	for _, id := range versions {
		if err := ctx.Err(); err != nil {
			return err
		}
		revision := rows.legacyRuleVersions[id]
		head, exists := rows.legacyRuleHeads[id.Rule]
		seen[id.Rule]++
		if !exists || !identifier.MatchString(id.Rule.Slug) || id.Version != seen[id.Rule] || id.Version > head.Version ||
			revision.Author != archiveOwner || revision.Created.IsZero() || strings.TrimSpace(revision.Body) == "" ||
			len(revision.Body) > maxLegacyRuleBody {
			return errors.New("MongoDB archive legacy rule history has an invalid revision")
		}
		if id.Version == head.Version && !revision.Created.Equal(head.Created) {
			return errors.New("MongoDB archive legacy rule head does not match its current revision")
		}
		image.LegacyRules = append(image.LegacyRules, revision.runtimeRule())
	}
	for id, head := range rows.legacyRuleHeads {
		if head.Version < 1 || seen[id] != head.Version {
			return errors.New("MongoDB archive legacy rule history is incomplete")
		}
	}
	return rows.projectLegacyRuleBindings(ctx, image)
}

// compareLegacyRuleVersions orders a single tenant's versions by slug and revision.
func compareLegacyRuleVersions(a, b legacyRuleVersionID) int {
	return cmp.Or(cmp.Compare(a.Rule.Slug, b.Rule.Slug), cmp.Compare(a.Version, b.Version))
}

// projectLegacyRuleBindings confirms every project and rule coordinate exists before copying it.
func (rows *mongoArchiveRows) projectLegacyRuleBindings(ctx context.Context, image *RuntimeArchive) error {
	projects := make(map[string]int, len(image.Projects))
	for i, row := range image.Projects {
		projects[row.Project.ID] = i
	}
	bindings := slices.SortedFunc(maps.Keys(rows.legacyRuleBindings), compareLegacyRuleBindings)
	for _, id := range bindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		binding := rows.legacyRuleBindings[id]
		index, project := projects[id.Scope.Project]
		head, rule := rows.legacyRuleHeads[legacyRuleID{Tenant: rows.tenant, Slug: id.Slug}]
		if !project || !rule || (binding.Version != nil && (*binding.Version < 1 || *binding.Version > head.Version)) {
			return errors.New("MongoDB archive legacy rule binding references a missing revision or project")
		}
		dst := &image.Projects[index]
		dst.LegacyBindings = append(dst.LegacyBindings, storage.RuleBinding{Project: id.Scope.Project, Slug: id.Slug,
			Version: binding.Version, Priority: binding.Priority})
	}
	return nil
}

// compareLegacyRuleBindings orders the projection by project and rule slug.
func compareLegacyRuleBindings(a, b legacyRuleBindingID) int {
	return cmp.Or(cmp.Compare(a.Scope.Project, b.Scope.Project), cmp.Compare(a.Slug, b.Slug))
}
