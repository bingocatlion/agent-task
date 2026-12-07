// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	ruleReleaseCollection     = "rule_set_releases"
	ruleReleaseFileCollection = "rule_set_release_files"
	ruleSetBindingCollection  = "project_rule_sets"
)

type ruleReleaseID struct {
	Set     ruleSetID `bson:",inline"`
	Release int       `bson:"release"`
}

type ruleReleaseDocument struct {
	ID               ruleReleaseID          `bson:"_id"`
	Request          string                 `bson:"request"`
	Fingerprint      string                 `bson:"fingerprint"`
	Defaults         string                 `bson:"defaults"`
	FileCount        int                    `bson:"file_count"`
	Value            storage.RuleSetRelease `bson:"value"`
	CreatedSubmillis int                    `bson:"created_submillis,omitempty"`
}

type ruleReleaseFileID struct {
	Release  ruleReleaseID `bson:",inline"`
	Path     string        `bson:"path"`
	Target   string        `bson:"target"`
	Selector string        `bson:"selector"`
}

type ruleReleaseFile struct {
	ID      ruleReleaseFileID `bson:"_id"`
	Version int               `bson:"version"`
}

// ReleaseRuntimeRuleSet freezes the reviewed draft, writes its receipt and emits project events.
func (s *Store) ReleaseRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetReleaseInput, defaults, fingerprint string) (storage.RuleSetRelease, error) {
	var empty storage.RuleSetRelease
	id := ruleSetID{Tenant: tenant, Slug: in.RuleSet}
	if !id.valid() || !identifier.MatchString(in.RequestID) || in.ExpectedRelease == nil || *in.ExpectedRelease < 0 ||
		len(in.Notes) > 4096 || !utf8.ValidString(in.Notes) || !canonicalRuleDigest(fingerprint) ||
		(in.ExpectedDraft != "" && !canonicalRuleDigest(in.ExpectedDraft)) {
		return empty, fault("VALIDATION", "Supply a rule set, expected release, stable request ID and optional release notes.")
	}
	if _, err := decodeRuleSetDefaults(defaults); err != nil {
		return empty, fault("VALIDATION", "Supply a defaults JSON object up to 32 KiB.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuleSetRelease, error) {
		actor, err := s.fenceRuleOwner(ctx, tenant, token)
		if err != nil {
			return empty, err
		}
		set, err := s.fenceRuleSet(ctx, id)
		if err != nil {
			return empty, err
		}
		prior, err := s.findRuleRelease(ctx, id, "request", in.RequestID, set.LatestRelease)
		if err == nil {
			if prior.Fingerprint != fingerprint {
				return empty, fault("CONFLICT", "This request ID was already used with different release parameters.")
			}
			return prior.Value, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return empty, err
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		if set.LatestRelease != *in.ExpectedRelease {
			return empty, fault("VERSION_CONFLICT", "The latest release changed. Read it before publishing.")
		}
		return s.publishRuleRelease(ctx, set, actor.ID, in, defaults, fingerprint)
	})
}

// ReadRuntimeRuleRelease reads the exact published revision for the tenant Owner.
// A zero revision selects the current release.
func (s *Store) ReadRuntimeRuleRelease(ctx context.Context, tenant, token, slug string, revision int) (storage.RuleSetDetails, error) {
	var empty storage.RuleSetDetails
	id := ruleSetID{Tenant: tenant, Slug: slug}
	if !id.valid() || revision < 0 {
		return empty, fault("VALIDATION", "Supply a valid tenant, rule set and optional release.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleSetDetails, error) {
		if _, err := s.fenceRuleOwner(ctx, tenant, token); err != nil {
			return empty, err
		}
		set, err := s.readRuleSet(ctx, id)
		if err != nil {
			return empty, err
		}
		selected := revision
		if selected == 0 {
			selected = set.LatestRelease
		}
		if selected < 1 || selected > set.LatestRelease {
			return empty, fault("NOT_FOUND", "Rule set release not found.")
		}
		release, err := s.findRuleRelease(ctx, id, "_id.release", selected, set.LatestRelease)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, fault("NOT_FOUND", "Rule set release not found.")
		}
		if err != nil {
			return empty, err
		}
		defaults, err := decodeRuleSetDefaults(release.Defaults)
		if err != nil {
			return empty, err
		}
		files, err := s.readFrozenRuleFiles(ctx, release, true)
		return storage.RuleSetDetails{RuleSetSelection: storage.RuleSetSelection{RuleSet: slug, Name: set.Name,
			Global: set.Global, Release: selected}, Files: files, DefaultVars: defaults}, err
	})
}

func (s *Store) readFrozenRuleFiles(ctx context.Context, release ruleReleaseDocument, includeLabels bool) ([]storage.RuleFileVersion, error) {
	id := release.ID
	filter := append(ruleSetFilter(id.Set), bson.E{Key: "_id.release", Value: id.Release})
	sort := bson.D{{Key: "_id.path", Value: 1}, {Key: "_id.target", Value: 1}, {Key: "_id.selector", Value: 1}}
	refs, err := findRuntimeRows[ruleReleaseFile](ctx, s.db.Collection(ruleReleaseFileCollection), filter, options.Find().SetSort(sort))
	if err != nil {
		return nil, err
	}
	if len(refs) != release.FileCount {
		return nil, errors.New("MongoDB rule release manifest is incomplete")
	}
	files := make([]storage.RuleFileVersion, 0, len(refs))
	var previous ruleFileID
	for i, ref := range refs {
		file := ruleFileID{Set: id.Set, Path: ref.ID.Path, Target: ref.ID.Target, Selector: ref.ID.Selector}
		if ref.ID.Release != id || ref.Version < 1 || (i > 0 && compareDraftRules(previous, file) >= 0) {
			return nil, errors.New("MongoDB rule release contains an invalid file reference")
		}
		previous = file
		if !includeLabels && file.Selector != "[]" {
			continue
		}
		wanted := ruleFileVersionID{File: file, Version: ref.Version}
		var row ruleFileDocument
		if err := s.db.Collection(ruleFileCollection).FindOne(ctx, bson.D{{Key: "_id", Value: wanted}}).Decode(&row); err != nil {
			return nil, err
		}
		if row.ID != wanted || !row.validPayload() {
			return nil, errors.New("MongoDB rule release points to an invalid file revision")
		}
		files = append(files, row.fileVersion())
	}
	return files, nil
}

func canonicalRuleDigest(value string) bool {
	return storage.ValidSHA256(value) && value == strings.ToLower(value)
}

func (s *Store) publishRuleRelease(ctx context.Context, set ruleSetDocument, actor string, in storage.RuleSetReleaseInput, defaults, fingerprint string) (storage.RuleSetRelease, error) {
	var empty storage.RuleSetRelease
	if set.LatestRelease == math.MaxInt {
		return empty, errors.New("MongoDB rule release version is exhausted")
	}
	files, err := s.readRuleDraftFiles(ctx, set.ID)
	if err != nil {
		return empty, err
	}
	if len(files) == 0 {
		return empty, fault("CONFLICT", "Add a draft file before releasing this rule set.")
	}
	digest, err := storage.RuleDraftDigest(files)
	if err != nil {
		return empty, err
	}
	if in.ExpectedDraft != "" && digest != in.ExpectedDraft {
		return empty, fault("VERSION_CONFLICT", "The draft changed. Review it again before publishing.")
	}
	if in.DefaultVars == nil {
		defaults, err = s.inheritedRuleReleaseDefaults(ctx, set)
		if err != nil {
			return empty, err
		}
	}
	id := ruleReleaseID{Set: set.ID, Release: set.LatestRelease + 1}
	out := storage.RuleSetRelease{RuleSet: set.ID.Slug, Release: id.Release, Notes: in.Notes,
		Author: actor, CreatedAt: set.DraftClock.UTC()}
	receipt := ruleReleaseDocument{ID: id, Request: in.RequestID, Fingerprint: fingerprint, Defaults: defaults,
		FileCount: len(files), Value: out}
	if err := s.writeRuleRelease(ctx, receipt, files); err != nil {
		return empty, err
	}
	return out, s.appendRuleReleaseEvents(ctx, set, out)
}

func (s *Store) inheritedRuleReleaseDefaults(ctx context.Context, set ruleSetDocument) (string, error) {
	if set.LatestRelease == 0 {
		_, err := decodeRuleSetDefaults(set.Defaults)
		return set.Defaults, err
	}
	prior, err := s.findRuleRelease(ctx, set.ID, "_id.release", set.LatestRelease, set.LatestRelease)
	return prior.Defaults, err
}

func (s *Store) findRuleRelease(ctx context.Context, id ruleSetID, field string, expected any, latest int) (ruleReleaseDocument, error) {
	var row ruleReleaseDocument
	filter := append(ruleSetFilter(id), bson.E{Key: field, Value: expected})
	if err := s.db.Collection(ruleReleaseCollection).FindOne(ctx, filter).Decode(&row); err != nil {
		return row, err
	}
	if row.ID.Set != id || row.ID.Release < 1 || row.ID.Release > latest || row.ID.Release != row.Value.Release ||
		row.Value.RuleSet != id.Slug || !identifier.MatchString(row.Request) || !canonicalRuleDigest(row.Fingerprint) ||
		row.FileCount < 1 || row.Value.Author == "" || row.Value.CreatedAt.IsZero() || !validRuleSubmillis(row.CreatedSubmillis) ||
		(field == "request" && row.Request != expected) || (field == "_id.release" && row.ID.Release != expected) {
		return row, errors.New("MongoDB returned an invalid rule release")
	}
	_, err := decodeRuleSetDefaults(row.Defaults)
	row.Value.CreatedAt = ruleTime(row.Value.CreatedAt, row.CreatedSubmillis)
	return row, err
}

func (s *Store) writeRuleRelease(ctx context.Context, receipt ruleReleaseDocument, files []storage.RuleFileVersion) error {
	if _, err := s.db.Collection(ruleReleaseCollection).InsertOne(ctx, receipt); err != nil {
		return err
	}
	rows := make([]ruleReleaseFile, 0, len(files))
	for _, file := range files {
		labels, err := json.Marshal(append([]string{}, file.AppliesToLabels...))
		if err != nil {
			return err
		}
		rows = append(rows, ruleReleaseFile{ID: ruleReleaseFileID{Release: receipt.ID, Path: file.LogicalPath,
			Target: file.Target, Selector: string(labels)}, Version: file.Version})
	}
	if _, err := s.db.Collection(ruleReleaseFileCollection).InsertMany(ctx, rows); err != nil {
		return err
	}
	result, err := s.db.Collection(ruleSetCollection).UpdateByID(ctx, receipt.ID.Set,
		bson.D{{Key: "$set", Value: bson.D{{Key: "latest_release", Value: receipt.ID.Release}}}})
	if err == nil && result.MatchedCount != 1 {
		return errors.New("MongoDB fenced rule set disappeared")
	}
	return err
}

// appendRuleReleaseEvents notifies projects whose effective release follows this set.
func (s *Store) appendRuleReleaseEvents(ctx context.Context, set ruleSetDocument, release storage.RuleSetRelease) error {
	query := bson.D{{Key: "_id.tenant", Value: set.ID.Tenant}, {Key: "_id.slug", Value: set.ID.Slug}}
	bindings, err := findRuntimeRows[ruleSetBindingDocument](ctx, s.db.Collection(ruleSetBindingCollection), query, options.Find())
	if err != nil {
		return err
	}
	pinned, affected := make(map[string]bool), make(map[string]bool)
	for _, row := range bindings {
		coord := row.ID
		if coord.Scope.Tenant != set.ID.Tenant || coord.Slug != set.ID.Slug || !identifier.MatchString(coord.Scope.Project) ||
			(coord.Repository != "" && !identifier.MatchString(coord.Repository)) {
			return errors.New("MongoDB returned an invalid rule release audience")
		}
		if row.PinnedRelease == nil {
			affected[coord.Scope.Project] = true
		} else if coord.Repository == "" {
			pinned[coord.Scope.Project] = true
		}
	}
	if set.Global {
		projectQuery := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}})
		projects, err := findRuntimeRows[projectState](ctx, s.db.Collection(projectCollection),
			bson.D{{Key: "_id.tenant", Value: set.ID.Tenant}}, projectQuery)
		if err != nil {
			return err
		}
		for _, project := range projects {
			if project.ID.Tenant != set.ID.Tenant || !identifier.MatchString(project.ID.Project) {
				return errors.New("MongoDB returned an invalid global rule target")
			}
			if !pinned[project.ID.Project] {
				affected[project.ID.Project] = true
			}
		}
	}
	projects := make([]string, 0, len(affected))
	for id := range affected {
		projects = append(projects, id)
	}
	slices.Sort(projects)
	for _, id := range projects {
		key := storage.ProjectKey{Tenant: set.ID.Tenant, Project: id}
		p, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return err
		}
		if p.ID != keyForProject(key) {
			return errors.New("MongoDB returned an invalid fenced release target")
		}
		if err := s.appendLeaseEvent(ctx, &p, "", release.Author, "rule.released", release.RuleSet+"@"+strconv.Itoa(release.Release)); err != nil {
			return err
		}
	}
	return nil
}
