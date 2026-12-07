package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
	"mantis.local/mantis/openspecfile/codec"
)

const (
	MaxPlanBundleFiles       = storage.MaxPlanBundleFiles
	MaxInlinePlanBundleBytes = storage.MaxInlinePlanBundleBytes
	MaxPlanBundleBytes       = storage.MaxPlanBundleBytes
)

type PlanBundleInput = storage.PlanBundleInput
type ImportFile = storage.ImportFile
type ImportTaskDiff = storage.ImportTaskDiff
type PlanImportPreview = storage.PlanImportPreview

type ApplyPlanBundleInput = storage.ApplyPlanBundleInput

// PlanImportResult retains the original published tasks and document versions.
type PlanImportResult struct {
	ImportID    string         `json:"import_id"`
	PlanVersion int64          `json:"plan_version"`
	Tasks       []Task         `json:"tasks"`
	Documents   []DocumentMeta `json:"documents"`
}

type PlanImportHistoryInput = storage.PlanImportHistoryInput
type PlanImportHistoryEntry = storage.PlanImportHistoryEntry

func (s *Store) PlanImportHistory(ctx context.Context, actor Actor, in PlanImportHistoryInput) ([]PlanImportHistoryEntry, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.Change) {
		return nil, fault("VALIDATION", "A valid change is required.")
	}
	return sqlite.ListPlanImportHistory(ctx, s.db, in)
}

// PreviewPlanBundle runs the same task and dependency checks as apply. Only
// the immutable preview is committed, not the proposed outline or documents.
func (s *Store) PreviewPlanBundle(ctx context.Context, actor Actor, in PlanBundleInput) (PlanImportPreview, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanImportPreview{}, err
	}
	var size int
	for path, content := range in.Files {
		if sanitizeMemory(content) != content {
			return PlanImportPreview{}, fault("VALIDATION", "Remove recognizable credentials before uploading an OpenSpec file.")
		}
		size += len(path) + len(content)
	}
	if size > MaxInlinePlanBundleBytes {
		return PlanImportPreview{}, fault("TOO_LARGE", "Use file staging for an OpenSpec bundle larger than 2 MiB.")
	}
	command := storage.InlinePlanPreviewCommand{Input: in}
	preview, err := runPlanCommandWithRecovery(ctx, s, actor, in.Change, func(tx *sql.Tx, replayOnly bool) (PlanImportPreview, error) {
		return command.Record(ctx, sqlite.Receipts(tx), replayOnly, func(input PlanBundleInput) (PlanImportPreview, error) {
			return s.previewPlanBundleInTx(ctx, tx, actor, input, nil)
		}, func(id string) (PlanImportPreview, error) {
			var saved PlanImportPreview
			body, err := sqlite.ReadPlanPreview(ctx, tx, in.Project, in.Change, id)
			if err != nil {
				return saved, err
			}
			err = json.Unmarshal(body, &saved)
			return saved, err
		})
	})
	return preview, s.reportPlanImportConflict(ctx, actor, in.Project, in.Change, "preview", "", err)
}

func (s *Store) previewPlanBundleInTx(ctx context.Context, tx *sql.Tx, actor Actor, in PlanBundleInput, stagedVersion *int64) (PlanImportPreview, error) {
	outline, files, diff, err := parsePlanBundle(in)
	if err != nil {
		return PlanImportPreview{}, err
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		return PlanImportPreview{}, err
	}
	fingerprint := hash(string(encoded))
	version, err := sqlite.CurrentPlanVersion(ctx, tx, in.Project, in.Change)
	if err != nil {
		return PlanImportPreview{}, err
	}
	if stagedVersion != nil && version != *stagedVersion {
		return PlanImportPreview{}, fault("VERSION_CONFLICT", "The plan changed while files were staged. Start a new stage.")
	}
	previous, found, err := existingBundlePreview(ctx, tx, in, fingerprint, version)
	if err != nil || found {
		return previous, err
	}
	if err := inspectExistingBundleTasks(ctx, tx, in, diff); err != nil {
		return PlanImportPreview{}, err
	}
	if err := sqlite.ValidatePlanPreview(ctx, tx, func() error {
		_, err := s.importInTx(ctx, tx, actor, outline)
		return err
	}); err != nil {
		return PlanImportPreview{}, err
	}
	preview := PlanImportPreview{ImportID: randomID("import_"), ManifestSHA256: fingerprint, ExpectedPlanVersion: version, Files: files, Tasks: diff}
	view, err := json.Marshal(preview)
	if err != nil {
		return PlanImportPreview{}, err
	}
	protection, err := s.planContentWriter(ctx, tx)
	if err != nil {
		return PlanImportPreview{}, err
	}
	ciphertext, err := protection.sealPlanContent(in.Project, "preview", preview.ImportID, in.Change, encoded)
	if err != nil {
		return PlanImportPreview{}, err
	}
	err = sqlite.InsertPlanPreview(ctx, tx, sqlite.PlanPreviewInsert{
		Project: in.Project, Change: in.Change, Ciphertext: ciphertext, Preview: view,
		PlanImportHistoryEntry: storage.PlanImportHistoryEntry{
			ImportID: preview.ImportID, ManifestSHA256: fingerprint, ExpectedPlanVersion: version,
			RepositoryID: in.RepositoryID, SourceCommit: in.SourceCommit, CreatedAt: s.now(),
		},
	})
	return preview, err
}

// ApplyPlanBundle verifies the current source version and atomically publishes
// the outline, document versions and original result receipt.
func (s *Store) ApplyPlanBundle(ctx context.Context, actor Actor, in ApplyPlanBundleInput) (PlanImportResult, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanImportResult{}, err
	}
	if !validID(in.Change) || !validID(in.ImportID) || in.ExpectedPlanVersion == nil || *in.ExpectedPlanVersion < 0 {
		return PlanImportResult{}, fault("VALIDATION", "Supply the inspected change, import ID and plan version.")
	}
	committed, err := sqlite.ReadPlanPublication(ctx, s.db, in)
	if err == nil {
		return decodePlanPublication(committed)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return PlanImportResult{}, err
	}
	applied, err := runPlanCommandWithRecovery(ctx, s, actor, in.ImportID, func(tx *sql.Tx, replayOnly bool) (PlanImportResult, error) {
		if replayOnly {
			committed, err := sqlite.ReadPlanPublication(ctx, tx, in)
			if err != nil {
				return PlanImportResult{}, err
			}
			return decodePlanPublication(committed)
		}
		candidate, err := sqlite.ReadPlanCandidate(ctx, tx, in.Project, in.Change, in.ImportID)
		if errors.Is(err, sql.ErrNoRows) {
			return PlanImportResult{}, fault("NOT_FOUND", "Plan preview not found in the selected project and change.")
		}
		if err != nil {
			return PlanImportResult{}, err
		}
		if candidate.Fingerprint != in.ManifestSHA256 || candidate.ExpectedVersion != *in.ExpectedPlanVersion {
			return PlanImportResult{}, fault("CONFLICT", "Preview fingerprint or inspected plan version changed.")
		}
		// Another Hub may publish after the first receipt lookup.
		if candidate.Result != nil {
			return decodePlanPublication([]byte(*candidate.Result))
		}
		version, err := sqlite.CurrentPlanVersion(ctx, tx, in.Project, in.Change)
		if err != nil {
			return PlanImportResult{}, err
		}
		if version != candidate.ExpectedVersion {
			return PlanImportResult{}, fault("VERSION_CONFLICT", "The plan changed after preview. Generate another preview.")
		}
		var bundle PlanBundleInput
		protection, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return PlanImportResult{}, err
		}
		raw, err := protection.openPlanContent(in.Project, "preview", in.ImportID, in.Change, candidate.Ciphertext)
		if err != nil {
			return PlanImportResult{}, err
		}
		if hash(string(raw)) != candidate.Fingerprint {
			return PlanImportResult{}, errors.New("stored OpenSpec preview content does not match its manifest")
		}
		if err := json.Unmarshal(raw, &bundle); err != nil {
			return PlanImportResult{}, err
		}
		outline, files, _, err := parsePlanBundle(bundle)
		if err != nil {
			return PlanImportResult{}, err
		}
		tasks, err := s.importInTx(ctx, tx, actor, outline)
		if err != nil {
			return PlanImportResult{}, err
		}
		docs := make([]DocumentMeta, 0, len(files))
		now := s.now().UnixMilli()
		for _, file := range files {
			doc, err := s.publishBundleDocument(ctx, tx, bundle, file, actor.ID, now)
			if err != nil {
				return PlanImportResult{}, err
			}
			docs = append(docs, doc)
		}
		report := PlanImportResult{ImportID: in.ImportID, PlanVersion: version + 1, Tasks: runtimeTasks(tasks), Documents: docs}
		encoded, err := json.Marshal(report)
		if err != nil {
			return PlanImportResult{}, err
		}
		return report, sqlite.RecordPlanPublication(ctx, tx, in.ImportID, report.PlanVersion, encoded)
	})
	return applied, s.reportPlanImportConflict(ctx, actor, in.Project, in.Change, "apply", in.ImportID, err)
}

func decodePlanPublication(body []byte) (PlanImportResult, error) {
	var out PlanImportResult
	err := json.Unmarshal(body, &out)
	return out, err
}

func importAccess(actor Actor, project string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	return projectAccess(actor, project)
}

func parsePlanBundle(in PlanBundleInput) (ImportInput, []ImportFile, []ImportTaskDiff, error) {
	invalid := func(err error) (ImportInput, []ImportFile, []ImportTaskDiff, error) {
		return ImportInput{}, nil, nil, err
	}
	if len(in.Files) == 0 || len(in.Files) > MaxPlanBundleFiles || !storage.ValidPlanGitRevision(in.SourceCommit) {
		return invalid(fault("VALIDATION", "Supply the OpenSpec files and an optional Git commit SHA."))
	}
	var total int
	files := make([]ImportFile, 0, len(in.Files))
	for path, content := range in.Files {
		total += len(path) + len(content)
		name := storage.PlanBundleDocumentName(path)
		if name == "" || len(content) > maxDocumentBytes || !utf8.ValidString(content) || strings.ContainsRune(content, 0) {
			return invalid(fault("VALIDATION", "The manifest must contain supported, UTF-8 OpenSpec files within the document size limit."))
		}
		files = append(files, ImportFile{Path: path, Document: name, SHA256: hash(content)})
	}
	if total > MaxPlanBundleBytes {
		return invalid(fault("TOO_LARGE", "OpenSpec bundle exceeds 32 MiB."))
	}
	if err := readBundleMetadata(&in); err != nil {
		return invalid(err)
	}
	slices.SortFunc(files, func(left, right ImportFile) int { return strings.Compare(left.Path, right.Path) })
	tasks := in.Files["tasks.md"]
	parsed, err := codec.Parse([]byte(tasks), in.Sequential)
	if err != nil {
		return invalid(fault("VALIDATION", err.Error()))
	}
	outline := ImportInput{Project: in.Project, Change: in.Change, Goal: in.Goal, RepositoryID: in.RepositoryID, allowCrossChange: true}
	if in.RepositoryID != "" {
		outline.SourceSHA256 = hash(tasks)
	}
	diff := make([]ImportTaskDiff, 0, len(parsed))
	explicit := 0
	for _, item := range parsed {
		entry := item.Entry
		if dependencies, ok := in.Dependencies[entry.Key]; ok {
			entry.Dependencies = slices.Clone(dependencies)
			for i, dep := range entry.Dependencies {
				if prefix, key, qualified := strings.Cut(dep, "/"); qualified && prefix == in.Change {
					entry.Dependencies[i] = key
				}
			}
			explicit++
		}
		outline.Entries = append(outline.Entries, entry)
		diff = append(diff, ImportTaskDiff{Key: entry.Key, Line: item.Line, Action: "add", Title: entry.Title})
	}
	if explicit != len(in.Dependencies) {
		return invalid(fault("VALIDATION", "A dependency override names an unknown checklist task."))
	}
	if err := validateImport(outline); err != nil {
		return invalid(err)
	}
	return outline, files, diff, nil
}

func readBundleMetadata(in *PlanBundleInput) error {
	raw, found := in.Files["metadata.json"]
	if !found {
		return nil
	}
	var metadata struct {
		Goal         string              `json:"goal"`
		Dependencies map[string][]string `json:"dependencies"`
	}
	if !strings.HasPrefix(strings.TrimSpace(raw), "{") || json.Unmarshal([]byte(raw), &metadata) != nil {
		return fault("VALIDATION", "OpenSpec metadata.json must be a JSON object with valid goal and dependencies fields.")
	}
	if in.Goal == "" {
		in.Goal = metadata.Goal
	}
	if in.Dependencies == nil {
		in.Dependencies = metadata.Dependencies
	}
	return nil
}

func existingBundlePreview(ctx context.Context, tx *sql.Tx, in PlanBundleInput, fingerprint string, current int64) (PlanImportPreview, bool, error) {
	stored, err := sqlite.ReadMatchingPlanPreview(ctx, tx, in.Project, in.Change, fingerprint, current)
	if errors.Is(err, sql.ErrNoRows) {
		return PlanImportPreview{}, false, nil
	}
	if err != nil {
		return PlanImportPreview{}, false, err
	}
	var preview PlanImportPreview
	err = json.Unmarshal(stored, &preview)
	return preview, true, err
}

func inspectExistingBundleTasks(ctx context.Context, tx *sql.Tx, in PlanBundleInput, diff []ImportTaskDiff) error {
	keys, err := sqlite.ListImportedTaskKeys(ctx, tx, in.Project, in.Change)
	if err != nil {
		return err
	}
	positions := make(map[string]int, len(diff))
	for i, item := range diff {
		positions[item.Key] = i
	}
	for _, key := range keys {
		i, found := positions[key]
		if !found {
			return fault("CONFLICT", "The manifest omitted an existing task: "+key)
		}
		diff[i].Action = "retain"
	}
	return nil
}

func (s *Store) publishBundleDocument(ctx context.Context, tx *sql.Tx, in PlanBundleInput, file ImportFile, actor string, now int64) (DocumentMeta, error) {
	content := []byte(in.Files[file.Path])
	scope := DocumentScope{Project: in.Project, Change: in.Change}
	out := DocumentMeta{DocumentRef: DocumentRef{DocumentScope: scope, Name: file.Document},
		MediaType: "text/markdown", Author: actor, Created: time.UnixMilli(now).UTC(), Size: len(content)}
	if file.Path == "metadata.json" {
		out.MediaType = "application/json"
	}
	protection, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return DocumentMeta{}, err
	}
	row, err := sqlite.ReadDocumentRevision(ctx, tx, out.DocumentRef)
	if err == nil {
		out.Version = row.Version
		previous, err := protection.openDocument(row.DocumentRef, row.Ciphertext, row.Size)
		if err != nil {
			return DocumentMeta{}, err
		}
		if bytes.Equal(previous, content) {
			out.Created, out.Author = row.Created, row.Author
			return out, nil
		}
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DocumentMeta{}, err
	}
	out.Version++
	return out, protection.insertDocumentRevision(ctx, tx, out, content)
}
