package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

func importPlanBundle(ctx context.Context, c apiClient, input hub.PlanBundleInput, checklist, repository string, previewOnly bool) (any, error) {
	files, err := collectPlanBundle(checklist)
	if err != nil {
		return nil, err
	}
	input.Files = files
	if repository == "" {
		repository, err = inferPlanRepository(ctx, c, input.Project, input.Change, checklist)
		if err != nil {
			return nil, err
		}
	}
	if repository != "" {
		bound := hub.ImportInput{Project: input.Project, Change: input.Change}
		if err := boundImportSource(ctx, c, checklist, &bound, repository, []byte(files["tasks.md"])); err != nil {
			return nil, err
		}
		input.RepositoryID = bound.RepositoryID
	}
	input.SourceCommit = matchingBundleCommit(ctx, checklist, files)
	input.RequestID = cliRequestID(input.RequestID, "import")
	preview, err := previewBundleWithClient(ctx, c, input)
	if err != nil {
		return nil, fmt.Errorf("import (-import-request-id %q): %w", input.RequestID, err)
	}
	if previewOnly {
		return preview, nil
	}
	apply := hub.ApplyPlanBundleInput{Project: input.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	return applyPlanBundleWithClient(ctx, c, apply)
}

func applyPlanBundleWithClient(ctx context.Context, c apiClient, input hub.ApplyPlanBundleInput) (hub.PlanImportResult, error) {
	if input.ExpectedPlanVersion == nil {
		return hub.PlanImportResult{}, errors.New("supply the inspected OpenSpec plan version")
	}
	result := checkedReceipt[hub.PlanImportResult]{matches: func(got hub.PlanImportResult) bool {
		if got.ImportID != input.ImportID || got.PlanVersion <= 0 || got.PlanVersion-1 != *input.ExpectedPlanVersion || len(got.Tasks) == 0 {
			return false
		}
		for _, task := range got.Tasks {
			if task.Project != input.Project || task.Change != input.Change || !storage.ValidRuntimeIdentifier(task.ID) || task.SpecKey == "" {
				return false
			}
		}
		checklist := false
		for _, doc := range got.Documents {
			if doc.Project != input.Project || doc.Change != input.Change || doc.TaskID != "" || doc.Name == "" || doc.Version < 1 {
				return false
			}
			checklist = checklist || doc.Name == "tasks.md"
		}
		return checklist
	}}
	if err := c.postWithReceipt(ctx, "/openspec/import/apply", input, &result); err != nil {
		return result.value, fmt.Errorf("apply-import (-import-id %q -manifest-sha256 %q -plan-version %d): %w",
			input.ImportID, input.ManifestSHA256, *input.ExpectedPlanVersion, err)
	}
	return result.value, nil
}

type planPreviewAcknowledgment struct {
	hub.PlanImportPreview
	ExpectedPlanVersion *int64 `json:"expected_plan_version"`
}

func previewBundleWithClient(ctx context.Context, c apiClient, input hub.PlanBundleInput) (hub.PlanImportPreview, error) {
	var empty hub.PlanImportPreview
	proofs := make(map[string]hub.PlanStageFileProof, len(input.Files))
	size := 0
	for path, content := range input.Files {
		size += len(path) + len(content)
		digest := sha256.Sum256([]byte(content))
		proofs[path] = hub.PlanStageFileProof{SHA256: hex.EncodeToString(digest[:]), Size: len(content)}
	}
	manifest := input
	manifest.RequestID = ""
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		return empty, err
	}
	digest := sha256.Sum256(rawManifest)
	manifestSHA := hex.EncodeToString(digest[:])
	requestPreview := func(path string, body any) (hub.PlanImportPreview, error) {
		preview := checkedReceipt[planPreviewAcknowledgment]{matches: func(got planPreviewAcknowledgment) bool {
			return got.ExpectedPlanVersion != nil && *got.ExpectedPlanVersion >= 0 &&
				storage.ValidRuntimeIdentifier(got.ImportID) && got.ManifestSHA256 == manifestSHA &&
				len(got.Tasks) > 0 && matchesPlanFiles(got.Files, proofs)
		}}
		if err := c.postWithReceipt(ctx, path, body, &preview); err != nil {
			return empty, err
		}
		result := preview.value.PlanImportPreview
		result.ExpectedPlanVersion = *preview.value.ExpectedPlanVersion
		return result, nil
	}
	if size <= hub.MaxInlinePlanBundleBytes {
		raw, err := json.Marshal(input)
		if err != nil {
			return empty, err
		}
		if len(raw) <= 4<<20 {
			return requestPreview("/openspec/import/preview", input)
		}
	}
	staging := hub.PlanStageInput{Bundle: manifest, RequestID: input.RequestID, FileProofs: proofs}
	staging.Bundle.Files = nil
	stage := checkedReceipt[hub.PlanStage]{matches: func(got hub.PlanStage) bool {
		id, exists := strings.CutPrefix(got.StageID, "stage_")
		return exists && storage.ValidSHA256(id)
	}}
	if err := c.postWithReceipt(ctx, "/openspec/stages", staging, &stage); err != nil {
		return empty, err
	}
	ref := hub.PlanStageRef{Project: input.Project, Change: input.Change, StageID: stage.value.StageID}
	for path, content := range input.Files {
		file := hub.PutPlanStageFileInput{PlanStageRef: ref, Path: path, ContentBase64: base64.StdEncoding.EncodeToString([]byte(content))}
		receipt := checkedReceipt[hub.PlanStageFile]{matches: func(got hub.PlanStageFile) bool {
			return got.Path == path && got.SHA256 == proofs[path].SHA256
		}}
		if err := c.postWithReceipt(ctx, "/openspec/stages/files", file, &receipt); err != nil {
			return empty, err
		}
	}
	return requestPreview("/openspec/stages/preview", ref)
}

func matchesPlanFiles(files []hub.ImportFile, proofs map[string]hub.PlanStageFileProof) bool {
	if len(files) != len(proofs) {
		return false
	}
	seen := make(map[string]struct{}, len(files))
	for _, file := range files {
		proof, expected := proofs[file.Path]
		_, duplicate := seen[file.Path]
		if !expected || duplicate || file.SHA256 != proof.SHA256 || file.Document != storage.PlanBundleDocumentName(file.Path) {
			return false
		}
		seen[file.Path] = struct{}{}
	}
	return true
}

func inferPlanRepository(ctx context.Context, c apiClient, project, change, checklist string) (string, error) {
	var bindings []hub.RepositoryBinding
	path := "/projects/" + url.PathEscape(project) + "/repositories"
	if err := c.call(ctx, http.MethodGet, path, nil, &bindings); err != nil {
		return "", err
	}
	var selected string
	for _, binding := range bindings {
		source := hub.PlanSource{Remote: binding.Remote, Path: repoidentity.ChecklistPath(binding.OpenSpecRoot, change)}
		if err := checkCheckoutSource(ctx, checklist, source); err != nil {
			continue
		}
		if selected != "" {
			return "", errors.New("multiple repository bindings match this checkout. Select one with -repository")
		}
		selected = binding.ID
	}
	return selected, nil
}

// matchingBundleCommit only records Git provenance when the loaded bytes,
// including line endings, match the exact blobs in that commit.
func matchingBundleCommit(ctx context.Context, checklist string, files map[string]string) string {
	absolute, err := filepath.Abs(checklist)
	if err != nil {
		return ""
	}
	absolute, err = filepath.EvalSymlinks(absolute)
	if err != nil {
		return ""
	}
	directory := filepath.Dir(absolute)
	root, err := checkoutGit(ctx, directory, "rev-parse", "--show-toplevel")
	if err != nil {
		return ""
	}
	root, err = filepath.EvalSymlinks(strings.TrimRight(root, "\r\n"))
	if err != nil {
		return ""
	}
	revision, err := checkoutGit(ctx, root, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return ""
	}
	revision = strings.TrimSpace(revision)
	for name, content := range files {
		path := filepath.Join(directory, filepath.FromSlash(name))
		if name == "tasks.md" {
			path = absolute
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return ""
		}
		at := revision + ":" + filepath.ToSlash(relative)
		size, err := checkoutGit(ctx, root, "cat-file", "-s", at)
		if err != nil || strings.TrimSpace(size) != strconv.Itoa(len(content)) {
			return ""
		}
		blob, err := checkoutGit(ctx, root, "cat-file", "blob", at)
		if err != nil || blob != content {
			return ""
		}
	}
	return revision
}

func collectPlanBundle(checklist string) (map[string]string, error) {
	root, err := filepath.Abs(filepath.Dir(checklist))
	if err != nil {
		return nil, err
	}
	directory, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = directory.Close() }()
	out := map[string]string{}
	total := 0
	read := func(relative, key string, optional bool) error {
		info, err := directory.Lstat(relative)
		if optional && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > 1<<20 || len(out) >= hub.MaxPlanBundleFiles {
			return errors.New("OpenSpec bundle requires regular files within its document and manifest limits")
		}
		file, err := directory.Open(relative)
		if err != nil {
			return err
		}
		raw, readErr := io.ReadAll(io.LimitReader(file, (1<<20)+1))
		if err := errors.Join(readErr, file.Close()); err != nil {
			return err
		}
		total += len(key) + len(raw)
		if total > hub.MaxPlanBundleBytes || len(raw) > 1<<20 || !utf8.Valid(raw) {
			return errors.New("OpenSpec bundle exceeds its byte limit or contains a non-UTF-8 file")
		}
		out[key] = string(raw)
		return nil
	}
	if err := read(filepath.Base(checklist), "tasks.md", false); err != nil {
		return nil, err
	}
	for _, key := range []string{"proposal.md", "design.md", "metadata.json"} {
		if err := read(key, key, true); err != nil {
			return nil, err
		}
	}
	if _, err := directory.Lstat("specs"); errors.Is(err, os.ErrNotExist) {
		return out, nil
	} else if err != nil {
		return nil, err
	}
	err = fs.WalkDir(directory.FS(), "specs", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("OpenSpec specs must not contain symbolic links")
		}
		if !entry.IsDir() && entry.Name() == "spec.md" {
			return read(filepath.FromSlash(path), path, false)
		}
		return nil
	})
	return out, err
}
