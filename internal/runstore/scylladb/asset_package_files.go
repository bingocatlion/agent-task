// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const packageAssetChunkBytes = 512 << 10

var errAssetPackageInvalid = errors.New("invalid ScyllaDB execution asset file manifest")

type packageAssetFileLimits struct {
	file, total int64
	count       int
}

type packageAssetFile struct {
	Snapshot gocql.UUID `json:"snapshot"`
	domain.SkillFileRef
}

func packageAssetDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func validPackageAssetPath(path string) bool {
	return len(path) <= 4096 && utf8.ValidString(path) && path == strings.TrimSpace(path) &&
		!strings.ContainsAny(path, "\\\x00") && domain.ValidateRelativeFilePath(path) == nil
}

func decodePackageAssetFiles(raw []byte, limits packageAssetFileLimits) ([]packageAssetFile, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var files []packageAssetFile
	if err := json.Unmarshal(raw, &files); err != nil || len(files) > limits.count {
		return nil, errAssetPackageInvalid
	}
	var total int64
	for i, ref := range files {
		digest, err := hex.DecodeString(ref.SHA256)
		if !validPackageAssetPath(ref.Path) || ref.Snapshot == (gocql.UUID{}) || ref.Size < 0 || ref.Size > limits.file ||
			len(digest) != sha256.Size || err != nil || hex.EncodeToString(digest) != ref.SHA256 ||
			ref.Mode != domain.NormalizeSkillFileMode(ref.Mode) || ref.UpdatedAt.IsZero() || i > 0 && files[i-1].Path >= ref.Path {
			return nil, errAssetPackageInvalid
		}
		total += ref.Size
	}
	if total > limits.total {
		return nil, errAssetPackageInvalid
	}
	return files, nil
}

func encodePackageAssetFiles(files []packageAssetFile) ([]byte, error) {
	if len(files) == 0 {
		return nil, nil
	}
	return json.Marshal(files)
}

func validatePackageAssetInputs(inputs []assetstore.FileInput, limits packageAssetFileLimits) error {
	if len(inputs) > limits.count {
		return errors.New("too many asset files")
	}
	var total int64
	seen := make(map[string]bool, len(inputs))
	for _, input := range inputs {
		if !validPackageAssetPath(input.Path) || seen[input.Path] || int64(len(input.Content)) > limits.file {
			return fmt.Errorf("invalid asset file %q", input.Path)
		}
		seen[input.Path] = true
		total += int64(len(input.Content))
	}
	if total > limits.total {
		return errors.New("asset package exceeds its byte limit")
	}
	return nil
}

// Each new body has its own immutable UUID. A whole-package upload can
// retain checked files without rewriting their bytes or metadata.
func (r *AssetsRepo) stagePackageAssetFiles(ctx context.Context, inputs []assetstore.FileInput,
	previous []packageAssetFile, limits packageAssetFileLimits,
) (files, staged []packageAssetFile, err error) {
	if err := validatePackageAssetInputs(inputs, limits); err != nil {
		return nil, nil, err
	}
	existing := make(map[string]packageAssetFile, len(previous))
	for _, ref := range previous {
		existing[ref.Path] = ref
	}
	now := time.Now().UTC()
	files = make([]packageAssetFile, 0, len(inputs))
	for _, input := range inputs {
		mode := domain.NormalizeSkillFileMode(input.Mode)
		digest := packageAssetDigest(input.Content)
		prior, found := existing[input.Path]
		if found && prior.SHA256 == digest && prior.Size == int64(len(input.Content)) {
			if prior.Mode != mode {
				prior.Mode, prior.UpdatedAt = mode, now
			}
			files = append(files, prior)
			continue
		}
		id, err := gocql.RandomUUID()
		if err != nil {
			return nil, staged, err
		}
		ref := packageAssetFile{Snapshot: id, SkillFileRef: domain.SkillFileRef{
			Path: input.Path, Size: int64(len(input.Content)), SHA256: digest, Mode: mode, UpdatedAt: now,
		}}
		staged = append(staged, ref)
		query := "INSERT INTO " + r.fileChunks + " (snapshot_id,file_path,sequence,data,digest) VALUES (?,?,?,?,?)"
		for start := 0; start < len(input.Content); start += packageAssetChunkBytes {
			data := input.Content[start:min(start+packageAssetChunkBytes, len(input.Content))]
			err := r.session.QueryWithContext(ctx, query, id, input.Path, start/packageAssetChunkBytes, data, packageAssetDigest(data)).
				Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec()
			if err != nil {
				return nil, staged, catalogFailure(ctx, "could not stage a ScyllaDB execution asset file")
			}
		}
		files = append(files, ref)
	}
	slices.SortFunc(files, func(a, b packageAssetFile) int { return strings.Compare(a.Path, b.Path) })
	return files, staged, nil
}

// Only fresh UUIDs from a definitely unsuccessful publication can be
// removed without racing an authorized reader or an ambiguous commit.
func (r *AssetsRepo) discardPackageAssetStage(ctx context.Context, staged []packageAssetFile, publicationErr error) {
	if len(staged) == 0 || publicationErr == nil || errors.Is(publicationErr, ErrAssetCatalogCommitUnknown) {
		return
	}
	clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	query := "DELETE FROM " + r.fileChunks + " WHERE snapshot_id = ?"
	for _, ref := range staged {
		_ = r.session.QueryWithContext(clean, query, ref.Snapshot).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec()
	}
}

func (r *AssetsRepo) readPackageAssetFile(ctx context.Context, ref packageAssetFile) ([]byte, error) {
	query := "SELECT sequence,data,digest FROM " + r.fileChunks + " WHERE snapshot_id = ? AND file_path = ?"
	rows := r.session.QueryWithContext(ctx, query, ref.Snapshot, ref.Path).Consistency(gocql.LocalQuorum).Iter()
	body := make([]byte, 0, int(ref.Size))
	for part := 0; ; part++ {
		var sequence int
		var data []byte
		var digest string
		if !rows.Scan(&sequence, &data, &digest) {
			break
		}
		expected := min(int64(packageAssetChunkBytes), ref.Size-int64(len(body)))
		if sequence != part || expected <= 0 || int64(len(data)) != expected || digest != packageAssetDigest(data) {
			_ = rows.Close()
			return nil, errAssetPackageInvalid
		}
		body = append(body, data...)
	}
	if err := rows.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read a ScyllaDB execution asset file")
	}
	if int64(len(body)) != ref.Size || packageAssetDigest(body) != ref.SHA256 {
		return nil, errAssetPackageInvalid
	}
	return body, nil
}

func (r *AssetsRepo) readPackageAssetFiles(ctx context.Context, files []packageAssetFile, path string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(files))
	for _, ref := range files {
		if path != "" && ref.Path != path {
			continue
		}
		data, err := r.readPackageAssetFile(ctx, ref)
		if err != nil {
			return nil, err
		}
		out[ref.Path] = data
	}
	return out, nil
}
