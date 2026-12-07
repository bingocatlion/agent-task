package hub

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type PlanStageFileProof = storage.PlanStageFileProof
type PlanStageInput = storage.PlanStageInput
type PlanStage = storage.PlanStage
type PlanStageRef = storage.PlanStageRef

type PutPlanStageFileInput struct {
	PlanStageRef
	Path          string `json:"path"`
	ContentBase64 string `json:"content_base64"`
}

type PlanStageFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

func (s *Store) StartPlanStage(ctx context.Context, actor Actor, in PlanStageInput) (PlanStage, error) {
	if err := importAccess(actor, in.Bundle.Project); err != nil {
		return PlanStage{}, err
	}
	if err := validatePlanStage(in); err != nil {
		return PlanStage{}, err
	}
	return runPlanCommandWithRecovery(ctx, s, actor, in.RequestID, func(tx *sql.Tx, replayOnly bool) (PlanStage, error) {
		if err := requireProject(ctx, tx, in.Bundle.Project); err != nil {
			return PlanStage{}, err
		}
		return in.Record(ctx, sqlite.Receipts(tx), replayOnly, func(input PlanStageInput) (PlanStage, error) {
			header, err := json.Marshal(input)
			if err != nil {
				return PlanStage{}, err
			}
			version, err := sqlite.CurrentPlanVersion(ctx, tx, input.Bundle.Project, input.Bundle.Change)
			if err != nil {
				return PlanStage{}, err
			}
			stage := PlanStage{StageID: "stage_" + hash(strconv.FormatInt(version, 10)+"\n"+string(header))}
			ref := PlanStageRef{Project: input.Bundle.Project, Change: input.Bundle.Change, StageID: stage.StageID}
			inserted, err := sqlite.InsertPlanStage(ctx, tx, ref, version, header)
			if err == nil && inserted && in.RequestID != "" {
				err = event(ctx, tx, ref.Project, "", actor.ID, storage.PlanStageStartedEvent, "", s.now().UnixMilli())
			}
			return stage, err
		})
	})
}

func validatePlanStage(in PlanStageInput) error {
	if err := storage.ValidatePlanStage(in); err != nil {
		return PublicFault(err)
	}
	return nil
}

type storedPlanStage struct {
	header    PlanStageInput
	version   int64
	previewID string
}

func getPlanStage(ctx context.Context, tx *sql.Tx, ref PlanStageRef) (storedPlanStage, error) {
	var stage storedPlanStage
	if !validID(ref.Change) || !validID(ref.StageID) {
		return stage, fault("VALIDATION", "Supply a valid change and stage ID.")
	}
	row, err := sqlite.ReadPlanStage(ctx, tx, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return stage, fault("NOT_FOUND", "OpenSpec stage not found in the requested change.")
	}
	if err != nil {
		return stage, err
	}
	stage.version, stage.previewID = row.Version, row.PreviewID
	err = json.Unmarshal(row.Manifest, &stage.header)
	return stage, err
}

func (s *Store) PutPlanStageFile(ctx context.Context, actor Actor, in PutPlanStageFileInput) (PlanStageFile, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return PlanStageFile{}, err
	}
	content, err := decodePlanStageFile(in.ContentBase64)
	if err != nil {
		return PlanStageFile{}, err
	}
	out := PlanStageFile{Path: in.Path, SHA256: hash(string(content))}
	return runPlanCommandWithRecovery(ctx, s, actor, in.StageID, func(tx *sql.Tx, replayOnly bool) (PlanStageFile, error) {
		stage, err := getPlanStage(ctx, tx, in.PlanStageRef)
		if err != nil {
			return PlanStageFile{}, err
		}
		expected, exists := stage.header.FileProofs[in.Path]
		if !exists || expected.SHA256 != out.SHA256 || expected.Size != len(content) {
			return PlanStageFile{}, fault("CONFLICT", "File content does not match the staged manifest.")
		}
		// Completion could have retired this upload before the recovery read.
		if stage.previewID != "" {
			return out, nil
		}
		if replayOnly {
			if err := s.confirmPlanStageFile(ctx, tx, in, content); err != nil {
				return PlanStageFile{}, err
			}
			return out, nil
		}
		protection, err := s.planContentWriter(ctx, tx)
		if err != nil {
			return PlanStageFile{}, err
		}
		ciphertext, err := protection.sealPlanContent(in.Project, "stage", in.StageID, in.Path, content)
		if err != nil {
			return PlanStageFile{}, err
		}
		return out, sqlite.InsertPlanStageFile(ctx, tx, in.StageID, in.Path, ciphertext)
	})
}

func (s *Store) confirmPlanStageFile(ctx context.Context, tx *sql.Tx, in PutPlanStageFileInput, content []byte) error {
	ciphertext, err := sqlite.ReadPlanStageFile(ctx, tx, in.StageID, in.Path)
	if err != nil {
		return err
	}
	protection, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return err
	}
	saved, err := protection.openPlanContent(in.Project, "stage", in.StageID, in.Path, ciphertext)
	if err != nil {
		return err
	}
	if !bytes.Equal(saved, content) {
		return errors.New("stored SQLite upload does not match its manifest")
	}
	return nil
}

func runPlanCommandWithRecovery[T any](ctx context.Context, s *Store, actor Actor, requestID string,
	apply func(*sql.Tx, bool) (T, error),
) (T, error) {
	out, err := commandTx(ctx, s.db, requestID, func(tx *sql.Tx) (T, error) { return apply(tx, false) })
	if err == nil || requestID == "" || ctx.Err() != nil {
		return out, err
	}
	code := PublicFault(err).Code
	if code != "COMMIT_UNKNOWN" && code != "STORAGE_FROZEN" {
		return out, err
	}
	// Reconfirm committed plan evidence without running the write callback on a frozen source.
	recovered, readErr := authorizedRead(ctx, s, actor, func(tx *sql.Tx) (T, error) { return apply(tx, true) })
	if readErr == nil {
		return recovered, nil
	}
	switch PublicFault(readErr).Code {
	case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT":
		return out, readErr
	}
	return out, err
}

func decodePlanStageFile(encoded string) ([]byte, error) {
	if len(encoded) > base64.StdEncoding.EncodedLen(maxDocumentBytes) {
		return nil, fault("TOO_LARGE", "OpenSpec file exceeds one MiB.")
	}
	content, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || !utf8.Valid(content) || len(content) > maxDocumentBytes {
		return nil, fault("VALIDATION", "Supply a UTF-8 OpenSpec file encoded as base64.")
	}
	if sanitizeMemory(string(content)) != string(content) {
		return nil, fault("VALIDATION", "Remove recognizable credentials before uploading an OpenSpec file.")
	}
	return content, nil
}

func (s *Store) PreviewPlanStage(ctx context.Context, actor Actor, ref PlanStageRef) (PlanImportPreview, error) {
	if err := importAccess(actor, ref.Project); err != nil {
		return PlanImportPreview{}, err
	}
	evaluated := false
	preview, err := runPlanCommandWithRecovery(ctx, s, actor, ref.StageID, func(tx *sql.Tx, replayOnly bool) (PlanImportPreview, error) {
		stage, err := getPlanStage(ctx, tx, ref)
		if err != nil {
			return PlanImportPreview{}, err
		}
		if stage.previewID != "" {
			stored, err := sqlite.ReadPlanPreview(ctx, tx, ref.Project, ref.Change, stage.previewID)
			if err != nil {
				return PlanImportPreview{}, err
			}
			var preview PlanImportPreview
			err = json.Unmarshal(stored, &preview)
			return preview, err
		}
		if replayOnly {
			return PlanImportPreview{}, sql.ErrNoRows
		}
		files, err := s.stagedPlanFiles(ctx, tx, ref, stage.header.FileProofs)
		if err != nil {
			return PlanImportPreview{}, err
		}
		stage.header.Bundle.Files = files
		evaluated = true
		preview, err := s.previewPlanBundleInTx(ctx, tx, actor, stage.header.Bundle, &stage.version)
		if err != nil {
			return PlanImportPreview{}, err
		}
		return preview, sqlite.FinishPlanStage(ctx, tx, ref.StageID, preview.ImportID)
	})
	if evaluated {
		err = s.reportPlanImportConflict(ctx, actor, ref.Project, ref.Change, "preview", ref.StageID, err)
	}
	return preview, err
}

func (s *Store) stagedPlanFiles(ctx context.Context, tx *sql.Tx, ref PlanStageRef, expected map[string]PlanStageFileProof) (map[string]string, error) {
	protection, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return nil, err
	}
	files := make(map[string]string, len(expected))
	err = sqlite.VisitPlanStageFiles(ctx, tx, ref.StageID, func(path string, ciphertext []byte) error {
		raw, err := protection.openPlanContent(ref.Project, "stage", ref.StageID, path, ciphertext)
		if err != nil {
			return err
		}
		body := string(raw)
		proof, exists := expected[path]
		if !exists || proof.Size != len(body) || proof.SHA256 != hash(body) {
			return fault("CONFLICT", "Stored OpenSpec file no longer matches its manifest.")
		}
		files[path] = body
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(files) != len(expected) {
		return nil, fault("CONFLICT", "Upload every declared OpenSpec file before requesting a preview.")
	}
	return files, nil
}
