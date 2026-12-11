// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"mantis.local/mantis/openspecfile/codec"
)

const ChecklistImportKind = "checklist-import"
const ChecklistImportPartPrefix = "checklist-import-part:"
const checklistReceiptPartSize = 128 * 1024

type checklistReceipt struct {
	Change string `json:"change"`
	Count  int    `json:"count"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

var errChecklistReceiptUnconfirmed = errors.New("the original checklist import receipt could not be confirmed")

// RecordChecklistImport saves the original response with the checklist and its project event.
// During recovery it verifies the committed receipt and its parts without applying the import.
func (in RuntimePlanImport) RecordChecklistImport(ctx context.Context, receipts ReceiptWriter, replayOnly bool,
	apply func() ([]RuntimeTask, error)) ([]RuntimeTask, error) {
	if in.RequestID == "" {
		if replayOnly {
			return nil, errChecklistReceiptUnconfirmed
		}
		return apply()
	}
	if !ValidRuntimeIdentifier(in.RequestID) {
		return nil, planFault("VALIDATION", "Supply a valid request ID.")
	}
	params, err := json.Marshal(struct {
		Change, Goal, Repository, Digest string
		Entries                          []codec.Entry
		Stage                            *MVPStage `json:"mvp_stage,omitempty"`
	}{in.Change, in.Goal, in.RepositoryID, strings.ToLower(in.Digest), in.Entries, in.MVPStage})
	if err != nil {
		return nil, err
	}
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: ChecklistImportKind, RequestID: in.RequestID}
	fingerprint := checklistReceiptDigest(params)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return nil, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return nil, planFault("CONFLICT", "Request ID was already used with different command parameters.")
		}
		return in.readChecklistReceipt(ctx, receipts, key, prior)
	}
	if replayOnly {
		return nil, errChecklistReceiptUnconfirmed
	}
	rows, err := apply()
	if err != nil {
		return nil, err
	}
	if err := in.checkChecklistReceiptRows(rows); err != nil {
		return nil, err
	}
	// The REST and MCP responses expose task summaries, not notes, checkpoints or Runner internals.
	summaries := make([]RuntimeTask, len(rows))
	for i, row := range rows {
		row.Notes, row.Checkpoint, row.ImportedResponse = nil, nil, nil
		row.RunnerRequest, row.RunnerRetry = "", false
		summaries[i] = row
	}
	body, err := json.Marshal(summaries)
	if err != nil {
		return nil, err
	}
	header, err := json.Marshal(checklistReceipt{Change: in.Change, Count: len(rows), Bytes: len(body), SHA256: checklistReceiptDigest(body)})
	if err != nil {
		return nil, err
	}
	for index, start := 0, 0; start < len(body); index, start = index+1, start+checklistReceiptPartSize {
		part := body[start:min(len(body), start+checklistReceiptPartSize)]
		if err := receipts.Save(ctx, checklistPartKey(key, index), Receipt{Fingerprint: fingerprint, Body: part}); err != nil {
			return nil, err
		}
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: header}); err != nil {
		return nil, err
	}
	return rows, nil
}

func (in RuntimePlanImport) readChecklistReceipt(ctx context.Context, receipts ReceiptWriter, key CommandKey, prior Receipt) ([]RuntimeTask, error) {
	header, err := decodeChecklistReceipt(key, prior)
	if err != nil || header.Change != in.Change || header.Count != len(in.Entries) {
		return nil, errors.New("invalid checklist import receipt header")
	}
	var body bytes.Buffer
	for i := 0; body.Len() < header.Bytes; i++ {
		partKey := checklistPartKey(key, i)
		part, found, err := receipts.Find(ctx, partKey)
		if err != nil {
			return nil, err
		}
		if !found || part.Fingerprint != prior.Fingerprint || !ValidChecklistImportReceipt(partKey, part) ||
			len(part.Body) != min(checklistReceiptPartSize, header.Bytes-body.Len()) {
			return nil, errors.New("invalid checklist import receipt fragment")
		}
		body.Write(part.Body)
	}
	if checklistReceiptDigest(body.Bytes()) != header.SHA256 {
		return nil, errors.New("checklist import receipt digest does not match its response")
	}
	var rows []RuntimeTask
	if err := json.Unmarshal(body.Bytes(), &rows); err != nil {
		return nil, err
	}
	return rows, in.checkChecklistReceiptRows(rows)
}

func (in RuntimePlanImport) checkChecklistReceiptRows(rows []RuntimeTask) error {
	if len(rows) != len(in.Entries) {
		return errors.New("checklist import receipt has the wrong task count")
	}
	for i, row := range rows {
		if !ValidRuntimeIdentifier(row.ID) || row.Project != in.Project || row.Change != in.Change ||
			row.Source != "openspec" || row.Key != in.Entries[i].Key {
			return errors.New("checklist import receipt has invalid task coordinates")
		}
	}
	return nil
}

func checklistPartKey(key CommandKey, i int) CommandKey {
	key.Kind = ChecklistImportPartPrefix + strconv.Itoa(i)
	return key
}

func checklistReceiptDigest(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func IsChecklistImportReceiptKind(kind string) bool {
	if kind == ChecklistImportKind {
		return true
	}
	index, found := strings.CutPrefix(kind, ChecklistImportPartPrefix)
	i, err := strconv.Atoi(index)
	return found && err == nil && i >= 0 && strconv.Itoa(i) == index
}

func decodeChecklistReceipt(key CommandKey, receipt Receipt) (checklistReceipt, error) {
	var header checklistReceipt
	if err := json.Unmarshal(receipt.Body, &header); err != nil {
		return header, err
	}
	if key.Kind != ChecklistImportKind || !ValidRuntimeIdentifier(header.Change) || header.Count < 1 || header.Count > 2000 ||
		header.Bytes < 3 || !ValidSHA256(header.SHA256) {
		return header, errors.New("invalid checklist import receipt metadata")
	}
	return header, nil
}

// ValidChecklistImportReceipt checks records before a cross-engine transfer. Replay checks the complete body digest.
func ValidChecklistImportReceipt(key CommandKey, receipt Receipt) bool {
	if key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" || !IsChecklistImportReceiptKind(key.Kind) {
		return false
	}
	if key.Kind == ChecklistImportKind {
		_, err := decodeChecklistReceipt(key, receipt)
		return err == nil
	}
	return len(receipt.Body) > 0 && len(receipt.Body) <= checklistReceiptPartSize
}

// ValidateChecklistImportReceiptSet ensures copied headers and fragments are complete and agree byte for byte.
func ValidateChecklistImportReceiptSet(records []RuntimeArchiveReceipt) error {
	parts := make(map[CommandKey]Receipt)
	headers := make(map[CommandKey]Receipt)
	for _, record := range records {
		key, receipt := record.CommandKey, record.Receipt
		if !ValidChecklistImportReceipt(key, receipt) {
			return errors.New("invalid checklist import receipt in the archive")
		}
		group := parts
		if key.Kind == ChecklistImportKind {
			group = headers
		}
		if _, exists := group[key]; exists {
			return errors.New("duplicate checklist import receipt in the archive")
		}
		group[key] = receipt
	}
	for key, receipt := range headers {
		header, err := decodeChecklistReceipt(key, receipt)
		if err != nil {
			return err
		}
		digest := sha256.New()
		for i, remaining := 0, header.Bytes; remaining > 0; i++ {
			partKey := checklistPartKey(key, i)
			part, ok := parts[partKey]
			if !ok || part.Fingerprint != receipt.Fingerprint || len(part.Body) != min(checklistReceiptPartSize, remaining) {
				return errors.New("missing or invalid checklist import receipt fragment in the archive")
			}
			if _, err := digest.Write(part.Body); err != nil {
				return err
			}
			delete(parts, partKey)
			remaining -= len(part.Body)
		}
		if hex.EncodeToString(digest.Sum(nil)) != header.SHA256 {
			return errors.New("checklist import receipt digest differs in the archive")
		}
	}
	if len(parts) != 0 {
		return errors.New("orphan checklist import receipt fragments in the archive")
	}
	return nil
}
