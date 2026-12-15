// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

type scyllaRestoreProjectImage struct {
	old ScyllaMySQLReverseNativeRow
	new ScyllaMySQLReverseNativeRow
	op  gocql.UUID
}

func buildScyllaRestoreProjectImage(before ScyllaMySQLReverseNativeRow, project string, baseline *string, name string,
	auditSHA string, appliedMS int64,
) (scyllaRestoreProjectImage, error) {
	var result scyllaRestoreProjectImage
	version, updated := before.number("project_version"), before.number("updated_at")
	settings := before.cell("settings")
	oldOperation := before.cell("operation_id")
	if before.Table != projectTable || before.text("project_id") != project || len(before.Columns) != len(before.Cells) ||
		version <= 0 || version == math.MaxInt64 || updated <= 0 || appliedMS <= updated || !validMySQLHistorySHA256(auditSHA) ||
		before.number("roster_version") <= 0 || before.number("roster_version") > version || len(oldOperation) != 16 ||
		bytes.Equal(oldOperation, make([]byte, 16)) || len(before.cell("worker_claim_guard")) != 0 || len(before.cell("repository_transfer")) != 0 {
		return result, errors.New("ScyllaDB project restore requires the exact sealed project authority and a newer version")
	}
	if len(settings) == 0 || len(settings) > maxRunGraphBytes || !utf8.Valid(settings) || !utf8.ValidString(name) ||
		utf8.RuneCountInString(name) > 255 || strings.ContainsRune(name, 0) {
		return result, errors.New("ScyllaDB project restore found project settings or a name outside its lossless format")
	}
	var projectSettings domain.Project
	var originalName string
	if baseline != nil {
		originalName = *baseline
	}
	if json.Unmarshal(settings, &projectSettings) != nil || projectSettings.ID != project || projectSettings.Name != originalName ||
		name == projectSettings.Name {
		return result, errors.New("ScyllaDB project restore cannot map a mismatched original SQL and native project name")
	}
	restored, err := restoreScyllaProjectName(settings, name)
	if err != nil {
		return result, err
	}
	operation := sha256.Sum256([]byte("scylladb-post-write-project-restore/v1\x00" + auditSHA))
	var op gocql.UUID
	copy(op[:], operation[:16])
	op[6] = op[6]&0x0f | 0x40
	op[8] = op[8]&0x3f | 0x80
	result = scyllaRestoreProjectImage{old: before, new: before, op: op}
	result.new.Cells = slices.Clone(before.Cells)
	for column, value := range map[string][]byte{
		"settings": restored, "updated_at": binary.BigEndian.AppendUint64(nil, uint64(appliedMS)),
		"project_version": binary.BigEndian.AppendUint64(nil, uint64(version+1)), "operation_id": op[:],
	} {
		index := slices.Index(before.Columns, `"`+column+`"`)
		if index < 0 {
			return scyllaRestoreProjectImage{}, errors.New("ScyllaDB project restore is missing a project authority column")
		}
		result.new.Cells[index] = value
	}
	return result, nil
}

func restoreScyllaProjectName(original []byte, name string) ([]byte, error) {
	encoded, err := json.Marshal(name)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(original))
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') {
		return nil, errors.New("ScyllaDB project restore requires a native settings object")
	}
	var start, end, fields int
	for decoder.More() {
		token, err := decoder.Token()
		key, valid := token.(string)
		if err != nil || !valid {
			return nil, errors.New("ScyllaDB project restore found invalid settings fields")
		}
		fields++
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return nil, errors.New("ScyllaDB project restore found invalid settings values")
		}
		if !strings.EqualFold(key, "name") {
			continue
		}
		if key != "name" || end != 0 || len(raw) == 0 || raw[0] != '"' && !bytes.Equal(raw, []byte("null")) {
			return nil, errors.New("ScyllaDB project restore found an ambiguous native project name")
		}
		end = int(decoder.InputOffset())
		start = end - len(raw)
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return nil, errors.New("ScyllaDB project restore found an incomplete settings object")
	}
	if end == 0 {
		start = int(decoder.InputOffset()) - 1
		end = start
		separator := []byte(`"name":`)
		if fields != 0 {
			separator = []byte(`,"name":`)
		}
		encoded = append(separator, encoded...)
	}
	restored := append(slices.Clone(original[:start]), encoded...)
	restored = append(restored, original[end:]...)
	if len(restored) > maxRunGraphBytes || !json.Valid(restored) {
		return nil, errors.New("ScyllaDB project restore produced unsupported settings")
	}
	return restored, nil
}

func (image scyllaRestoreProjectImage) previousVersion() int64 {
	return image.old.number("project_version")
}

func (image scyllaRestoreProjectImage) restoredAt() time.Time {
	return time.UnixMilli(image.new.number("updated_at")).UTC()
}

func (image scyllaRestoreProjectImage) projectDigest(restored bool) string {
	row := image.old
	if restored {
		row = image.new
	}
	cells := make([]reverseSourceCell, len(row.Cells))
	for i, value := range row.Cells {
		cells[i].data = value
	}
	digest := reverseSourceRowDigest(cells)
	return hex.EncodeToString(digest[:])
}
