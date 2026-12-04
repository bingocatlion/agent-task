// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"encoding/hex"
	"strings"

	"mantis.local/mantis/openspecfile/codec"
)

// ValidateRuntimePlanImport checks checklist identities and the graph of local prerequisites.
func ValidateRuntimePlanImport(in RuntimePlanImport, allowCrossChange bool) *TaskClaimError {
	if !ValidRuntimeIdentifier(in.Change) || len(in.Entries) == 0 || len(in.Entries) > 2000 || len(in.Goal) > 4096 {
		return planFault("VALIDATION", "Supply a valid change and 1–2000 checklist entries.")
	}
	if (in.RepositoryID != "" || in.Digest != "") &&
		(!ValidRuntimeIdentifier(in.RepositoryID) || !ValidSHA256(in.Digest)) {
		return planFault("VALIDATION", "A bound import requires the repository ID and source SHA-256.")
	}
	all := map[string]codec.Entry{}
	for _, e := range in.Entries {
		if !ValidRuntimeIdentifier(e.Key) || strings.TrimSpace(e.Title) == "" || len(e.Title) > 4096 || !ValidSHA256(e.Fingerprint) {
			return planFault("VALIDATION", "Invalid checklist entry.")
		}
		if _, ok := all[e.Key]; ok {
			return planFault("CONFLICT", "Duplicate checklist identity.")
		}
		all[e.Key] = e
	}
	state := map[string]uint8{}
	var visit func(string) bool
	visit = func(key string) bool {
		if state[key] == 1 {
			return false
		}
		if state[key] == 2 {
			return true
		}
		entry, ok := all[key]
		if !ok {
			return false
		}
		state[key] = 1
		for _, dep := range entry.Dependencies {
			if allowCrossChange {
				if _, _, explicit := CrossChangePlanDependency(dep, in.Change); explicit {
					continue
				}
			}
			if !visit(dep) {
				return false
			}
		}
		state[key] = 2
		return true
	}
	for key := range all {
		if !visit(key) {
			return planFault("VALIDATION", "Dependencies must reference declared tasks and be acyclic.")
		}
	}
	return nil
}

// CrossChangePlanDependency splits an explicit prerequisite in another change.
func CrossChangePlanDependency(reference, currentChange string) (change, key string, valid bool) {
	change, key, explicit := strings.Cut(reference, "/")
	return change, key, explicit && change != currentChange && ValidRuntimeIdentifier(change) && ValidRuntimeIdentifier(key)
}

func ValidSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func planFault(code, message string) *TaskClaimError {
	return &TaskClaimError{Code: code, Message: message}
}
