// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// RepositoryRef selects a Git repository already bound to this project.
type RepositoryRef struct {
	Project      string `json:"project"`
	RepositoryID string `json:"repository_id"`
}

type RepositoryBranch struct {
	Name   string `json:"name"`
	Commit string `json:"commit"`
}

type RuntimeRepositoryRef struct {
	ProjectKey
	RepositoryID string
}

type RuntimeBranchInventory struct {
	Version       int64
	DefaultBranch string
	Branches      []RepositoryBranch
	ObservedAt    *time.Time
}

type RuntimeRefPolicy struct {
	Version int64
	Mode    string
	Grants  map[string][]string
}

// ValidateRuntimeRefPolicy checks policy mode, expected version and grant syntax.
func ValidateRuntimeRefPolicy(policy RuntimeRefPolicy) error {
	if policy.Version < 0 || (policy.Mode != "project" && policy.Mode != "restricted") ||
		(policy.Mode == "project" && len(policy.Grants) != 0) {
		return &TaskClaimError{Code: "VALIDATION", Message: "Expected policy version and mode project or restricted are required. Grants apply to restricted mode only."}
	}
	for agent, branches := range policy.Grants {
		if !runtimeIdentifier.MatchString(agent) || len(branches) == 0 {
			return &TaskClaimError{Code: "VALIDATION", Message: "Each grant requires an Agent ID and at least one branch."}
		}
		names := make(map[string]bool, len(branches))
		for _, name := range branches {
			if !ValidRepositoryBranch(name) || names[name] {
				return &TaskClaimError{Code: "VALIDATION", Message: "Granted branch names must be valid and unique per Agent."}
			}
			names[name] = true
		}
	}
	return nil
}

// NormalizeBranchObservation validates a complete snapshot and orders it by branch name.
func NormalizeBranchObservation(expected int64, defaultBranch string, branches []RepositoryBranch) ([]RepositoryBranch, []byte, error) {
	if expected < 0 || branches == nil {
		return nil, nil, &TaskClaimError{Code: "VALIDATION", Message: "An expected version and a complete branches array are required."}
	}
	names := make(map[string]struct{}, len(branches))
	for _, branch := range branches {
		if !ValidRepositoryBranch(branch.Name) || !ValidRepositoryCommit(branch.Commit) {
			return nil, nil, &TaskClaimError{Code: "VALIDATION", Message: "Branch names and full Git commit IDs must be valid."}
		}
		if _, exists := names[branch.Name]; exists {
			return nil, nil, &TaskClaimError{Code: "VALIDATION", Message: "Branch names must be unique within the inventory."}
		}
		names[branch.Name] = struct{}{}
	}
	if _, exists := names[defaultBranch]; defaultBranch != "" && !exists {
		return nil, nil, &TaskClaimError{Code: "VALIDATION", Message: "A declared default branch must be present in the complete inventory."}
	}
	ordered := slices.Clone(branches)
	slices.SortFunc(ordered, func(a, b RepositoryBranch) int { return strings.Compare(a.Name, b.Name) })
	body, err := json.Marshal(ordered)
	if err == nil && len(body) > 3<<20 {
		err = &TaskClaimError{Code: "VALIDATION", Message: "The full branch inventory exceeds three MiB."}
	}
	return ordered, body, err
}

func ValidRepositoryCommit(commit string) bool {
	if len(commit) != 40 && len(commit) != 64 {
		return false
	}
	_, err := hex.DecodeString(commit)
	return err == nil && commit == strings.ToLower(commit) && strings.Trim(commit, "0") != ""
}

func ValidRepositoryBranch(name string) bool {
	if name == "" || !utf8.ValidString(name) || strings.HasSuffix(name, ".") ||
		strings.Contains(name, "..") || strings.Contains(name, "@{") ||
		strings.ContainsAny(name, " ~^:?*[\\") {
		return false
	}
	for _, character := range name {
		if character < 32 || character == 127 {
			return false
		}
	}
	for component := range strings.SplitSeq(name, "/") {
		if component == "" || strings.HasPrefix(component, ".") || strings.HasSuffix(component, ".lock") {
			return false
		}
	}
	return true
}
