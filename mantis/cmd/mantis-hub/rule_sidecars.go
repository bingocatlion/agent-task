// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"mantis.local/mantis/hub"
)

const sidecarMarker = "<!-- hub:managed"

var (
	sidecarName   = regexp.MustCompile(`^mantis-[0-9a-f]{64}\.(md|mdc)$`)
	sidecarRecord = regexp.MustCompile(`^<!-- hub:managed project=([A-Za-z0-9][A-Za-z0-9_.-]{0,127}) content_sha256=([a-f0-9]{64}) -->$`)
)

func nativeRuleDirectory(target string) string {
	switch target {
	case "claude":
		return ".claude/rules"
	case "cursor":
		return ".cursor/rules"
	default:
		return ""
	}
}

func validSidecarPath(target, filename string) bool {
	if target == "claude" && filename == ".hub/rules/claude.md" {
		return true
	}
	directory := nativeRuleDirectory(target)
	if directory == "" || path.Dir(filename) != directory || !sidecarName.MatchString(path.Base(filename)) {
		return false
	}
	return target == "claude" && path.Ext(filename) == ".md" || target == "cursor" && path.Ext(filename) == ".mdc"
}

func validateRuleManifest(target, filename string, rules hub.EffectiveRules) (hub.RuleOutputFile, []hub.RuleOutputFile, error) {
	if rules.Filename != filename || len(rules.Files) == 0 || hub.RuleFilesDigest(rules.Files) != rules.Digest {
		return hub.RuleOutputFile{}, nil, errors.New("Hub returned an invalid rule file manifest")
	}
	seen := make(map[string]bool, len(rules.Files))
	var main hub.RuleOutputFile
	var sidecars []hub.RuleOutputFile
	for _, file := range rules.Files {
		if seen[file.Filename] || ruleChecksum(file.Content) != file.Digest {
			return hub.RuleOutputFile{}, nil, errors.New("Hub returned a duplicate path or invalid rule file checksum")
		}
		seen[file.Filename] = true
		if file.Filename == filename {
			main = file
			continue
		}
		if !validSidecarPath(target, file.Filename) {
			return hub.RuleOutputFile{}, nil, errors.New("Hub returned an unexpected native rule file path")
		}
		sidecars = append(sidecars, file)
	}
	if main.Filename == "" || main.Content != rules.Content {
		return hub.RuleOutputFile{}, nil, errors.New("Hub returned an inconsistent root rule file")
	}
	slices.SortFunc(sidecars, func(a, b hub.RuleOutputFile) int { return strings.Compare(a.Filename, b.Filename) })
	return main, sidecars, nil
}

func planRuleSidecars(root *os.Root, in hub.RuleQuery, files []hub.RuleOutputFile) ([]ruleFilePlan, error) {
	var plans []ruleFilePlan
	desired := map[string]bool{}
	for _, file := range files {
		if !strings.HasSuffix(file.Content, "\n") || strings.Contains(file.Content, sidecarMarker) ||
			strings.Contains(file.Content, ruleBlockBegin) || strings.Contains(file.Content, ruleBlockEnd) {
			return nil, errors.New("Hub returned invalid managed native rule content")
		}
		desired[file.Filename] = true
		plan, err := planRuleSidecar(root, in.Project, file)
		if err != nil {
			return nil, err
		}
		plans = append(plans, plan)
	}
	existing, err := findRuleSidecars(root, in.Target)
	if err != nil {
		return nil, err
	}
	for _, filename := range existing {
		if desired[filename] {
			continue
		}
		plan, err := planRuleSidecar(root, in.Project, hub.RuleOutputFile{Filename: filename})
		if err != nil {
			return nil, err
		}
		if plan.remove {
			plans = append(plans, plan)
		}
	}
	return plans, nil
}

func findRuleSidecars(root *os.Root, target string) ([]string, error) {
	directory := nativeRuleDirectory(target)
	if directory == "" {
		return nil, nil
	}
	var paths []string
	if target == "claude" {
		const imported = ".hub/rules/claude.md"
		info, err := root.Lstat(filepath.FromSlash(imported))
		switch {
		case err == nil && info.Mode().IsRegular():
			paths = append(paths, imported)
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return nil, err
		}
	}
	dir, err := root.Open(filepath.FromSlash(directory))
	if errors.Is(err, os.ErrNotExist) {
		return paths, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		filename := directory + "/" + entry.Name()
		if entry.Type().IsRegular() && validSidecarPath(target, filename) {
			paths = append(paths, filename)
		}
	}
	slices.Sort(paths)
	return paths, nil
}

func planRuleSidecar(root *os.Root, project string, file hub.RuleOutputFile) (ruleFilePlan, error) {
	view := ruleSyncView{Filename: file.Filename, HubDigest: file.Digest, State: "missing"}
	info, original, err := readManagedRuleFile(root, filepath.FromSlash(file.Filename))
	if err != nil {
		return ruleFilePlan{}, err
	}
	plan := ruleFilePlan{ruleSyncView: view, info: info, original: original}
	body, projectOwner, checksum, complete := inspectSidecar(original)
	if info != nil && projectOwner == project {
		plan.LocalDigest, plan.previousBlock = checksum, body
	}
	if file.Digest == "" {
		if info == nil || projectOwner != project {
			return plan, nil
		}
		plan.remove, plan.State = true, "obsolete"
		if !complete || sidecarChecksum(body) != checksum {
			plan.State = "conflict"
			plan.previousBlock = original
		}
		return plan, nil
	}
	// Git may change native rule files to CRLF on checkout. The ownership
	// checksum ignores that translation and the writer keeps the local style.
	eol := ruleLineEnding(original)
	plan.desiredBlock = strings.ReplaceAll(strings.ReplaceAll(file.Content, "\r\n", "\n"), "\n", eol)
	plan.updated = plan.desiredBlock + fmt.Sprintf("%s project=%s content_sha256=%s -->%s", sidecarMarker, project, sidecarChecksum(file.Content), eol)
	if len(plan.updated) > maxRuleFile {
		return ruleFilePlan{}, errors.New("managed native rule would exceed four MiB")
	}
	switch {
	case info == nil:
	case projectOwner != project:
		plan.State, plan.protected, plan.previousBlock = "conflict", true, original
	case !complete || sidecarChecksum(body) != checksum:
		plan.State, plan.previousBlock = "conflict", original
	case plan.updated == original:
		plan.State = "current"
	default:
		plan.State = "out_of_date"
	}
	return plan, nil
}

func inspectSidecar(original string) (body, project, checksum string, complete bool) {
	offset := strings.Index(original, sidecarMarker)
	if offset <= 0 || original[offset-1] != '\n' {
		return "", "", "", false
	}
	line, after, found := strings.Cut(original[offset:], "\n")
	match := sidecarRecord.FindStringSubmatch(strings.TrimSuffix(line, "\r"))
	if len(match) != 3 {
		return "", "", "", false
	}
	return original[:offset], match[1], match[2], found && after == ""
}

func sidecarChecksum(text string) string {
	return ruleChecksum(strings.ReplaceAll(text, "\r\n", "\n"))
}
