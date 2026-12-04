// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/repoidentity"
)

const (
	ruleBlockBegin = "<!-- hub:begin"
	ruleBlockEnd   = "<!-- hub:end -->"
	cursorPrelude  = "---\ndescription: Mantis project rules\nalwaysApply: true\n---\n\n"
	maxRuleFile    = 4 << 20
)

var ruleBlockHeader = regexp.MustCompile(`^<!-- hub:begin project=([A-Za-z0-9][A-Za-z0-9_.-]{0,127}) rules_digest=([a-f0-9]{64}) content_sha256=([a-f0-9]{64}) -->$`)

type ruleSyncView struct {
	Filename       string              `json:"filename"`
	State          string              `json:"state"`
	LocalDigest    string              `json:"local_digest,omitempty"`
	HubDigest      string              `json:"hub_digest"`
	Before         string              `json:"before,omitempty"`
	After          string              `json:"after,omitempty"`
	Changed        bool                `json:"changed,omitempty"`
	ManifestDigest string              `json:"manifest_digest,omitempty"`
	Files          []ruleSyncView      `json:"files,omitempty"`
	HubStatus      *hub.RuleSyncStatus `json:"hub_status,omitempty"`
}

type ruleFilePlan struct {
	ruleSyncView
	info                        os.FileInfo
	createMode                  os.FileMode
	original, updated           string
	previousBlock, desiredBlock string
	remove, protected           bool
}

func managedRuleCommand(ctx context.Context, c apiClient, operation string, in hub.RuleQuery, directory, remote, machine string, force bool) (ruleSyncView, error) {
	if directory == "" {
		directory = "."
	}
	if in.RepositoryID != "" {
		var err error
		directory, err = ruleCheckoutRoot(ctx, c, in, directory, remote)
		if err != nil {
			return ruleSyncView{}, err
		}
	}
	if in.Target == "" {
		in.Target = "codex"
	}
	filenames := map[string]string{"codex": "AGENTS.md", "claude": "CLAUDE.md", "cursor": ".cursor/rules/mantis.mdc"}
	filename, ok := filenames[in.Target]
	if !ok {
		return ruleSyncView{}, errors.New("select codex, claude, or cursor")
	}
	var rules hub.EffectiveRules
	in.Format = "files"
	if err := c.call(ctx, http.MethodPost, "/rules/resolve", in, &rules); err != nil {
		return ruleSyncView{}, err
	}
	main, additional, err := validateRuleManifest(in.Target, filename, rules)
	if err != nil {
		return ruleSyncView{}, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return ruleSyncView{}, err
	}
	defer func() { _ = root.Close() }()
	plans, err := inspectWorkspaceRules(root, in, main, additional)
	if err != nil {
		return ruleSyncView{}, err
	}
	if operation == "rules-diff" {
		return applyRulePlans(root, operation, plans, rules.Digest, force)
	}
	status, err := workspaceSyncStatus(ctx, c, root, in, machine, rules.Digest)
	if err != nil {
		return combinedRuleSyncView(plans, rules.Digest), err
	}
	view, err := applyRulePlans(root, operation, plans, rules.Digest, force)
	view.HubStatus = &status
	if err != nil || operation != "rules-sync" {
		return view, err
	}
	if err := verifyWorkspaceRules(root, in, main, additional); err != nil {
		return view, err
	}
	if !status.CanReport {
		return view, nil
	}
	if !view.Changed && status.State == "current" && status.Receipt != nil {
		return view, nil
	}
	receipt, err := reportInstalledRules(ctx, c, status, rules.Digest)
	if err != nil {
		return view, fmt.Errorf("verified workspace files are installed, but Hub confirmation failed: %w", err)
	}
	status.Receipt, status.State = &receipt, "current"
	return view, nil
}

func inspectWorkspaceRules(root *os.Root, in hub.RuleQuery, main hub.RuleOutputFile, additional []hub.RuleOutputFile) ([]ruleFilePlan, error) {
	plan, err := planManagedRule(root, in, hub.EffectiveRules{Filename: main.Filename, Content: main.Content, Digest: main.Digest})
	if err != nil {
		return nil, err
	}
	sidecars, err := planRuleSidecars(root, in, additional)
	if err != nil {
		return nil, err
	}
	return append([]ruleFilePlan{plan}, sidecars...), nil
}

func verifyWorkspaceRules(root *os.Root, in hub.RuleQuery, main hub.RuleOutputFile, additional []hub.RuleOutputFile) error {
	plans, err := inspectWorkspaceRules(root, in, main, additional)
	if err != nil {
		return err
	}
	for _, plan := range plans {
		if plan.State != "current" {
			return fmt.Errorf("managed rule file changed during sync in %s; inspect rules-status", plan.Filename)
		}
	}
	return nil
}

func applyRulePlans(root *os.Root, operation string, plans []ruleFilePlan, manifestDigest string, force bool) (ruleSyncView, error) {
	switch operation {
	case "rules-diff":
		for i := range plans {
			plan := &plans[i]
			if plan.State != "current" {
				plan.Before, plan.After = plan.previousBlock, plan.desiredBlock
			}
		}
	case "rules-sync":
		for _, plan := range plans {
			if plan.State == "conflict" && (!force || plan.protected) {
				return combinedRuleSyncView(plans, manifestDigest), fmt.Errorf("managed rule block was edited or the path is unowned in %s; inspect rules-diff", plan.Filename)
			}
		}
		// Write replacement sidecars before changing the root rule, then retire
		// old files. If a later filesystem change fails, a retry can finish it.
		for _, i := range ruleWriteOrder(plans) {
			plan := &plans[i]
			if plan.State == "current" {
				continue
			}
			if err := plan.apply(root); err != nil {
				return combinedRuleSyncView(plans, manifestDigest), fmt.Errorf("%s: %w", plan.Filename, err)
			}
			plan.State, plan.LocalDigest, plan.Changed = "current", plan.HubDigest, true
			if plan.remove {
				plan.State = "removed"
			}
		}
	}
	return combinedRuleSyncView(plans, manifestDigest), nil
}

func ruleWriteOrder(plans []ruleFilePlan) []int {
	order := make([]int, 0, len(plans))
	for i := 1; i < len(plans); i++ {
		if !plans[i].remove {
			order = append(order, i)
		}
	}
	order = append(order, 0)
	for i := 1; i < len(plans); i++ {
		if plans[i].remove {
			order = append(order, i)
		}
	}
	return order
}

func combinedRuleSyncView(plans []ruleFilePlan, digest string) ruleSyncView {
	out := plans[0].ruleSyncView
	out.ManifestDigest = digest
	if len(plans) > 1 {
		priority := map[string]int{"conflict": 4, "missing": 3, "out_of_date": 2, "obsolete": 1}
		for _, plan := range plans {
			out.Files = append(out.Files, plan.ruleSyncView)
			if priority[plan.State] > priority[out.State] {
				out.State = plan.State
			}
			out.Changed = out.Changed || plan.Changed
		}
	}
	return out
}

func ruleCheckoutRoot(ctx context.Context, c apiClient, in hub.RuleQuery, directory, remote string) (string, error) {
	var binding hub.RepositoryBinding
	path := "/projects/" + url.PathEscape(in.Project) + "/repositories/" + url.PathEscape(in.RepositoryID)
	if err := c.call(ctx, http.MethodGet, path, nil, &binding); err != nil {
		return "", err
	}
	root, err := checkoutGit(ctx, directory, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", errors.New("repository rules require a Git worktree")
	}
	raw, err := checkoutGit(ctx, directory, "remote", "get-url", "--", remote)
	if err != nil {
		return "", errors.New("repository rules require the selected Git remote")
	}
	normalized, err := repoidentity.Remote(strings.TrimRight(raw, "\r\n"))
	if err != nil || normalized != binding.Remote {
		return "", errors.New("the selected Git remote does not match the Hub repository binding")
	}
	return strings.TrimRight(root, "\r\n"), nil
}

func planManagedRule(root *os.Root, in hub.RuleQuery, rules hub.EffectiveRules) (ruleFilePlan, error) {
	plan := ruleFilePlan{ruleSyncView: ruleSyncView{Filename: rules.Filename, HubDigest: rules.Digest, State: "missing"}}
	name := filepath.FromSlash(plan.Filename)
	var err error
	plan.info, plan.original, err = readManagedRuleFile(root, name)
	if err != nil {
		return plan, err
	}
	start, end, oldBody, oldDigest, oldHash, err := locateManagedRuleBlock(plan.original, in.Project)
	if err != nil {
		return plan, err
	}
	body, prelude := rules.Content, ""
	if in.Target == "cursor" {
		var ok bool
		body, ok = strings.CutPrefix(body, cursorPrelude)
		if !ok {
			return plan, errors.New("Hub returned invalid Cursor rule front matter")
		}
		if !strings.HasPrefix(strings.ReplaceAll(plan.original, "\r\n", "\n"), "---\n") {
			prelude = cursorPrelude
		}
	}
	if strings.Contains(body, ruleBlockBegin) || strings.Contains(body, ruleBlockEnd) {
		return plan, errors.New("rendered rules contain a managed block marker")
	}
	newline := ruleLineEnding(plan.original)
	body = strings.TrimRight(strings.ReplaceAll(body, "\r\n", "\n"), "\n")
	if body != "" {
		body = strings.ReplaceAll(body+"\n", "\n", newline)
	}
	marker := fmt.Sprintf("%s project=%s rules_digest=%s content_sha256=%s -->%s", ruleBlockBegin, in.Project, rules.Digest, ruleChecksum(body), newline)
	block := marker + body + ruleBlockEnd + newline
	plan.previousBlock, plan.desiredBlock = oldBody, body
	if oldDigest == "" {
		before := plan.original
		if before != "" && !strings.HasSuffix(before, "\n") {
			before += newline
		}
		plan.updated = strings.ReplaceAll(prelude, "\n", newline) + before + block
	} else {
		plan.LocalDigest = oldDigest
		plan.updated = plan.original[:start] + block + plan.original[end:]
		switch {
		case ruleChecksum(oldBody) != oldHash:
			plan.State = "conflict"
		case plan.updated == plan.original:
			plan.State = "current"
		default:
			plan.State = "out_of_date"
		}
	}
	if len(plan.updated) > maxRuleFile {
		return plan, errors.New("updated rule file would exceed four MiB")
	}
	return plan, nil
}

func ruleLineEnding(text string) string {
	if first := strings.IndexByte(text, '\n'); first > 0 && text[first-1] == '\r' {
		return "\r\n"
	}
	return "\n"
}

func locateManagedRuleBlock(source, project string) (start, end int, body, digest, checksum string, err error) {
	start = strings.Index(source, ruleBlockBegin)
	stop := strings.Index(source, ruleBlockEnd)
	if start < 0 && stop < 0 {
		return 0, 0, "", "", "", nil
	}
	if start < 0 || stop <= start || (start > 0 && source[start-1] != '\n') || source[stop-1] != '\n' ||
		strings.Count(source, ruleBlockBegin) != 1 || strings.Count(source, ruleBlockEnd) != 1 {
		return 0, 0, "", "", "", errors.New("invalid or duplicate managed rule block markers")
	}
	beforeBody := strings.IndexByte(source[start:stop], '\n')
	if beforeBody < 0 {
		return 0, 0, "", "", "", errors.New("managed rule block header must end on its own line")
	}
	beforeBody += start
	marker := ruleBlockHeader.FindStringSubmatch(strings.TrimSuffix(source[start:beforeBody], "\r"))
	if len(marker) != 4 || marker[1] != project {
		return 0, 0, "", "", "", errors.New("rule block header is invalid or belongs to a different project")
	}
	end = stop + len(ruleBlockEnd)
	switch {
	case strings.HasPrefix(source[end:], "\r\n"):
		end += 2
	case strings.HasPrefix(source[end:], "\n"):
		end++
	case end != len(source):
		return 0, 0, "", "", "", errors.New("managed rule end marker must occupy its own line")
	}
	return start, end, source[beforeBody+1 : stop], marker[2], marker[3], nil
}

func readManagedRuleFile(root *os.Root, path string) (os.FileInfo, string, error) {
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	if !info.Mode().IsRegular() || info.Size() > maxRuleFile {
		return nil, "", errors.New("rule path must be a regular file no larger than four MiB")
	}
	file, err := root.Open(path)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = file.Close() }()
	opened, err := file.Stat()
	if err != nil {
		return nil, "", err
	}
	if !os.SameFile(info, opened) {
		return nil, "", errors.New("rule file was replaced while opening it")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxRuleFile+1))
	if len(data) > maxRuleFile {
		return nil, "", errors.New("rule file exceeds four MiB")
	}
	return info, string(data), err
}

func (p ruleFilePlan) apply(root *os.Root) error {
	name := filepath.FromSlash(p.Filename)
	if p.remove {
		if err := p.verifyUnchanged(root, name); err != nil {
			return err
		}
		return root.Remove(name)
	}
	parent := filepath.Dir(name)
	if err := root.MkdirAll(parent, 0755); err != nil {
		return err
	}
	temp := filepath.Join(parent, ".mantis-rules-"+rand.Text())
	file, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(temp) }()
	defer func() { _ = file.Close() }()
	mode := os.FileMode(0644)
	if p.info != nil {
		mode = p.info.Mode().Perm()
	} else if p.createMode != 0 {
		mode = p.createMode
	}
	if err := file.Chmod(mode); err != nil {
		return err
	}
	if _, err := file.WriteString(p.updated); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if p.info == nil {
		// A hard link preserves an independently created file between preview and write.
		return root.Link(temp, name)
	}
	if err := p.verifyUnchanged(root, name); err != nil {
		return err
	}
	return root.Rename(temp, name)
}

func (p ruleFilePlan) verifyUnchanged(root *os.Root, name string) error {
	current, contents, err := readManagedRuleFile(root, name)
	if err != nil {
		return err
	}
	if current == nil || !os.SameFile(p.info, current) || current.Mode().Perm() != p.info.Mode().Perm() || contents != p.original {
		return errors.New("rule file changed while preparing the update; re-run rules-diff")
	}
	return nil
}

func ruleChecksum(body string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
}
