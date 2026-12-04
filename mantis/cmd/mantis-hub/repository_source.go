package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/repoidentity"
)

// checkPendingSource rejects mixed reports and ties the file selected by the
// operator to the immutable source recorded for the approved change.
func checkPendingSource(ctx context.Context, file string, pending []hub.PendingTask) (*hub.PlanSource, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	origin := pending[0].Source
	for _, item := range pending[1:] {
		if (origin == nil) != (item.Source == nil) || origin != nil && *origin != *item.Source {
			return nil, errors.New("approved entries disagree about their repository and source file")
		}
	}
	if origin != nil {
		if err := checkCheckoutSource(ctx, file, *origin); err != nil {
			return nil, err
		}
	}
	return origin, nil
}

// checkCheckoutSource uses only local Git metadata. A matching checklist in a
// different checkout or at a different path cannot consume the acknowledgement.
func checkCheckoutSource(ctx context.Context, file string, origin hub.PlanSource) error {
	info, err := os.Lstat(file)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("bound tasks.md must be a regular file")
	}
	absolute, err := filepath.Abs(file)
	if err != nil {
		return err
	}
	absolute, err = filepath.EvalSymlinks(absolute)
	if err != nil {
		return err
	}
	root, err := checkoutGit(ctx, filepath.Dir(absolute), "rev-parse", "--show-toplevel")
	if err != nil {
		return errors.New("bound tasks.md must be inside a Git worktree")
	}
	canonical, err := filepath.EvalSymlinks(strings.TrimRight(root, "\r\n"))
	if err != nil {
		return errors.New("could not resolve the Git worktree")
	}
	relative, err := filepath.Rel(canonical, absolute)
	if err != nil || filepath.ToSlash(relative) != origin.Path {
		return fmt.Errorf("bound tasks.md must be at %s in the Git worktree", origin.Path)
	}
	config, err := checkoutGit(ctx, canonical, "config", "--local", "--null", "--get-regexp", "^remote\\..*\\.url$")
	if err != nil {
		return errors.New("bound tasks.md requires a matching Git remote")
	}
	for _, entry := range strings.Split(config, "\x00") {
		_, remote, found := strings.Cut(entry, "\n")
		if !found {
			continue
		}
		if normalized, err := repoidentity.Remote(remote); err == nil && normalized == origin.Remote {
			return nil
		}
	}
	return errors.New("the tasks.md worktree has a different Git repository")
}

// checkoutGit prevents a Git environment override from inspecting some other
// repository and omits stderr, which may contain credentials in configuration.
func checkoutGit(ctx context.Context, directory string, args ...string) (string, error) {
	out, err := checkoutGitCommand(ctx, directory, args...).Output()
	return string(out), err
}

func checkoutGitCommand(ctx context.Context, directory string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", directory}, args...)...)
	cmd.Env = []string{}
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GIT_") && !strings.HasPrefix(entry, "MANTIS_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	return cmd
}

// boundImportSource checks the requested checkout before importing its tasks.
func boundImportSource(ctx context.Context, c apiClient, file string, input *hub.ImportInput, repository string, data []byte) error {
	var binding hub.RepositoryBinding
	path := "/projects/" + url.PathEscape(input.Project) + "/repositories/" + url.PathEscape(repository)
	if err := c.call(ctx, http.MethodGet, path, nil, &binding); err != nil {
		return err
	}
	if binding.ID != repository || binding.Project != input.Project || !repoidentity.OpenSpecRoot(binding.OpenSpecRoot) {
		return errors.New("Hub returned an invalid repository binding")
	}
	origin := hub.PlanSource{
		RepositoryID: binding.ID, Remote: binding.Remote, Path: repoidentity.ChecklistPath(binding.OpenSpecRoot, input.Change),
	}
	if err := checkCheckoutSource(ctx, file, origin); err != nil {
		return err
	}
	input.RepositoryID = binding.ID
	input.SourceSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
	return nil
}

// bindSyncReport attaches the verified source identity to the durable receipt.
func bindSyncReport(report hub.SyncInput, origin *hub.PlanSource) hub.SyncInput {
	if origin != nil {
		report.RepositoryID = origin.RepositoryID
		report.SourcePath = origin.Path
	}
	return report
}
