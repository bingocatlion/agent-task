package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

type graphSelection struct {
	branch, commit, requestID string
}

func indexRepositoryGraph(ctx context.Context, client apiClient, ref hub.RepositoryRef, directory, remote string, selection graphSelection) (_ hub.GraphBuild, resultErr error) {
	var build hub.GraphBuild
	if ref.Project == "" || ref.RepositoryID == "" || remote == "" {
		return build, errors.New("index-graph requires a project, repository binding and Git remote name")
	}
	if directory == "" {
		directory = "."
	}
	if selection.commit != "" && (selection.branch == "" || selection.requestID == "") {
		return build, errors.New("-graph-commit requires -branch and -graph-request-id")
	}
	path := "/projects/" + url.PathEscape(ref.Project) + "/repositories/" + url.PathEscape(ref.RepositoryID)
	var binding hub.RepositoryBinding
	if err := client.call(ctx, http.MethodGet, path, nil, &binding); err != nil {
		return build, err
	}
	status := hub.GraphStatus{Branch: selection.branch, RemoteHead: selection.commit}
	if status.RemoteHead == "" {
		if err := client.call(ctx, http.MethodGet, path+"/graphs/status?branch="+url.QueryEscape(selection.branch), nil, &status); err != nil {
			return build, err
		}
	}
	if status.RemoteHead == "" {
		return build, errors.New("sync repository branches before preparing an index")
	}
	indexContext, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	rawRemote, err := checkoutGit(indexContext, directory, "remote", "get-url", "--", remote)
	if err != nil {
		return build, errors.New("could not read the selected Git remote from the workspace")
	}
	remoteURL := strings.TrimRight(rawRemote, "\r\n")
	actual, err := repoidentity.Remote(remoteURL)
	if err != nil || actual != binding.Remote {
		return build, errors.New("the selected Git remote does not match the Hub repository binding")
	}
	temporary, err := os.MkdirTemp("", "mantis-index-")
	if err != nil {
		return build, err
	}
	defer func() { _ = os.RemoveAll(temporary) }()
	root, err := graphCheckout(indexContext, directory, temporary, status, remoteURL, binding.Remote)
	if err != nil {
		return build, err
	}
	indexer := codeindex.CodeGraph{}
	profile, err := indexer.Profile(indexContext, root)
	if err != nil {
		return build, err
	}
	requestID := selection.requestID
	if requestID == "" {
		requestID = "prepare-" + rand.Text()
	}
	input := hub.GraphBuildInput{RepositoryRef: ref, Branch: status.Branch, ExpectedCommit: status.RemoteHead, Profile: profile, RequestID: requestID}
	defer func() {
		if resultErr != nil {
			resultErr = fmt.Errorf("index-graph (-branch %q -graph-commit %q -graph-request-id %q): %w",
				input.Branch, input.ExpectedCommit, input.RequestID, resultErr)
		}
	}()
	prepared := graphReceipt[hub.GraphBuild]{matches: func(got hub.GraphBuild) bool {
		return matchesGraphBuild(got, input, "") &&
			((got.State == "building" && got.SnapshotID == "") || (got.State == "ready" && storage.ValidRuntimeIdentifier(got.SnapshotID)))
	}}
	if err := client.postWithReceipt(ctx, "/graphs/builds", input, &prepared); err != nil {
		return build, err
	}
	build = prepared.value
	if build.State == "ready" {
		return build, nil
	}
	buildPath := path + "/graphs/builds/" + url.PathEscape(build.ID)
	artifact, err := indexer.Build(indexContext, root, build.Commit, profile)
	if err != nil {
		return build, errors.Join(err, reportGraphFailure(ctx, client, buildPath, build, "indexer_failed"))
	}
	raw, err := json.Marshal(artifact)
	if err != nil {
		return build, err
	}
	if len(raw) > codeindex.MaxArtifactBytes {
		return build, errors.Join(errors.New("normalized code graph exceeds the Hub artifact limit"),
			reportGraphFailure(ctx, client, buildPath, build, "invalid_artifact"))
	}
	digest := sha256.Sum256(raw)
	proof := hub.GraphArtifactInput{ContentSHA256: hex.EncodeToString(digest[:]), Artifact: raw, RequestID: "publish-" + build.ID}
	published := graphReceipt[hub.GraphPublication]{matches: func(got hub.GraphPublication) bool {
		snapshot := got.Snapshot
		return storage.ValidRuntimeIdentifier(snapshot.ID) && snapshot.Commit == build.Commit && snapshot.Profile == profile &&
			snapshot.ContentSHA256 == proof.ContentSHA256 && snapshot.ContentBytes == int64(len(proof.Artifact))
	}}
	if err := client.postWithReceipt(ctx, buildPath+"/publish", proof, &published); err != nil {
		return build, err
	}
	build.State, build.SnapshotID = "ready", published.value.Snapshot.ID
	return build, nil
}

func reportGraphFailure(ctx context.Context, client apiClient, buildPath string, build hub.GraphBuild, code string) error {
	reportContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	expected := build.GraphBuildInput
	expected.ExpectedCommit = build.Commit
	receipt := graphReceipt[hub.GraphBuild]{matches: func(got hub.GraphBuild) bool {
		return matchesGraphBuild(got, expected, build.ID) &&
			((got.State == "failed" && got.SnapshotID == "" && got.FailureCode != "") ||
				(got.State == "ready" && storage.ValidRuntimeIdentifier(got.SnapshotID)))
	}}
	return client.postWithReceipt(reportContext, buildPath+"/fail", hub.GraphBuildFailure{Code: code, RequestID: "fail-" + build.ID}, &receipt)
}

func matchesGraphBuild(got hub.GraphBuild, expected hub.GraphBuildInput, id string) bool {
	return storage.ValidRuntimeIdentifier(got.ID) && (id == "" || got.ID == id) && got.RepositoryRef == expected.RepositoryRef &&
		got.Branch == expected.Branch && got.Commit == expected.ExpectedCommit && got.Profile == expected.Profile
}

// Decode each response into a fresh value. An invalid acknowledgment is an
// ambiguous outcome, so postWithReceipt retries it with the original input.
type graphReceipt[T any] struct {
	value   T
	matches func(T) bool
}

func (receipt *graphReceipt[T]) UnmarshalJSON(raw []byte) error {
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	if !receipt.matches(value) {
		return errors.New("Hub returned a graph receipt that does not match the original request")
	}
	receipt.value = value
	return nil
}

// graphCheckout uses a scratch clone with an alternate object store. No refs,
// index entries or working files in the user's repository are modified.
func graphCheckout(ctx context.Context, directory, temporary string, status hub.GraphStatus, remoteURL, binding string) (string, error) {
	commit := status.RemoteHead
	if len(commit) != 40 && len(commit) != 64 {
		return "", errors.New("expected a full Git commit ID")
	}
	if _, err := hex.DecodeString(commit); err != nil {
		return "", errors.New("expected a full Git commit ID")
	}
	origin, err := checkoutGit(ctx, directory, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", errors.New("index-graph requires a Git working directory")
	}
	root := filepath.Join(temporary, "checkout")
	if _, err := isolatedGraphGit(ctx, temporary, "clone", "--quiet", "--shared", "--no-checkout", "--template=", "--",
		strings.TrimRight(origin, "\r\n"), root); err != nil {
		return "", errors.New("could not clone the local repository for isolated indexing")
	}
	if _, err := isolatedGraphGit(ctx, root, "cat-file", "-e", commit+"^{commit}"); err != nil {
		if err := fetchGraphCommit(ctx, root, status, remoteURL, binding); err != nil {
			return "", err
		}
	}
	if _, err := isolatedGraphGit(ctx, root, "checkout", "--quiet", "--detach", "--no-recurse-submodules", commit, "--"); err != nil {
		return "", errors.New("could not check out the observed commit for indexing")
	}
	index, err := isolatedGraphGit(ctx, root, "ls-files", "--stage", "-z")
	if err != nil {
		return "", errors.New("could not validate the isolated Git checkout")
	}
	if err := removeIndexedSymlinks(root, index); err != nil {
		return "", err
	}
	if err := os.RemoveAll(filepath.Join(root, ".codegraph")); err != nil {
		return "", err
	}
	return root, nil
}

func fetchGraphCommit(ctx context.Context, root string, status hub.GraphStatus, remoteURL, binding string) error {
	const name = "mantis-index-source"
	if _, err := isolatedGraphGit(ctx, root, "check-ref-format", "refs/heads/"+status.Branch); err != nil {
		return errors.New("invalid remote graph branch")
	}
	if _, err := isolatedGraphGit(ctx, root, "remote", "add", name, remoteURL); err != nil {
		return errors.New("could not configure the isolated Git source")
	}
	effective, err := checkoutGit(ctx, root, "remote", "get-url", "--", name)
	if err != nil {
		return errors.New("could not verify the isolated Git source")
	}
	actual, err := repoidentity.Remote(strings.TrimRight(effective, "\r\n"))
	if err != nil || actual != binding {
		return errors.New("the isolated Git source differs from the bound repository")
	}
	if err := gitRepositoryRead(ctx, root, "-c", "core.hooksPath="+os.DevNull, "fetch",
		"--quiet", "--depth=1", "--no-tags", "--no-recurse-submodules", "--", name, "refs/heads/"+status.Branch).Run(); err != nil {
		return errors.New("could not fetch the observed branch for graph indexing")
	}
	resolved, err := isolatedGraphGit(ctx, root, "rev-parse", "--verify", "FETCH_HEAD^{commit}")
	if err != nil || strings.TrimSpace(resolved) != status.RemoteHead {
		return errors.New("the fetched branch advanced after observation. Refresh branch inventory and retry")
	}
	return nil
}

func isolatedGraphGit(ctx context.Context, directory string, args ...string) (string, error) {
	configuration := []string{"-c", "core.hooksPath=" + os.DevNull, "-c", "core.symlinks=false"}
	cmd := checkoutGitCommand(ctx, directory, append(configuration, args...)...)
	cmd.Env = append(cmd.Env, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
		"GIT_ATTR_NOSYSTEM=1", "GIT_NO_LAZY_FETCH=1")
	output, err := cmd.Output()
	return string(output), err
}

func removeIndexedSymlinks(root, index string) error {
	for record := range strings.SplitSeq(index, "\x00") {
		if !strings.HasPrefix(record, "120000 ") {
			continue
		}
		_, rel, ok := strings.Cut(record, "\t")
		if !ok || !codeindex.RelativePath(rel) {
			return errors.New("invalid Git symlink location in the isolated checkout")
		}
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
			return err
		}
	}
	return nil
}

type graphSyncResult struct {
	Inventory hub.BranchInventory `json:"inventory"`
	Graph     *hub.GraphBuild     `json:"graph,omitempty"`
}

func syncRepositoryGraph(ctx context.Context, client apiClient, ref hub.RepositoryRef, directory, remote string, indexDefault bool, watch time.Duration) error {
	if watch < 0 {
		return errors.New("branch synchronization interval must be positive")
	}
	for {
		inventory, err := observeAndSyncBranches(ctx, client, ref, directory, remote)
		result := graphSyncResult{Inventory: inventory}
		if err == nil && indexDefault && inventory.DefaultBranch != "" {
			var status hub.GraphStatus
			path := "/projects/" + url.PathEscape(ref.Project) + "/repositories/" + url.PathEscape(ref.RepositoryID)
			err = client.call(ctx, http.MethodGet, path+"/graphs/status", nil, &status)
			if err == nil && (status.State != "ready" || status.Stale) {
				build, buildErr := indexRepositoryGraph(ctx, client, ref, directory, remote, graphSelection{})
				err = buildErr
				if err == nil {
					result.Graph = &build
				}
			}
		}
		if err == nil {
			if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
				return err
			}
		} else if watch == 0 {
			return err
		} else {
			slog.Warn("repository graph synchronization will retry", "error", err)
		}
		if watch == 0 {
			return nil
		}
		timer := time.NewTimer(watch)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
