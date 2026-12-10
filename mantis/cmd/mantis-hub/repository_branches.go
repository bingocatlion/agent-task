package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

func observeAndSyncBranches(ctx context.Context, client apiClient, ref hub.RepositoryRef, directory, remote string) (hub.BranchInventory, error) {
	var latest hub.BranchInventory
	if ref.Project == "" || ref.RepositoryID == "" || remote == "" {
		return latest, errors.New("sync-branches requires a project, repository binding and Git remote name")
	}
	if directory == "" {
		directory = "."
	}
	path := "/projects/" + url.PathEscape(ref.Project) + "/repositories/" + url.PathEscape(ref.RepositoryID)
	var binding hub.RepositoryBinding
	if err := client.call(ctx, http.MethodGet, path, nil, &binding); err != nil {
		return latest, err
	}
	// Read the version before asking Git. A slower fetch must never undo a
	// newer observation another client has already published.
	if err := client.call(ctx, http.MethodGet, path+"/branches", nil, &latest); err != nil {
		return latest, err
	}
	ctxGit, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	configuredURL, err := checkoutGit(ctxGit, directory, "remote", "get-url", "--", remote)
	if err != nil {
		return latest, errors.New("the selected Git remote could not be read from this workspace")
	}
	actual, err := repoidentity.Remote(strings.TrimRight(configuredURL, "\r\n"))
	if err != nil || actual != binding.Remote {
		return latest, errors.New("the selected Git remote does not match the Hub repository binding")
	}
	raw, err := readBranchRefs(ctxGit, directory, remote)
	if err != nil {
		return latest, err
	}
	observation, err := parseBranchRefs(raw)
	if err != nil {
		return latest, err
	}
	version := latest.Version
	observation.RepositoryRef, observation.ExpectedVersion = ref, &version
	ordered, _, err := storage.NormalizeBranchObservation(version, observation.DefaultBranch, observation.Branches)
	if err != nil {
		return latest, hub.PublicFault(err)
	}
	payload, err := json.Marshal(observation)
	if err != nil {
		return latest, err
	}
	digest := sha256.Sum256(payload)
	observation.RequestID = "refs-" + hex.EncodeToString(digest[:])
	receipt := checkedReceipt[hub.BranchInventory]{matches: func(got hub.BranchInventory) bool {
		return got.RepositoryRef == ref && got.Version > 0 && got.Version-1 == version &&
			got.DefaultBranch == observation.DefaultBranch && got.ObservedAt != nil && !got.ObservedAt.IsZero() &&
			got.Branches != nil && slices.Equal(got.Branches, ordered)
	}}
	if err := client.postWithReceipt(ctx, "/repositories/branches/sync", observation, &receipt); err != nil {
		return latest, err
	}
	return receipt.value, nil
}

func readBranchRefs(ctx context.Context, directory, remote string) (string, error) {
	const maxGitAdvertisement = 4 << 20
	cmd := gitRepositoryRead(ctx, directory, "ls-remote", "--symref", "--", remote, "HEAD", "refs/heads/*")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", errors.New("could not start Git to enumerate the selected remote")
	}
	raw, readErr := io.ReadAll(io.LimitReader(stdout, maxGitAdvertisement+1))
	overLimit := len(raw) > maxGitAdvertisement
	if readErr != nil || overLimit {
		_ = stdout.Close()
	}
	waitErr := cmd.Wait()
	if overLimit {
		return "", errors.New("the complete Git ref listing exceeded four MiB")
	}
	if readErr != nil || waitErr != nil {
		return "", errors.New("could not read the complete Git ref listing")
	}
	return string(raw), nil
}

func gitRepositoryRead(ctx context.Context, directory string, args ...string) *exec.Cmd {
	config := []string{"-c", "protocol.allow=never", "-c", "protocol.https.allow=always", "-c", "protocol.ssh.allow=always",
		"-c", "http.followRedirects=false", "-c", "credential.interactive=false"}
	cmd := checkoutGitCommand(ctx, directory, append(config, args...)...)
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0")
	return cmd
}

func parseBranchRefs(raw string) (hub.BranchObservation, error) {
	const prefix = "refs/heads/"
	result := hub.BranchObservation{Branches: []hub.RepositoryBranch{}}
	var head string
	for line := range strings.SplitSeq(strings.TrimSuffix(raw, "\n"), "\n") {
		if line == "" {
			continue
		}
		value, ref, ok := strings.Cut(line, "\t")
		switch {
		case ok && ref == "HEAD" && strings.HasPrefix(value, "ref: "+prefix) && result.DefaultBranch == "":
			result.DefaultBranch = strings.TrimPrefix(value, "ref: "+prefix)
		case ok && ref == "HEAD" && head == "":
			head = value
		case ok && strings.HasPrefix(ref, prefix):
			result.Branches = append(result.Branches, hub.RepositoryBranch{Name: strings.TrimPrefix(ref, prefix), Commit: value})
		case ok && strings.HasPrefix(ref, "refs/"):
			// Git matches patterns against the tail of a ref. A tag may
			// include refs/heads/ in its name and match the branch filter.
		default:
			return hub.BranchObservation{}, errors.New("Git returned an unexpected ref advertisement")
		}
	}
	if result.DefaultBranch == "" {
		return result, nil
	}
	for _, branch := range result.Branches {
		if branch.Name == result.DefaultBranch && head != "" && branch.Commit == head {
			return result, nil
		}
	}
	return hub.BranchObservation{}, errors.New("remote HEAD must match an advertised branch and commit")
}
