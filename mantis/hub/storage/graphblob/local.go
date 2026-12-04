// Package graphblob persists immutable, repository-scoped code graph artifacts.
package graphblob

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

type Local struct{ Directory string }

var repoName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
var objectName = regexp.MustCompile(`^[0-9a-f]{64}$`)
var stageName = regexp.MustCompile(`^\.stage-[A-Za-z0-9]{1,64}$`)

var _ Store = Local{}

type localCandidate struct {
	name, digest string
	identity     string
	info         os.FileInfo
}

func (c localCandidate) RetentionName() string     { return c.name }
func (c localCandidate) RetentionSize() int64      { return c.info.Size() }
func (c localCandidate) ContentDigest() string     { return c.digest }
func (c localCandidate) ModifiedAt() time.Time     { return c.info.ModTime() }
func (c localCandidate) RetentionIdentity() string { return c.identity }

func classifyCandidate(name string) (string, bool) {
	if digest, ok := strings.CutSuffix(name, ".json"); ok && objectName.MatchString(digest) {
		return digest, true
	}
	return "", stageName.MatchString(name)
}

func (store Local) List(ctx context.Context, repo string) ([]Candidate, error) {
	if !repoName.MatchString(repo) {
		return nil, errors.New("invalid graph blob repository")
	}
	root, err := store.openRepository(repo)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	var out []Candidate
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		digest, candidate := classifyCandidate(entry.Name())
		if !candidate || !entry.Type().IsRegular() {
			continue
		}
		info, err := root.Lstat(entry.Name())
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if info.Mode().IsRegular() {
			identity, err := retentionFileIdentity(root, entry.Name(), info)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			out = append(out, localCandidate{name: entry.Name(), digest: digest, identity: identity, info: info})
		}
	}
	return out, nil
}

func (store Local) RemoveCandidate(ctx context.Context, repo string, observed Candidate) (bool, error) {
	candidate, ok := observed.(localCandidate)
	if !ok || !repoName.MatchString(repo) {
		return false, errors.New("invalid graph blob cleanup candidate")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	root, err := store.openRepository(repo)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(candidate.name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(info, candidate.info) || info.Size() != candidate.info.Size() || !info.ModTime().Equal(candidate.ModifiedAt()) {
		return false, nil
	}
	identity, err := retentionFileIdentity(root, candidate.name, info)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || identity != candidate.identity {
		return false, err
	}
	if err := root.Remove(candidate.name); err != nil {
		return false, err
	}
	return true, syncGraphDirectory(root)
}

func (store Local) SyncRepository(ctx context.Context, repo string) error {
	if !repoName.MatchString(repo) {
		return errors.New("invalid graph blob repository")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := store.openRepository(repo)
	if errors.Is(err, os.ErrNotExist) {
		// A retired repository directory has no objects left to sync.
		return nil
	}
	if err != nil {
		return err
	}
	return errors.Join(syncGraphDirectory(root), root.Close())
}

func validateLocation(repo, digest string) error {
	if !repoName.MatchString(repo) || !objectName.MatchString(digest) {
		return errors.New("invalid graph blob repository or digest")
	}
	return nil
}

func checkDirectory(info os.FileInfo) error {
	if !info.IsDir() || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) {
		return errors.New("graph blob storage must use a private directory")
	}
	return nil
}

func (store Local) Put(ctx context.Context, repo, digest string, content []byte) error {
	if err := validateLocation(repo, digest); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(store.Directory, 0700); err != nil {
		return err
	}
	root, err := store.openRoot()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := root.Mkdir(repo, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	directory, err := openChildRepository(root, repo)
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }()
	name := ".stage-" + rand.Text()
	temporary, err := directory.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = directory.Remove(name) }()
	_, writeErr := temporary.Write(content)
	if writeErr != nil {
		return errors.Join(writeErr, temporary.Close())
	}
	if err := errors.Join(temporary.Sync(), temporary.Close()); err != nil {
		return err
	}
	if err := directory.Rename(name, digest+".json"); err != nil {
		return err
	}
	// The directory entry must survive a crash before the Hub commits its SQL reference.
	if runtime.GOOS != "windows" {
		for _, opened := range []*os.Root{directory, root} {
			dir, err := opened.Open(".")
			if err != nil {
				return err
			}
			if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
				return err
			}
		}
		parent, err := os.Open(filepath.Dir(store.Directory))
		if err != nil {
			return err
		}
		return errors.Join(parent.Sync(), parent.Close())
	}
	return nil
}

func (store Local) Open(ctx context.Context, repo, digest string) (io.ReadCloser, error) {
	if err := validateLocation(repo, digest); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := store.openRepository(repo)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	name := digest + ".json"
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) {
		return nil, errors.New("graph blobs must be private regular files")
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	opened, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !os.SameFile(info, opened) {
		return nil, errors.Join(errors.New("graph blob changed while opening"), file.Close())
	}
	return file, nil
}

func (store Local) Remove(ctx context.Context, repo, digest string) error {
	if err := validateLocation(repo, digest); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := store.openRepository(repo)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := root.Remove(digest + ".json"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncGraphDirectory(root)
}

func syncGraphDirectory(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

func (store Local) openRepository(repo string) (*os.Root, error) {
	root, err := store.openRoot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return openChildRepository(root, repo)
}

func (store Local) openRoot() (*os.Root, error) {
	info, err := os.Lstat(store.Directory)
	if err != nil {
		return nil, err
	}
	if err := checkDirectory(info); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(store.Directory)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	if !os.SameFile(info, opened) {
		return nil, errors.Join(errors.New("graph blob root changed while opening"), root.Close())
	}
	return root, nil
}

func openChildRepository(root *os.Root, repo string) (*os.Root, error) {
	info, err := root.Lstat(repo)
	if err != nil {
		return nil, err
	}
	if err := checkDirectory(info); err != nil {
		return nil, err
	}
	child, err := root.OpenRoot(repo)
	if err != nil {
		return nil, err
	}
	opened, err := child.Stat(".")
	if err != nil {
		return nil, errors.Join(err, child.Close())
	}
	if !os.SameFile(info, opened) {
		return nil, errors.Join(errors.New("graph blob repository changed while opening"), child.Close())
	}
	return child, nil
}
