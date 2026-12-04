// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
)

// ErrLockBusy means a cooperating reader, publisher or collector holds an incompatible lock.
var ErrLockBusy = errors.New("graph object maintenance lock is busy")

var _ LockingStore = Local{}

// TryLock acquires a nonblocking shared or exclusive guard in the configured storage root.
// The lock file stays in place after release so later processes always use the same inode.
func (store Local) TryLock(ctx context.Context, namespace string, exclusive bool) (io.Closer, error) {
	if !repoName.MatchString(namespace) {
		return nil, errors.New("invalid graph lock namespace")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(store.Directory, 0700); err != nil {
		return nil, err
	}
	root, err := store.openRoot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	name := ".graph-lock-" + namespace
	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	observed, err := root.Lstat(name)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	opened, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !observed.Mode().IsRegular() || !os.SameFile(observed, opened) ||
		(runtime.GOOS != "windows" && opened.Mode().Perm()&0077 != 0) {
		return nil, errors.Join(errors.New("graph lock must be a private regular file"), file.Close())
	}
	if err := tryGraphFileLock(file, exclusive); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	guard := localGraphLock{file: file}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, guard.Close())
	}
	return guard, nil
}

type localGraphLock struct{ file *os.File }

func (lock localGraphLock) Close() error {
	return errors.Join(unlockGraphFile(lock.file), lock.file.Close())
}
