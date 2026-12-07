// SPDX-License-Identifier: GPL-3.0-only
package filelock

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
)

// ErrBusy means another file handle holds an incompatible lock.
var ErrBusy = errors.New("file lock is busy")

// Try acquires a shared or exclusive lock without waiting. The lock file stays
// in place after release so callers using the same name use the same inode.
func Try(ctx context.Context, root *os.Root, name string, exclusive bool) (io.Closer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
		return nil, errors.Join(errors.New("lock must be a private regular file"), file.Close())
	}
	if err := tryLock(file, exclusive); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	guard := localLock{file: file}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, guard.Close())
	}
	return guard, nil
}

type localLock struct{ file *os.File }

func (lock localLock) Close() error {
	return errors.Join(unlock(lock.file), lock.file.Close())
}
