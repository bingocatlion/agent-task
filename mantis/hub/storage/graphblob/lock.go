// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"context"
	"errors"
	"io"
	"os"

	"mantis.local/mantis/internal/filelock"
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
	guard, err := filelock.Try(ctx, root, ".graph-lock-"+namespace, exclusive)
	if errors.Is(err, filelock.ErrBusy) {
		return nil, ErrLockBusy
	}
	return guard, err
}
