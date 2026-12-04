// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func tryGraphFileLock(file *os.File, exclusive bool) error {
	flags := uint32(windows.LOCKFILE_FAIL_IMMEDIATELY)
	if exclusive {
		flags |= windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	var rangeStart windows.Overlapped
	err := windows.LockFileEx(windows.Handle(file.Fd()), flags, 0, 1, 0, &rangeStart)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return ErrLockBusy
	}
	return err
}

func unlockGraphFile(file *os.File) error {
	var rangeStart windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, &rangeStart)
}
