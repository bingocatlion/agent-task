//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func tryGraphFileLock(file *os.File, exclusive bool) error {
	mode := unix.LOCK_SH
	if exclusive {
		mode = unix.LOCK_EX
	}
	err := unix.Flock(int(file.Fd()), mode|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrLockBusy
	}
	return err
}

func unlockGraphFile(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_UN)
}
