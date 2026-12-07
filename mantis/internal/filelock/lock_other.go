//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly && !windows

// SPDX-License-Identifier: GPL-3.0-only
package filelock

import (
	"errors"
	"os"
)

func tryLock(*os.File, bool) error {
	return errors.New("file locking is unavailable on this platform")
}

func unlock(*os.File) error { return nil }
