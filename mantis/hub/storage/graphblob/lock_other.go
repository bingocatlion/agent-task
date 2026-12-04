//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly && !windows

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"errors"
	"os"
)

func tryGraphFileLock(*os.File, bool) error {
	return errors.New("shared graph storage locking is unavailable on this platform")
}

func unlockGraphFile(*os.File) error { return nil }
