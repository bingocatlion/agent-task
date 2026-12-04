//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly && !windows

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import "os"

func retentionFileIdentity(_ *os.Root, _ string, _ os.FileInfo) (string, error) {
	return "", nil
}
