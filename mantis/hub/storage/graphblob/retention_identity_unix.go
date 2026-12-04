//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// retentionFileIdentity distinguishes a rewritten or reused inode from its earlier generation.
func retentionFileIdentity(_ *os.Root, _ string, info os.FileInfo) (string, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", errors.New("graph blob file identity is unavailable")
	}
	changed := retentionChangeTime(stat)
	return fmt.Sprintf("%x:%x:%x:%x", stat.Dev, stat.Ino, changed.Sec, changed.Nsec), nil
}
