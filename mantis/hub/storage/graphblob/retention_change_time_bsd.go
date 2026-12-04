//go:build darwin || freebsd || netbsd

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import "syscall"

// retentionChangeTime returns the inode change time from a BSD stat record.
func retentionChangeTime(stat *syscall.Stat_t) syscall.Timespec {
	return stat.Ctimespec
}
