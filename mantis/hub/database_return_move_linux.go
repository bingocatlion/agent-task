// SPDX-License-Identifier: GPL-3.0-only
package hub

import "golang.org/x/sys/unix"

func moveReturnDirectory(from, to string) error {
	return unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE)
}
