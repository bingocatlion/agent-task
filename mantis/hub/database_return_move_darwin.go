// SPDX-License-Identifier: GPL-3.0-only
package hub

import "golang.org/x/sys/unix"

func moveReturnDirectory(from, to string) error {
	return unix.RenamexNp(from, to, unix.RENAME_EXCL)
}
