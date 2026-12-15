// SPDX-License-Identifier: GPL-3.0-only

package runner

import "golang.org/x/sys/unix"

func restoreBoundWorkspaceAt(from int, original string, to int, runName string) error {
	return unix.Renameat2(from, original, to, runName, unix.RENAME_NOREPLACE)
}
