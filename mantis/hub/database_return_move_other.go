//go:build !darwin && !linux && !windows

// SPDX-License-Identifier: GPL-3.0-only
package hub

import "errors"

func moveReturnDirectory(_, _ string) error {
	return errors.New("publishing a SQLite return bundle requires an exclusive directory rename on this platform")
}
