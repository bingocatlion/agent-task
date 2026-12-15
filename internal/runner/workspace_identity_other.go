//go:build !darwin && !linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"io/fs"
	"os"
)

func boundWorkspaceFileKey(fs.FileInfo) string { return "" }

func lockBoundWorkspaceCleanup(*os.Root) (*os.File, error) {
	return nil, errBoundWorkspaceIdentity
}

func openBoundWorkspaceMarker(*os.Root, string) (*os.File, error) {
	return nil, errBoundWorkspaceIdentity
}

func restoreBoundWorkspaceAt(int, string, int, string) error {
	return errBoundWorkspaceIdentity
}
