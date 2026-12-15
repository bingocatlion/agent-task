// SPDX-License-Identifier: GPL-3.0-only

package gitcredentialstore

import (
	"context"
	"errors"
)

var (
	ErrSSHHostExists   = errors.New("platform Git SSH host trust already exists")
	ErrSSHHostChanged  = errors.New("platform Git SSH host trust changed")
	ErrHTTPHostExists  = errors.New("platform Git HTTP host authorization already exists")
	ErrHTTPHostChanged = errors.New("platform Git HTTP host authorization changed")
)

// SSHHost stores platform-wide trust for one SSH host and port. Revision is
// opaque and can be blank on an older row.
type SSHHost struct {
	Host       string `json:"host"`
	PublicKeys string `json:"publicKeys"`
	Revision   string `json:"revision"`
}

type SSHHosts interface {
	ListPlatformGitSSHHosts(context.Context) ([]SSHHost, error)
	CreatePlatformGitSSHHost(context.Context, *SSHHost) error
	UpdatePlatformGitSSHHost(context.Context, *SSHHost, string) error
	DeletePlatformGitSSHHost(context.Context, string, string) error
	PlatformSSHKnownHosts(context.Context, []string) ([]byte, error)
}

// HTTPHost records explicit approval of a plaintext Git endpoint.
type HTTPHost struct {
	Host     string `json:"host"`
	Revision string `json:"revision"`
}

type HTTPHosts interface {
	ListPlatformGitHTTPHosts(context.Context) ([]HTTPHost, error)
	CreatePlatformGitHTTPHost(context.Context, *HTTPHost) error
	DeletePlatformGitHTTPHost(context.Context, string, string) error
	PlatformGitHTTPHostAuthorized(context.Context, string) (bool, error)
}
