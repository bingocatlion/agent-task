// Package repoidentity validates repository coordinates without network access.
package repoidentity

import (
	"errors"
	"io/fs"
	"net"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
)

var (
	hostPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]*$`)
	pathPattern = regexp.MustCompile(`^[A-Za-z0-9._~/-]+$`)
)

// Remote converts supported Git URLs into a host and project path identity.
// Default HTTPS and SSH transports for the same hosted path share an identity.
func Remote(raw string) (string, error) {
	if len(raw) > 512 || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "\\?#\r\n\t") {
		return "", invalidRemote()
	}
	if !strings.Contains(raw, "://") {
		host, repo, ok := strings.Cut(raw, ":")
		if !ok || !strings.Contains(host, "@") {
			return "", invalidRemote()
		}
		raw = "ssh://" + host + "/" + strings.TrimPrefix(repo, "/")
	}
	parsed, err := url.Parse(raw)
	if err != nil || !hostPattern.MatchString(parsed.Hostname()) || parsed.RawPath != "" || strings.Contains(raw, "%") {
		return "", invalidRemote()
	}
	var standardPort string
	switch parsed.Scheme {
	case "https":
		standardPort = "443"
	case "ssh":
		standardPort = "22"
	default:
		return "", invalidRemote()
	}
	if parsed.User != nil {
		if _, password := parsed.User.Password(); password || parsed.Scheme != "ssh" {
			return "", invalidRemote()
		}
	}
	host := strings.ToLower(parsed.Hostname())
	if port := parsed.Port(); port != "" && port != standardPort {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return "", invalidRemote()
		}
		host = net.JoinHostPort(host, strconv.FormatUint(value, 10))
	}
	repo := strings.TrimSuffix(strings.TrimPrefix(parsed.Path, "/"), ".git")
	if !fs.ValidPath(repo) || !pathPattern.MatchString(repo) || !strings.Contains(repo, "/") {
		return "", invalidRemote()
	}
	return host + "/" + repo, nil
}

// OpenSpecRoot validates a repository-relative directory.
func OpenSpecRoot(root string) bool {
	return len(root) <= 256 && fs.ValidPath(root) && pathPattern.MatchString(root)
}

// ChecklistPath identifies the only permitted writeback target for a bound change.
func ChecklistPath(root, change string) string {
	return path.Join(root, "changes", change, "tasks.md")
}

func invalidRemote() error {
	return errors.New("use an HTTPS or SSH Git remote with a hosted repository path and no credentials")
}
