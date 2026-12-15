// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/netip"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"github.com/gocql/gocql"
)

const gitHTTPSHostBuckets = 16

var ErrGitHTTPSOriginNotAuthorized = errors.New("Git HTTPS origin lacks an approved ScyllaDB endpoint")

func gitHTTPSHostBucket(authority string) int {
	return int(sha256.Sum256([]byte(authority))[0]) % gitHTTPSHostBuckets
}

func decodeGitHTTPSHost(authority, platform string, raw []byte, revision gocql.UUID) (gitcredentialstore.HTTPSHost, error) {
	var addresses []netip.Addr
	if revision == (gocql.UUID{}) || len(raw) > taskSnapshotLimit || json.Unmarshal(raw, &addresses) != nil {
		return gitcredentialstore.HTTPSHost{}, gitcredentialstore.ErrStoreUnavailable
	}
	entry, err := gitcredentialstore.NormalizeHTTPSHost(gitcredentialstore.HTTPSHost{Host: authority, Platform: platform, Addresses: addresses})
	if err != nil || entry.Host != authority || entry.Platform != platform || !slices.Equal(entry.Addresses, addresses) {
		return gitcredentialstore.HTTPSHost{}, gitcredentialstore.ErrStoreUnavailable
	}
	entry.Revision = revision.String()
	return entry, nil
}

func (r *GitHTTPSRepo) readGitHTTPSHost(ctx context.Context, authority string) (gitcredentialstore.HTTPSHost, bool, error) {
	var platform string
	var raw []byte
	var revision gocql.UUID
	query := "SELECT platform,addresses,revision FROM " + r.hosts + " WHERE bucket=? AND authority=?"
	err := r.query(ctx, query, gitHTTPSHostBucket(authority), authority).Consistency(gocql.LocalSerial).Scan(&platform, &raw, &revision)
	if errors.Is(err, gocql.ErrNotFound) {
		return gitcredentialstore.HTTPSHost{}, false, nil
	}
	if err != nil {
		return gitcredentialstore.HTTPSHost{}, false, safeGitHTTPSError(ctx)
	}
	entry, err := decodeGitHTTPSHost(authority, platform, raw, revision)
	return entry, err == nil, err
}

func (r *GitHTTPSRepo) ListPlatformGitHTTPSHosts(ctx context.Context) ([]gitcredentialstore.HTTPSHost, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	out := []gitcredentialstore.HTTPSHost{}
	query := "SELECT authority,platform,addresses,revision FROM " + r.hosts + " WHERE bucket=?"
	for bucket := range gitHTTPSHostBuckets {
		rows := r.query(ctx, query, bucket).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
		var authority, platform string
		var data []byte
		var revision gocql.UUID
		for rows.Scan(&authority, &platform, &data, &revision) {
			entry, err := decodeGitHTTPSHost(authority, platform, data, revision)
			if err != nil || bucket != gitHTTPSHostBucket(entry.Host) {
				_ = rows.Close()
				return nil, gitcredentialstore.ErrStoreUnavailable
			}
			out = append(out, entry)
		}
		if err := rows.Close(); err != nil {
			return nil, safeGitHTTPSError(ctx)
		}
	}
	slices.SortFunc(out, func(a, b gitcredentialstore.HTTPSHost) int { return strings.Compare(a.Host, b.Host) })
	return out, nil
}

func (r *GitHTTPSRepo) GitHTTPSHostChoices(ctx context.Context) ([]gitcredentialstore.HTTPSHostChoice, error) {
	hosts, err := r.ListPlatformGitHTTPSHosts(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]gitcredentialstore.HTTPSHostChoice, 0, len(hosts))
	for _, entry := range hosts {
		out = append(out, gitcredentialstore.HTTPSHostChoice{Host: entry.Host, Platform: entry.Platform})
	}
	return out, nil
}

func (r *GitHTTPSRepo) CreatePlatformGitHTTPSHost(ctx context.Context, raw *gitcredentialstore.HTTPSHost) error {
	return r.writeGitHTTPSHost(ctx, raw, "", true)
}

func (r *GitHTTPSRepo) UpdatePlatformGitHTTPSHost(ctx context.Context, raw *gitcredentialstore.HTTPSHost, expected string) error {
	return r.writeGitHTTPSHost(ctx, raw, expected, false)
}

func (r *GitHTTPSRepo) writeGitHTTPSHost(ctx context.Context, raw *gitcredentialstore.HTTPSHost, expected string, create bool) error {
	entry, err := gitcredentialstore.NormalizeHTTPSHost(*raw)
	if err != nil {
		return err
	}
	addresses, err := json.Marshal(entry.Addresses)
	if err != nil || len(addresses) > taskSnapshotLimit {
		return gitcredentialstore.ErrStoreUnavailable
	}
	revision, err := gocql.RandomUUID()
	if err != nil {
		return safeGitHTTPSError(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	var applied bool
	if create {
		query := "INSERT INTO " + r.hosts + " (bucket,authority,platform,addresses,revision) VALUES (?,?,?,?,?) IF NOT EXISTS"
		applied, err = r.cas(ctx, query, gitHTTPSHostBucket(entry.Host), entry.Host, entry.Platform, addresses, revision)
	} else {
		prior, parseErr := gocql.ParseUUID(expected)
		if parseErr != nil || prior.String() != expected {
			return gitcredentialstore.ErrHostChanged
		}
		query := "UPDATE " + r.hosts + " SET platform=?,addresses=?,revision=? WHERE bucket=? AND authority=? IF revision=?"
		applied, err = r.cas(ctx, query, entry.Platform, addresses, revision, gitHTTPSHostBucket(entry.Host), entry.Host, prior)
	}
	if err != nil {
		current, found, readErr := r.readGitHTTPSHost(ctx, entry.Host)
		if readErr != nil || !found || current.Revision != revision.String() {
			return safeGitHTTPSError(ctx)
		}
	} else if !applied {
		if create {
			return gitcredentialstore.ErrHostExists
		}
		return gitcredentialstore.ErrHostChanged
	}
	entry.Revision = revision.String()
	*raw = entry
	return nil
}

func (r *GitHTTPSRepo) DeletePlatformGitHTTPSHost(ctx context.Context, raw, expected string) error {
	host, err := domain.HTTPSHostScope(raw)
	if err != nil {
		return err
	}
	revision, err := gocql.ParseUUID(expected)
	if err != nil || revision.String() != expected {
		return gitcredentialstore.ErrHostChanged
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	query := "DELETE FROM " + r.hosts + " WHERE bucket=? AND authority=? IF revision=?"
	applied, err := r.cas(ctx, query, gitHTTPSHostBucket(host), host, revision)
	if err != nil {
		return safeGitHTTPSError(ctx)
	}
	if !applied {
		return gitcredentialstore.ErrHostChanged
	}
	return nil
}

func (r *GitHTTPSRepo) PlatformGitHTTPSAddresses(ctx context.Context, target string) ([]netip.Addr, error) {
	host, err := domain.HTTPSHostScope(target)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	entry, _, err := r.readGitHTTPSHost(ctx, host)
	return entry.Addresses, err
}

func (r *GitHTTPSRepo) ResolveGitHTTPSCheckout(ctx context.Context, owner int64, authorities []string) (gitcredentialstore.Checkout, error) {
	if len(authorities) == 0 {
		return gitcredentialstore.Checkout{}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return gitcredentialstore.Checkout{}, err
	}
	out := gitcredentialstore.Checkout{Origins: map[string][]string{}, Credentials: map[string]domain.GitHTTPExecutionCredential{}}
	for _, raw := range authorities {
		host, err := domain.HTTPSHostScope(raw)
		if err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if _, exists := out.Origins[host]; exists {
			continue
		}
		policy, found, err := r.readGitHTTPSHost(ctx, host)
		if err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if !found {
			return gitcredentialstore.Checkout{}, ErrGitHTTPSOriginNotAuthorized
		}
		secret, found, err := r.gitCredentialSecret(ctx, owner, artifactDigest([]byte(host)))
		if err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if found {
			out.Credentials[host] = domain.GitHTTPExecutionCredential{GitHTTPCredential: secret.GitHTTPCredential, Token: secret.Token}
		}
		current, found, err := r.readGitHTTPSHost(ctx, host)
		if err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if !found || current.Revision != policy.Revision {
			return gitcredentialstore.Checkout{}, gitcredentialstore.ErrHostChanged
		}
		approved := make([]string, 0, len(current.Addresses))
		for _, ip := range current.Addresses {
			approved = append(approved, ip.String())
		}
		out.Origins[host] = approved
	}
	return out, nil
}
