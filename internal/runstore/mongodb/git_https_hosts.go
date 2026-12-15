// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"net/netip"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const gitHTTPSHostEntries = "execution_git_https_hosts"

type gitHTTPSHostDoc struct {
	Authority string   `bson:"_id"`
	Platform  string   `bson:"platform"`
	Addresses []string `bson:"addresses"`
	Revision  string   `bson:"revision"`
}

func gitHTTPSHostDocument(entry gitcredentialstore.HTTPSHost) gitHTTPSHostDoc {
	doc := gitHTTPSHostDoc{Authority: entry.Host, Platform: entry.Platform, Revision: entry.Revision}
	doc.Addresses = make([]string, 0, len(entry.Addresses))
	for _, addr := range entry.Addresses {
		doc.Addresses = append(doc.Addresses, addr.String())
	}
	return doc
}

func (doc gitHTTPSHostDoc) host() (gitcredentialstore.HTTPSHost, error) {
	if doc.Revision == "" {
		return gitcredentialstore.HTTPSHost{}, gitcredentialstore.ErrStoreUnavailable
	}
	addresses := make([]netip.Addr, 0, len(doc.Addresses))
	for _, raw := range doc.Addresses {
		address, err := netip.ParseAddr(raw)
		if err != nil {
			return gitcredentialstore.HTTPSHost{}, gitcredentialstore.ErrStoreUnavailable
		}
		addresses = append(addresses, address)
	}
	entry, err := gitcredentialstore.NormalizeHTTPSHost(gitcredentialstore.HTTPSHost{
		Host: doc.Authority, Platform: doc.Platform, Addresses: addresses,
	})
	if err != nil || entry.Host != doc.Authority {
		return gitcredentialstore.HTTPSHost{}, gitcredentialstore.ErrStoreUnavailable
	}
	entry.Revision = doc.Revision
	return entry, nil
}

func (r *GitHTTPSRepo) ListPlatformGitHTTPSHosts(ctx context.Context) ([]gitcredentialstore.HTTPSHost, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
	cursor, err := r.db.Collection(gitHTTPSHostEntries).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, safeGitHTTPSError(ctx, err)
	}
	defer cursor.Close(ctx)
	out := []gitcredentialstore.HTTPSHost{}
	for cursor.Next(ctx) {
		var doc gitHTTPSHostDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, safeGitHTTPSError(ctx, err)
		}
		entry, err := doc.host()
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, safeGitHTTPSError(ctx, cursor.Err())
}

func (r *GitHTTPSRepo) GitHTTPSHostChoices(ctx context.Context) ([]gitcredentialstore.HTTPSHostChoice, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetProjection(bson.D{{Key: "platform", Value: 1}})
	cursor, err := r.db.Collection(gitHTTPSHostEntries).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, safeGitHTTPSError(ctx, err)
	}
	defer cursor.Close(ctx)
	out := []gitcredentialstore.HTTPSHostChoice{}
	for cursor.Next(ctx) {
		var doc gitHTTPSHostDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, safeGitHTTPSError(ctx, err)
		}
		out = append(out, gitcredentialstore.HTTPSHostChoice{Host: doc.Authority, Platform: doc.Platform})
	}
	return out, safeGitHTTPSError(ctx, cursor.Err())
}

func (r *GitHTTPSRepo) CreatePlatformGitHTTPSHost(ctx context.Context, raw *gitcredentialstore.HTTPSHost) error {
	entry, err := gitcredentialstore.NormalizeHTTPSHost(*raw)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	entry.Revision = rand.Text()
	_, err = r.db.Collection(gitHTTPSHostEntries).InsertOne(ctx, gitHTTPSHostDocument(entry))
	if mongo.IsDuplicateKeyError(err) {
		return gitcredentialstore.ErrHostExists
	}
	if err != nil {
		return safeGitHTTPSError(ctx, err)
	}
	*raw = entry
	return nil
}

func (r *GitHTTPSRepo) UpdatePlatformGitHTTPSHost(ctx context.Context, raw *gitcredentialstore.HTTPSHost, expected string) error {
	entry, err := gitcredentialstore.NormalizeHTTPSHost(*raw)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	entry.Revision = rand.Text()
	filter := append(idFilter(entry.Host), bson.E{Key: "revision", Value: expected})
	result, err := r.db.Collection(gitHTTPSHostEntries).ReplaceOne(ctx, filter, gitHTTPSHostDocument(entry))
	if err != nil {
		return safeGitHTTPSError(ctx, err)
	}
	if result.MatchedCount == 0 {
		return gitcredentialstore.ErrHostChanged
	}
	*raw = entry
	return nil
}

func (r *GitHTTPSRepo) DeletePlatformGitHTTPSHost(ctx context.Context, raw, expected string) error {
	host, err := domain.HTTPSHostScope(raw)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := append(idFilter(host), bson.E{Key: "revision", Value: expected})
	result, err := r.db.Collection(gitHTTPSHostEntries).DeleteOne(ctx, filter)
	if err != nil {
		return safeGitHTTPSError(ctx, err)
	}
	if result.DeletedCount == 0 {
		return gitcredentialstore.ErrHostChanged
	}
	return nil
}

func (r *GitHTTPSRepo) PlatformGitHTTPSAddresses(ctx context.Context, target string) ([]netip.Addr, error) {
	host, err := domain.HTTPSHostScope(target)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var doc gitHTTPSHostDoc
	err = r.db.Collection(gitHTTPSHostEntries).FindOne(ctx, idFilter(host)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, safeGitHTTPSError(ctx, err)
	}
	entry, err := doc.host()
	return entry.Addresses, err
}

func (r *GitHTTPSRepo) ResolveGitHTTPSCheckout(ctx context.Context, userID int64, authorities []string) (gitcredentialstore.Checkout, error) {
	hosts := make([]string, 0, len(authorities))
	keys := make([]string, 0, len(authorities))
	originDefaults := make(map[string][]string, len(authorities))
	for _, raw := range authorities {
		authority, err := domain.HTTPSHostScope(raw)
		if err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if _, exists := originDefaults[authority]; exists {
			continue
		}
		hosts = append(hosts, authority)
		keys = append(keys, gitHTTPSCredentialKey(userID, gitHTTPSCredentialID(authority)))
		originDefaults[authority] = nil
	}
	if len(hosts) == 0 {
		return gitcredentialstore.Checkout{}, nil
	}
	result, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (gitcredentialstore.Checkout, error) {
		if err := r.requireOwner(ctx, userID); err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		out := gitcredentialstore.Checkout{Credentials: map[string]domain.GitHTTPExecutionCredential{},
			Origins: make(map[string][]string, len(hosts))}
		for _, authority := range hosts {
			out.Origins[authority] = nil
		}
		if err := r.readCheckoutOrigins(ctx, hosts, out.Origins); err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		if err := r.readCheckoutCredentials(ctx, userID, keys, out); err != nil {
			return gitcredentialstore.Checkout{}, err
		}
		return out, nil
	})
	return result, safeGitHTTPSError(ctx, err)
}

func (r *GitHTTPSRepo) readCheckoutOrigins(ctx context.Context, hosts []string, origins map[string][]string) error {
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: hosts}}}}
	cursor, err := r.db.Collection(gitHTTPSHostEntries).Find(ctx, filter)
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc gitHTTPSHostDoc
		if err := cursor.Decode(&doc); err != nil {
			return err
		}
		entry, err := doc.host()
		if err != nil {
			return err
		}
		origins[entry.Host] = gitHTTPSHostDocument(entry).Addresses
	}
	return cursor.Err()
}

func (r *GitHTTPSRepo) readCheckoutCredentials(ctx context.Context, userID int64, keys []string, out gitcredentialstore.Checkout) error {
	filter := bson.D{{Key: "user_id", Value: userID}, {Key: "_id", Value: bson.D{{Key: "$in", Value: keys}}}}
	cursor, err := r.db.Collection(gitHTTPSCredentialEntries).Find(ctx, filter)
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc gitHTTPSCredentialDoc
		if err := cursor.Decode(&doc); err != nil {
			return err
		}
		if _, requested := out.Origins[doc.Authority]; !requested {
			return gitcredentialstore.ErrStoreUnavailable
		}
		secret, err := r.secret(doc)
		if err != nil {
			return err
		}
		out.Credentials[doc.Authority] = domain.GitHTTPExecutionCredential{
			GitHTTPCredential: secret.GitHTTPCredential, Token: secret.Token,
		}
	}
	return cursor.Err()
}
