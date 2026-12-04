// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
)

type contentKeyConfig struct {
	Active string            `json:"active"`
	Keys   map[string]string `json:"keys"`
}

type ContentKeyring struct {
	active string
	keys   map[string][]byte
}

var contentKeyID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

const contentEnvelope = "MHC\x01"

// ContentEnvelopeHeaderLimit is the most bytes needed to read a sealed key ID.
const ContentEnvelopeHeaderLimit = len(contentEnvelope) + 1 + 64

// LoadContentKeys reads a provisioned keyring. An empty path creates or opens
// a per-user keyring independent of the database directory and backups.
func LoadContentKeys(path string) (*ContentKeyring, error) {
	if path == "" {
		config, err := os.UserConfigDir()
		if err != nil {
			return nil, err
		}
		path = filepath.Join(config, "Mantis", "content-keys.json")
		if err := ensureContentKeys(path); err != nil {
			return nil, err
		}
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	const maxKeyring = 64 * 1024
	if !info.Mode().IsRegular() || info.Size() > maxKeyring || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) {
		return nil, errors.New("the Hub content keyring must be a private regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxKeyring+1))
	if err != nil {
		return nil, err
	}
	var config contentKeyConfig
	if len(raw) > maxKeyring || json.Unmarshal(raw, &config) != nil || !contentKeyID.MatchString(config.Active) {
		return nil, errors.New("invalid Hub content keyring format")
	}
	ring := &ContentKeyring{active: config.Active, keys: make(map[string][]byte, len(config.Keys))}
	for id, key := range config.Keys {
		material, err := base64.StdEncoding.Strict().DecodeString(key)
		if !contentKeyID.MatchString(id) || err != nil || len(material) != 32 {
			return nil, errors.New("invalid key ID or key material in the Hub content keyring")
		}
		ring.keys[id] = material
	}
	if ring.keys[ring.active] == nil {
		return nil, errors.New("the active Hub content key is missing")
	}
	return ring, nil
}

func ensureContentKeys(path string) error {
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	material := make([]byte, 32)
	_, _ = rand.Read(material)
	config := contentKeyConfig{Active: "local-v1", Keys: map[string]string{"local-v1": base64.StdEncoding.EncodeToString(material)}}
	file, err := os.CreateTemp(directory, ".content-keys-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer func() { _ = os.Remove(name) }()
	encodeErr := json.NewEncoder(file).Encode(config)
	if err := errors.Join(encodeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Link(name, path); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(directory)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (r *ContentKeyring) ActiveID() string { return r.active }

func (r *ContentKeyring) derive(id, domain, namespace, project string) ([]byte, error) {
	key, ok := r.keys[id]
	if !ok {
		return nil, errors.New("a required Hub content key is missing")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("mantis/content/v1\x00" + domain + "\x00" + namespace + "\x00" + project + "\x00" + id))
	return mac.Sum(nil), nil
}

// MemorySearchKey is reserved for keyed projections and cannot open content envelopes.
func (r *ContentKeyring) MemorySearchKey(namespace, project string) ([]byte, error) {
	return r.MemorySearchKeyForID(r.active, namespace, project)
}

// MemorySearchKeyForID verifies projections built before a key rotation.
func (r *ContentKeyring) MemorySearchKeyForID(id, namespace, project string) ([]byte, error) {
	return r.derive(id, "memory-search-trigrams/v1", namespace, project)
}

func (r *ContentKeyring) VerificationTag(id, namespace string) ([]byte, error) {
	return r.derive(id, "key-check", namespace, "")
}

func (r *ContentKeyring) contentAEAD(id, namespace, project string) (cipher.AEAD, error) {
	key, err := r.derive(id, "project", namespace, project)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (r *ContentKeyring) Seal(namespace, project string, binding, content []byte) ([]byte, error) {
	aead, err := r.contentAEAD(r.active, namespace, project)
	if err != nil {
		return nil, err
	}
	prefix := append([]byte(contentEnvelope), byte(len(r.active)))
	prefix = append(prefix, r.active...)
	return aead.Seal(prefix, nil, content, binding), nil
}

// ContentEnvelopeKeyID reads the key ID from a full envelope or its prefix.
func ContentEnvelopeKeyID(envelope []byte) (string, error) {
	const headerLen = len(contentEnvelope) + 1
	if len(envelope) < headerLen || string(envelope[:len(contentEnvelope)]) != contentEnvelope {
		return "", errors.New("invalid Hub content envelope")
	}
	idLen := int(envelope[headerLen-1])
	if idLen == 0 || idLen > 64 || headerLen+idLen > len(envelope) {
		return "", errors.New("invalid Hub content key ID")
	}
	return string(envelope[headerLen : headerLen+idLen]), nil
}

func (r *ContentKeyring) Open(namespace, project string, binding, envelope []byte) ([]byte, error) {
	id, err := ContentEnvelopeKeyID(envelope)
	if err != nil {
		return nil, err
	}
	aead, err := r.contentAEAD(id, namespace, project)
	if err != nil {
		return nil, err
	}
	return aead.Open(nil, nil, envelope[len(contentEnvelope)+1+len(id):], binding)
}
