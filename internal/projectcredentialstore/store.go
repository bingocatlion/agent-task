// SPDX-License-Identifier: GPL-3.0-only

package projectcredentialstore

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"

	"agentflow/internal/domain"
)

var (
	ErrUnavailable = errors.New("项目凭据不存在、已停用或不属于当前项目")
	ErrKey         = errors.New("请为平台配置 AGENTFLOW_PROJECT_CREDENTIAL_KEY（Base64 编码的 32 字节密钥）")
	ErrName        = errors.New("该项目已有同名凭据")
	ErrForbidden   = errors.New("无权访问或管理该项目的凭据")
)

type Store interface {
	ProjectCredentials(context.Context, string) ([]domain.ProjectCredential, error)
	SaveProjectCredential(context.Context, string, string, bool, domain.ProjectCredentialInput) (domain.ProjectCredential, error)
	DeleteProjectCredential(context.Context, string, string) error
	ProjectCredentialVariableNames(context.Context, string, []string) ([]string, error)
	AvailableProjectCredentialMetadata(context.Context, string, []string) ([]domain.ProjectCredential, error)
	ResolveProjectCredentialEnv(context.Context, string, []string) (map[string]string, error)
	ResolveAvailableProjectCredentialEnv(context.Context, string, []string) (map[string]string, error)
}

// Actor is supplied by the authenticated server path. It is not JSON input.
type Actor struct {
	UserID           int64
	PlatformAdmin    bool
	AllowlistedAdmin bool
}

// ActorStore optionally rechecks authorization in the same snapshot as the
// credential read or mutation. Privileged internal reads use Store directly.
type ActorStore interface {
	ProjectCredentialsForActor(context.Context, string, Actor) ([]domain.ProjectCredential, error)
	SaveProjectCredentialForActor(context.Context, string, string, bool, domain.ProjectCredentialInput, Actor) (domain.ProjectCredential, error)
	DeleteProjectCredentialForActor(context.Context, string, string, Actor) error
	ProjectCredentialVariableNamesForActor(context.Context, string, []string, Actor) ([]string, error)
	AvailableProjectCredentialMetadataForActor(context.Context, string, []string, Actor) ([]domain.ProjectCredential, error)
	ResolveProjectCredentialEnvForActor(context.Context, string, []string, Actor, bool) (map[string]string, error)
}

type SealedCredential struct {
	Metadata   domain.ProjectCredential
	Ciphertext []byte
}

func Cipher() (cipher.AEAD, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(os.Getenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY")))
	defer clear(key)
	if err != nil || len(key) != 32 {
		return nil, ErrKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrKey
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func associatedData(projectID, id string) []byte {
	return []byte("loopforge/project-credential/v1\x00" + projectID + "\x00" + id)
}

func Open(box cipher.AEAD, projectID, id string, ciphertext []byte) (map[string]string, error) {
	data, err := box.Open(nil, nil, ciphertext, associatedData(projectID, id))
	if err != nil {
		return nil, errors.New("无法解密项目凭据，请检查平台密钥")
	}
	defer clear(data)
	var values map[string]string
	if err := json.Unmarshal(data, &values); err != nil || len(values) == 0 {
		return nil, errors.New("项目凭据数据无效")
	}
	return values, nil
}

// Seal preserves the SQL v1 envelope. Supplying every replacement value can
// restore a credential after key rotation without opening the old envelope.
func Seal(box cipher.AEAD, projectID, id string, input domain.ProjectCredentialInput, previous []byte) ([]string, []byte, error) {
	var oldValues map[string]string
	if len(previous) > 0 && slices.ContainsFunc(input.Fields, func(field domain.ProjectCredentialVariableInput) bool { return field.Value == nil }) {
		var err error
		oldValues, err = Open(box, projectID, id, previous)
		if err != nil {
			return nil, nil, err
		}
	}
	values := make(map[string]string, len(input.Fields))
	names := make([]string, 0, len(input.Fields))
	size := 0
	for _, field := range input.Fields {
		oldName := field.Name
		if field.PreviousName != "" {
			oldName = field.PreviousName
		}
		value := oldValues[oldName]
		if field.Value != nil {
			value = *field.Value
		}
		if value == "" || strings.ContainsRune(value, 0) {
			return nil, nil, fmt.Errorf("请填写有效的 %s 值", field.Name)
		}
		size += len(field.Name) + len(value) + 2
		if size > domain.ProjectCredentialEnvLimit {
			return nil, nil, errors.New("凭据变量合计不能超过 64 KiB")
		}
		names = append(names, field.Name)
		values[field.Name] = value
	}
	plaintext, err := json.Marshal(values)
	if err != nil {
		return nil, nil, errors.New("项目凭据数据无效")
	}
	defer clear(plaintext)
	return names, box.Seal(nil, nil, plaintext, associatedData(projectID, id)), nil
}

func BindingIDs(ids []string) error {
	if len(ids) > 16 {
		return errors.New("一次最多绑定 16 条项目凭据")
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			return errors.New("绑定的项目凭据重复")
		}
		seen[id] = true
	}
	return nil
}

func VariableNames(items []domain.ProjectCredential) ([]string, error) {
	names := make([]string, 0)
	seen := make(map[string]bool)
	for _, item := range items {
		for _, name := range item.Variables {
			if err := checkEnvironmentName(name, seen); err != nil {
				return nil, err
			}
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names, nil
}

func Environment(rows []SealedCredential) (map[string]string, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	box, err := Cipher()
	if err != nil {
		return nil, err
	}
	env := make(map[string]string)
	seen := make(map[string]bool)
	size := 0
	for _, row := range rows {
		values, err := Open(box, row.Metadata.ProjectID, row.Metadata.ID, row.Ciphertext)
		if err != nil {
			return nil, err
		}
		for name, value := range values {
			if err := checkEnvironmentName(name, seen); err != nil {
				return nil, err
			}
			if value == "" || strings.ContainsRune(value, 0) {
				return nil, errors.New("项目凭据数据无效")
			}
			env[name] = value
			size += len(name) + len(value) + 2
		}
	}
	if size > domain.ProjectCredentialEnvLimit {
		return nil, errors.New("凭据变量合计不能超过 64 KiB")
	}
	return env, nil
}

func checkEnvironmentName(name string, seen map[string]bool) error {
	if err := domain.ValidateProjectCredentialVariable(name); err != nil {
		return err
	}
	key := strings.ToUpper(name)
	if seen[key] {
		return fmt.Errorf("所选凭据的环境变量 %s 冲突", name)
	}
	seen[key] = true
	return nil
}
