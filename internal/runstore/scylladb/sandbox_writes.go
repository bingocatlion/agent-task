// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const sandboxCASAttempts = 8

var (
	_ assetstore.SandboxSaveSnapshots = (*SandboxRepo)(nil)

	ErrSandboxCommitUnknown = errors.New("ScyllaDB execution sandbox mutation could not be confirmed")
)

func (r *SandboxRepo) PutSandbox(profile domain.SandboxProfile) error {
	return r.saveSandbox(context.Background(), profile, nil)
}

func (r *SandboxRepo) SaveSandboxForSnapshot(ctx context.Context, profile domain.SandboxProfile, previous assetstore.SandboxDeleteSnapshot) error {
	return r.saveSandbox(ctx, profile, &previous)
}

func (r *SandboxRepo) saveSandbox(ctx context.Context, profile domain.SandboxProfile, previous *assetstore.SandboxDeleteSnapshot) error {
	profile, err := prepareScyllaSandbox(profile)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(profile)
	if err != nil {
		return err
	}
	if len(payload) > sandboxMaxPayload {
		return apperr.New(apperr.Invalid, "sandbox catalog payload exceeds 4 MiB")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	for range sandboxCASAttempts {
		current, err := r.readSandboxRecord(ctx, profile.ID)
		if err != nil {
			return err
		}
		visible, found, err := current.effectiveSnapshot()
		if err != nil {
			return err
		}
		if previous != nil && !matchesSandboxSnapshot(visible, found, *previous) {
			return assetstore.ErrChanged
		}
		if !reservedScyllaSandboxID(profile.ID) && current.live() &&
			current.projectID != "" && current.projectID != profile.ProjectID {
			return apperr.New(apperr.Conflict, "沙箱标识已被其他项目使用")
		}
		if !current.live() && !reservedScyllaSandboxID(profile.ID) {
			if err := r.stageSandboxDirectory(ctx, profile.ID); err != nil {
				return err
			}
		}
		next, err := advanceSandbox(current)
		if err != nil {
			return err
		}
		next.projectID, next.deleted, next.payload = profile.ProjectID, false, payload
		applied, err := r.writeSandbox(ctx, current, next)
		if applied || err != nil {
			return err
		}
	}
	return assetstore.ErrChanged
}

func prepareScyllaSandbox(profile domain.SandboxProfile) (domain.SandboxProfile, error) {
	if reservedScyllaSandboxID(profile.ID) {
		if profile.ProjectID != "" && profile.ProjectID != "platform" {
			return domain.SandboxProfile{}, apperr.Newf(apperr.Conflict, "沙箱标识 %s 保留给平台默认沙箱", domain.PlatformDefaultSandboxID)
		}
		profile.ID, profile.ProjectID, profile.Shared = domain.PlatformDefaultSandboxID, "", true
	}
	if !validProjectID(profile.ID) || strings.TrimSpace(profile.Name) == "" ||
		profile.ProjectID != "" && !validProjectID(profile.ProjectID) {
		return domain.SandboxProfile{}, apperr.New(apperr.Invalid, "sandbox id and name are required and scope must be valid")
	}
	if strings.TrimSpace(profile.Driver) == domain.SandboxDriverLocal {
		return domain.SandboxProfile{}, apperr.New(apperr.Invalid, "local 沙箱已移除，请改用 native 沙箱")
	}
	profile = assetstore.NormalizeSandboxProfile(profile)
	if profile.Driver == domain.SandboxDriverNative && profile.NetworkDisabled {
		return domain.SandboxProfile{}, apperr.New(apperr.Invalid, "只有 Docker 沙箱可以禁用网络")
	}
	if err := domain.ValidateSandboxAssets(profile); err != nil {
		return domain.SandboxProfile{}, apperr.New(apperr.Invalid, err.Error())
	}
	return profile, nil
}

func matchesSandboxSnapshot(current assetstore.SandboxDeleteSnapshot, found bool, expected assetstore.SandboxDeleteSnapshot) bool {
	if !found {
		return expected.Profile.ID == "" && expected.Revision == ""
	}
	return expected.Profile.ID == current.Profile.ID && expected.Profile.ProjectID == current.Profile.ProjectID &&
		expected.Profile.Shared == current.Profile.Shared && expected.Revision == current.Revision
}

func (r *SandboxRepo) stageSandboxDirectory(ctx context.Context, id string) error {
	stmt := "INSERT INTO " + r.directory + " (bucket,sandbox_id) VALUES (?,?)"
	if err := r.session.QueryWithContext(ctx, stmt, sandboxCatalogBucket(id), id).Consistency(gocql.LocalQuorum).
		Idempotent(true).Exec(); err != nil {
		return catalogFailure(ctx, "could not prepare ScyllaDB execution sandbox directory entry")
	}
	return nil
}

func (r *SandboxRepo) DeleteSandbox(id string) error {
	return r.deleteSandbox(context.Background(), id, nil)
}

func (r *SandboxRepo) DeleteSandboxForSnapshot(ctx context.Context, snapshot assetstore.SandboxDeleteSnapshot) error {
	return r.deleteSandbox(ctx, snapshot.Profile.ID, &snapshot)
}

func (r *SandboxRepo) deleteSandbox(ctx context.Context, id string, previous *assetstore.SandboxDeleteSnapshot) error {
	if reservedScyllaSandboxID(id) {
		return apperr.New(apperr.Conflict, "默认运行沙箱不能删除；可编辑配置或新建其他沙箱")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	for range sandboxCASAttempts {
		current, err := r.readSandboxRecord(ctx, id)
		if err != nil {
			return err
		}
		if previous != nil {
			visible, found, err := current.snapshot()
			if err != nil {
				return err
			}
			if !found || !matchesSandboxSnapshot(visible, found, *previous) {
				return assetstore.ErrChanged
			}
		}
		if !current.live() {
			return apperr.New(apperr.NotFound, "sandbox not found")
		}
		next, err := advanceSandbox(current)
		if err != nil {
			return err
		}
		next.deleted, next.payload = true, nil
		applied, err := r.writeSandbox(ctx, current, next)
		if applied || err != nil {
			return err
		}
	}
	return assetstore.ErrChanged
}

func advanceSandbox(current sandboxRecord) (sandboxRecord, error) {
	if current.version == math.MaxInt64 {
		return sandboxRecord{}, errors.New("ScyllaDB execution sandbox version is exhausted")
	}
	next := current
	var err error
	next.op, err = gocql.RandomUUID()
	next.version++
	return next, err
}

func (r *SandboxRepo) writeSandbox(ctx context.Context, current, next sandboxRecord) (bool, error) {
	if err := next.check(); err != nil {
		return false, err
	}
	var stmt string
	var args []any
	if current.version == 0 {
		stmt = "INSERT INTO " + r.profiles + " (sandbox_id,project_id,row_version,operation_id,deleted,payload) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
		args = []any{next.id, next.projectID, next.version, next.op, next.deleted, next.payload}
	} else {
		stmt = "UPDATE " + r.profiles + " SET project_id=?,row_version=?,operation_id=?,deleted=?,payload=?" +
			" WHERE sandbox_id=? IF row_version=? AND operation_id=?"
		args = []any{next.projectID, next.version, next.op, next.deleted, next.payload, next.id, current.version, current.op}
	}
	applied, err := r.session.QueryWithContext(ctx, stmt, args...).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
	if err == nil {
		return applied, nil
	}
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := r.readSandboxRecord(verify, next.id)
	if readErr == nil && observed.version == next.version && observed.op == next.op {
		return true, nil
	}
	return false, ErrSandboxCommitUnknown
}
