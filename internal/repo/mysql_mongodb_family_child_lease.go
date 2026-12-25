// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"strings"
	"time"

	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

// TryAcquireRunLease is scoped to native children of this verified candidate.
// Root runs continue to use the root dispatch and lease authority.
func (l *MySQLNativeFamilyChildLifecycle) TryAcquireRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	return l.changeChildLease(runID, instanceID, generation, ttl, false)
}

func (l *MySQLNativeFamilyChildLifecycle) RenewRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	return l.changeChildLease(runID, instanceID, generation, ttl, true)
}

func (l *MySQLNativeFamilyChildLifecycle) changeChildLease(runID, instanceID string, generation int, ttl time.Duration, renew bool) error {
	if strings.TrimSpace(instanceID) == "" || ttl <= 0 {
		return runstore.ErrRunLeaseLost
	}
	if !strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		return runstore.ErrRunChildConflict
	}
	ctx := context.Background()
	return RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			lineage, err := l.lockFamilyLineage(ctx, tx, runID, "", 0)
			if err != nil {
				return err
			}
			child := lineage[len(lineage)-1]
			lease := runstore.Lease{Owner: child.OwnerInstanceID, Generation: child.Generation, Until: child.LeaseUntil}
			now := time.Now().UTC()
			if renew {
				if !lease.HeldBy(instanceID, generation, now) {
					return runstore.ErrRunLeaseLost
				}
				return tx.Model(&runRow{}).Where("id = ?", runID).Update("lease_until", now.Add(ttl)).Error
			}
			next, err := lease.Acquire(child.Status, instanceID, generation, now, ttl)
			if err != nil {
				return err
			}
			return tx.Model(&runRow{}).Where("id = ?", runID).Updates(map[string]any{
				"owner_instance_id": next.Owner, "lease_until": next.Until, "execution_generation": next.Generation,
			}).Error
		}, l.runs.admissionTxOptions()...)
	})
}

// ReleaseRunLease lets the old owner relinquish its generation after an
// ancestor detaches the child. It can no longer acquire or renew that lease.
func (l *MySQLNativeFamilyChildLifecycle) ReleaseRunLease(runID, instanceID string, generation int) error {
	if strings.TrimSpace(instanceID) == "" || generation <= 0 {
		return runstore.ErrRunLeaseLost
	}
	if !strings.HasPrefix(runID, runstore.NativeRunnerChildRunPrefix) {
		return runstore.ErrRunChildConflict
	}
	ctx := context.Background()
	return RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if _, err := l.checkPublicationBinding(ctx, tx); err != nil {
				return err
			}
			var receipt mysqlNativeFamilyAttempt
			if err := tx.Where("child_run_id = ? AND project_id = ? AND verified_stage_sha256 = ? AND run_readback_sha256 = ?",
				runID, l.proof.ProjectID, l.proof.VerifiedStageSHA256, l.proof.RunReadbackSHA256).Take(&receipt).Error; err != nil {
				return mysqlChildIdentityError(err)
			}
			result := tx.Model(&runRow{}).Where("id = ? AND quota_project_id = ? AND quota_parent_run_id = ? AND owner_instance_id = ? AND execution_generation = ?",
				receipt.ChildRunID, receipt.ProjectID, receipt.ParentRunID, instanceID, generation).
				Updates(map[string]any{"owner_instance_id": "", "lease_until": nil})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return runstore.ErrRunLeaseLost
			}
			return nil
		}, l.runs.admissionTxOptions()...)
	})
}
