package repo

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"gorm.io/gorm"
)

// SetRunnerLoginModels saves an account catalog for trusted callers.
func (r *RunnersRepo) SetRunnerLoginModels(id string, ownerID int64, provider string, models []domain.CLIModel) error {
	normalized, err := domain.NormalizeCLIModels(models)
	if err != nil {
		return apperr.New(apperr.Invalid, err.Error())
	}
	_, err = r.setRunnerLoginModels(context.Background(), id, ownerID, provider, normalized, false)
	if errors.Is(err, runnerstore.ErrShareForbidden) {
		return apperr.New(apperr.Forbidden, "只能管理自己绑定的执行机器")
	}
	return err
}

func (r *RunnersRepo) SetOwnedRunnerLoginModels(ctx context.Context, id string, ownerID int64, provider string, models []domain.CLIModel) (domain.Runner, error) {
	normalized, err := runnerstore.NormalizeLoginModels(provider, models)
	if err != nil {
		return domain.Runner{}, err
	}
	return r.setRunnerLoginModels(ctx, id, ownerID, provider, normalized, true)
}

func (r *RunnersRepo) setRunnerLoginModels(ctx context.Context, id string, ownerID int64, provider string,
	models []domain.CLIModel, requireLocalLogin bool,
) (domain.Runner, error) {
	var updated domain.Runner
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row, err := r.lockRunner(tx, id)
		if err != nil {
			return err
		}
		runner := runnerFromRow(row)
		if ownerID <= 0 || runner.OwnerUserID != ownerID {
			return runnerstore.ErrShareForbidden
		}
		if requireLocalLogin && runner.RuntimeAuthMode(provider) != domain.RuntimeAuthLocal {
			return runnerstore.ErrRunnerLocalLoginRequired
		}
		runner.LoginModels = runnerstore.ReplaceLoginModels(runner.LoginModels, provider, models)
		runner.UpdatedAt = time.Now().UTC()
		if err := tx.Model(&runnerRow{}).Where("id = ?", id).Updates(map[string]any{
			"login_model_catalogs": jsonBytes(runner.LoginModels), "updated_at": runner.UpdatedAt,
		}).Error; err != nil {
			return err
		}
		updated = runner
		return nil
	}, r.admissionTxOptions()...)
	return updated, err
}
