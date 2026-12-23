// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

const (
	businessDomainPartition = "directory"
	businessDomainEntry     = 1
	businessDomainName      = 2
)

var (
	businessDomainIDPattern  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	errBusinessDomainState   = apperr.New(apperr.Unavailable, "业务域目录数据不可用")
	errBusinessDomainChanged = apperr.New(apperr.Conflict, "业务域版本已变化或名称已存在，请刷新后重试")
)

// BusinessDomainsRepo owns the execution business domain directory. Directory
// configuration is low-churn metadata; co-locating ID and exact-name entries
// keeps a rename and both name claims in one bounded conditional batch.
type BusinessDomainsRepo struct {
	session       *gocql.Session
	table         string
	assignments   bool
	reportCatalog bool
}

var _ projectstore.BusinessDomainCatalog = (*BusinessDomainsRepo)(nil)

func OpenBusinessDomainsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*BusinessDomainsRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version == 0 || audit.Version != audit.TargetVersion || audit.Version != len(audit.History) {
		return nil, errors.New("ScyllaDB business domain catalog upgrade has not been applied")
	}
	last := audit.History[audit.Version-1]
	reportCatalog := hasBusinessReportProjectCatalogRelease(last)
	assignments := isBusinessDomainAssignmentCatalogRelease(last) || reportCatalog
	if !assignments && !isBusinessDomainCatalogRelease(last) {
		return nil, errors.New("ScyllaDB business domain catalog upgrade has not been applied")
	}
	return &BusinessDomainsRepo{session: session, table: qualifiedTable(keyspace, businessDomainTable), assignments: assignments, reportCatalog: reportCatalog}, nil
}

type businessDomainRecord struct {
	id, name  string
	payload   []byte
	active    bool
	updated   int64
	operation gocql.UUID
}

func (row businessDomainRecord) value() (domain.BusinessDomain, error) {
	var value domain.BusinessDomain
	if err := json.Unmarshal(row.payload, &value); err != nil || row.operation == (gocql.UUID{}) ||
		row.id != value.ID || row.name != value.Name || row.active != value.Active ||
		row.updated <= 0 || !value.UpdatedAt.Equal(time.Unix(0, row.updated)) || value.CreatedAt.IsZero() || value.CreatedAt.After(value.UpdatedAt) {
		return domain.BusinessDomain{}, errBusinessDomainState
	}
	return value, nil
}

func (r *BusinessDomainsRepo) BusinessDomain(id string) (domain.BusinessDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.read(ctx, id)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.BusinessDomain{}, apperr.New(apperr.NotFound, "业务域不存在")
	}
	if err != nil {
		return domain.BusinessDomain{}, err
	}
	return row.value()
}

func (r *BusinessDomainsRepo) read(ctx context.Context, id string) (businessDomainRecord, error) {
	row := businessDomainRecord{id: id}
	query := "SELECT name,payload,active,updated_ns,operation_id FROM " + r.table + " WHERE catalog=? AND entry_kind=? AND entry_key=?"
	err := r.session.QueryWithContext(ctx, query, businessDomainPartition, businessDomainEntry, id).
		Consistency(gocql.LocalSerial).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).
		Scan(&row.name, &row.payload, &row.active, &row.updated, &row.operation)
	return row, err
}

func (r *BusinessDomainsRepo) BusinessDomains() ([]domain.BusinessDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	query := "SELECT entry_key,name,payload,active,updated_ns,operation_id FROM " + r.table + " WHERE catalog=? AND entry_kind=?"
	rows := r.session.QueryWithContext(ctx, query, businessDomainPartition, businessDomainEntry).
		Consistency(gocql.LocalSerial).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(100).Iter()
	items := make([]domain.BusinessDomain, 0)
	var row businessDomainRecord
	for rows.Scan(&row.id, &row.name, &row.payload, &row.active, &row.updated, &row.operation) {
		value, err := row.value()
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		items = append(items, value)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	slices.SortFunc(items, func(a, b domain.BusinessDomain) int {
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return items, nil
}

func (r *BusinessDomainsRepo) PutBusinessDomain(value domain.BusinessDomain, expectedUpdatedAt *time.Time) error {
	value.ID, value.Name, value.Description = strings.TrimSpace(value.ID), strings.TrimSpace(value.Name), strings.TrimSpace(value.Description)
	if err := validateBusinessDomain(value); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	current, err := r.read(ctx, value.ID)
	exists := err == nil
	if !exists && !errors.Is(err, gocql.ErrNotFound) {
		return err
	}
	if expectedUpdatedAt == nil && exists ||
		expectedUpdatedAt != nil && (!exists || !time.Unix(0, current.updated).Equal(*expectedUpdatedAt)) {
		return errBusinessDomainChanged
	}
	value.CreatedAt = time.Now().UTC()
	value.UpdatedAt = value.CreatedAt
	if exists {
		previous, err := current.value()
		if err != nil || current.updated == math.MaxInt64 {
			return errBusinessDomainState
		}
		value.CreatedAt = previous.CreatedAt
		value.UpdatedAt = time.Unix(0, max(value.UpdatedAt.UnixNano(), current.updated+1)).UTC()
	}
	return r.write(ctx, value, current)
}

func validateBusinessDomain(value domain.BusinessDomain) error {
	if !businessDomainIDPattern.MatchString(value.ID) || value.ID == "all" || value.ID == "unclassified" ||
		value.Name == "" || len([]rune(value.Name)) > 100 || len([]rune(value.Description)) > 2000 {
		return apperr.New(apperr.Invalid, "业务域标识、名称或说明无效")
	}
	seen := make(map[int64]struct{})
	for _, ids := range [][]int64{value.ManagerIDs, value.ViewerIDs} {
		for _, id := range ids {
			if _, duplicate := seen[id]; id <= 0 || duplicate {
				return apperr.New(apperr.Invalid, "管理员和查看者必须为不重复的有效用户")
			}
			seen[id] = struct{}{}
		}
	}
	return nil
}

func (r *BusinessDomainsRepo) write(ctx context.Context, value domain.BusinessDomain, previous businessDomainRecord) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	updated := value.UpdatedAt.UnixNano()
	batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	if previous.updated == 0 {
		batch.Query("INSERT INTO "+r.table+" (catalog,entry_kind,entry_key,name,payload,active,updated_ns,operation_id) VALUES (?,?,?,?,?,?,?,?) IF NOT EXISTS",
			businessDomainPartition, businessDomainEntry, value.ID, value.Name, payload, value.Active, updated, operation)
	} else {
		condition := " IF updated_ns=? AND operation_id=?"
		if r.assignments && !value.Active {
			condition += " AND assignment_reservation = null"
		}
		batch.Query("UPDATE "+r.table+" SET name=?,payload=?,active=?,updated_ns=?,operation_id=? WHERE catalog=? AND entry_kind=? AND entry_key=?"+condition,
			value.Name, payload, value.Active, updated, operation, businessDomainPartition, businessDomainEntry, value.ID, previous.updated, previous.operation)
	}
	if value.Name != previous.name {
		batch.Query("INSERT INTO "+r.table+" (catalog,entry_kind,entry_key,domain_id) VALUES (?,?,?,?) IF NOT EXISTS",
			businessDomainPartition, businessDomainName, value.Name, value.ID)
		if previous.name != "" {
			batch.Query("DELETE FROM "+r.table+" WHERE catalog=? AND entry_kind=? AND entry_key=? IF domain_id=?",
				businessDomainPartition, businessDomainName, previous.name, value.ID)
		}
	}
	applied, rows, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	if err != nil {
		// A timed-out batch can still commit. Only acknowledge the exact
		// observed operation and never retry against a newer catalog version.
		proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		observed, readErr := r.read(proof, value.ID)
		if readErr == nil && observed.operation == operation && observed.updated == updated {
			return nil
		}
		return errors.Join(errBusinessDomainState, err, readErr)
	}
	if !applied {
		return errBusinessDomainChanged
	}
	return nil
}
