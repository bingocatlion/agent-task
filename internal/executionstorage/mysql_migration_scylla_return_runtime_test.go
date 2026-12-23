// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestScyllaMySQLOrdinaryReturnMarkersRefuseConfiguredStartup(t *testing.T) {
	for _, marker := range []string{scyllaMySQLActivationBaselineTable, scyllaMySQLOrdinaryReturnTable, scyllaMySQLFirstWriteTable} {
		t.Run(marker, func(t *testing.T) {
			db := sql.OpenDB(ordinaryReturnFenceTestConnector{marker: marker})
			defer db.Close()
			for _, role := range []string{"api", "worker"} {
				intent := MySQLReverseRuntimeIntent{
					CandidateIdentitySHA256: strings.Repeat("a", 64),
					AuthorizationSHA256:     strings.Repeat("b", 64),
					ProcessRole:             role,
				}
				if err := CheckMySQLReverseRuntimeStartup(t.Context(), db, &intent); !errors.Is(err, ErrScyllaMySQLOrdinaryReturnFenced) {
					t.Fatalf("%s startup did not return the exact fence: %v", role, err)
				}
			}
		})
	}
}

type ordinaryReturnFenceTestConnector struct {
	marker string
}

func (c ordinaryReturnFenceTestConnector) Connect(context.Context) (driver.Conn, error) {
	return ordinaryReturnFenceTestConnection{marker: c.marker}, nil
}

func (c ordinaryReturnFenceTestConnector) Driver() driver.Driver { return nil }

type ordinaryReturnFenceTestConnection struct{ marker string }

func (c ordinaryReturnFenceTestConnection) Close() error { return nil }
func (c ordinaryReturnFenceTestConnection) Begin() (driver.Tx, error) {
	return nil, errors.New("prepared return startup must stop before the SQL 056 journal transaction")
}
func (c ordinaryReturnFenceTestConnection) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepared query")
}

func (c ordinaryReturnFenceTestConnection) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	marked := false
	for _, arg := range args {
		marked = marked || arg.Value == c.marker
	}
	if strings.Contains(query, "SELECT @@GLOBAL.server_uuid") {
		return &ordinaryReturnFenceTestRow{
			columns: []string{"uuid", "database", "account", "marked", "mongo", "mongo_family", "scylla", "writable", "no_roles"},
			values:  []driver.Value{"server-uuid", "candidate", "prospective@%", false, false, false, marked, true, true},
		}, nil
	}
	if strings.Contains(query, "FROM information_schema.TABLES") {
		return &ordinaryReturnFenceTestRow{columns: []string{"marked"}, values: []driver.Value{marked}}, nil
	}
	return nil, errors.New("unexpected startup query after marker discovery")
}

type ordinaryReturnFenceTestRow struct {
	columns []string
	values  []driver.Value
}

func (r *ordinaryReturnFenceTestRow) Columns() []string { return r.columns }
func (r *ordinaryReturnFenceTestRow) Close() error      { return nil }
func (r *ordinaryReturnFenceTestRow) Next(dest []driver.Value) error {
	if r.values == nil {
		return io.EOF
	}
	copy(dest, r.values)
	r.values = nil
	return nil
}
