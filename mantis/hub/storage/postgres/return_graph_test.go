// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
)

type unreadableReturnGraphTransaction struct{ pgx.Tx }

func (unreadableReturnGraphTransaction) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestReturnGraphs_RejectsUnreadableSourceRows(t *testing.T) {
	schema := &Schema{}
	if rows, err := schema.openReturnGraphs(t.Context(), unreadableReturnGraphTransaction{}, "fixture", returnContentKeys{}); rows != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("the failed graph query must return no stream")
	}
	rows := returnGraphs{returnRows: returnRows{unreadableProtectedRow{}}, schema: schema}
	if graph, err := rows.Graph(t.Context()); graph.Body != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("the unreadable graph metadata must return no content")
	}
}
