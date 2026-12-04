// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
)

type unreadableProtectedRow struct{ pgx.Rows }

func (unreadableProtectedRow) Scan(...any) error { return io.ErrUnexpectedEOF }

func TestProtectedReturnProjection_RejectsUnreadableSourceRows(t *testing.T) {
	projections := append([]protectedReturnProjection{}, protectedReturnProjections...)
	projections = append(projections, returnProtectedMemory...)
	for _, projection := range projections {
		t.Run(projection.source, func(t *testing.T) {
			row, err := projection.convert(returnContentKeys{}, unreadableProtectedRow{})
			if !errors.Is(err, io.ErrUnexpectedEOF) || row != nil {
				t.Fatal("the unreadable source row must fail without a partial projection")
			}
		})
	}
}
