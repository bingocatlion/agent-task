// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"sync"

	"gorm.io/gorm/schema"
)

// MySQLExecutionCatalogTables enumerates the same models and naming strategy
// used by the ordinary MySQL catalog check.
func MySQLExecutionCatalogTables() ([]string, error) {
	var cache sync.Map
	models := allModels()
	tables := make([]string, 0, len(models))
	for _, model := range models {
		table, err := schema.Parse(model, &cache, schema.NamingStrategy{})
		if err != nil {
			return nil, err
		}
		tables = append(tables, table.Table)
	}
	return tables, nil
}
