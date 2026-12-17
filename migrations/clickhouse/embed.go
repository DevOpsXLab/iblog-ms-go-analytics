// Package clickhouse embeds the analytics warehouse's ClickHouse migrations.
// Files run once each, in name order; statements are separated by ";\n".
package clickhouse

import "embed"

//go:embed *.sql
var FS embed.FS
