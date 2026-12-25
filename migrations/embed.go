// Package migrations embeds the SQL schema so both binaries ship with it.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
