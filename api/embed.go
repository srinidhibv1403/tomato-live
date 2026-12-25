// Package api embeds the OpenAPI document and the Swagger UI page.
package api

import _ "embed"

//go:embed openapi.yaml
var Spec []byte

//go:embed docs.html
var DocsHTML []byte
