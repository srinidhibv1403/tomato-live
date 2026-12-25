package tests

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"gopkg.in/yaml.v3"

	"tomatolive/api"
)

// The specification and the router must describe the same set of endpoints.
func TestOpenAPIMatchesRouter(t *testing.T) {
	var spec struct {
		OpenAPI string                    `yaml:"openapi"`
		Paths   map[string]map[string]any `yaml:"paths"`
	}
	must(t, yaml.Unmarshal(api.Spec, &spec))
	if !strings.HasPrefix(spec.OpenAPI, "3.0") {
		t.Fatal("not an OpenAPI 3.0 document")
	}
	documented := map[string]bool{}
	for path, ops := range spec.Paths {
		for method := range ops {
			if method != "parameters" {
				documented[strings.ToUpper(method)+" "+path] = true
			}
		}
	}
	e := newEnv(t)
	router, hub, err := e.app.API(context.Background(), nil)
	must(t, err)
	defer hub.Close()
	undocumented := map[string]bool{"GET /": true, "GET /docs": true, "GET /openapi.yaml": true}
	must(t, chi.Walk(router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		k := method + " " + route
		if !documented[k] && !undocumented[k] {
			t.Errorf("%s is served but not documented", k)
		}
		delete(documented, k)
		return nil
	}))
	for k := range documented {
		t.Errorf("%s is documented but not served", k)
	}
	if r := e.do("GET", "/docs", "", nil).want(t, 200, ""); !strings.Contains(string(r.raw), "SwaggerUIBundle") {
		t.Fatal("no Swagger UI at /docs")
	}
}
