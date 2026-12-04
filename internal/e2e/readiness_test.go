package e2e_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/apiserver"
	"github.com/kontinue-sh/kontinue/internal/gateway"
	"github.com/kontinue-sh/kontinue/internal/store"
)

type metadataProbe struct {
	store.MetadataStore
	failure error
}

func (p *metadataProbe) Ping(context.Context) error { return p.failure }

type catalogProbe struct {
	store.RuntimeCatalog
	failure error
}

func (p *catalogProbe) Ping(context.Context) error { return p.failure }

func TestReadinessTracksRequiredDependencies(t *testing.T) {
	meta := &metadataProbe{MetadataStore: store.NewMemoryMetadataStore()}
	catalog := &catalogProbe{RuntimeCatalog: store.NewMemoryRuntimeCatalog()}
	api := apiserver.NewServer(apiserver.ServerConfig{Meta: meta, Catalog: catalog})
	defer api.Close()
	edge := gateway.NewGateway(gateway.Config{Catalog: catalog}).Handler()
	check := func(h http.Handler, path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%s: %d %q", path, w.Code, w.Body.String())
		}
	}
	for _, tc := range []struct {
		pg, redis                bool
		apiStatus, gatewayStatus int
	}{
		{true, true, 200, 200}, {false, true, 503, 200}, {true, false, 503, 503}, {true, true, 200, 200},
	} {
		meta.failure, catalog.failure = nil, nil
		if !tc.pg {
			meta.failure = errors.New("private database detail")
		}
		if !tc.redis {
			catalog.failure = errors.New("private catalog detail")
		}
		check(api.Handler(), "/readyz", tc.apiStatus)
		check(edge, "/readyz", tc.gatewayStatus)
		check(api.Handler(), "/healthz", http.StatusOK)
		check(edge, "/healthz", http.StatusOK)
	}
}
