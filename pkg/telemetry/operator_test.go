package telemetry

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOperatorTraceAccessThroughCredentialRotation(t *testing.T) {
	recorder := NewFlightRecorder("worker", 4)
	path := filepath.Join(t.TempDir(), "tokens.json")
	t.Setenv("KONTINUE_TRACE_TOKEN", "static")
	t.Setenv("KONTINUE_TRACE_TOKENS_FILE", "")
	handler := OperatorCredentialsFromEnv().Handler(recorder)
	check := func(method, token string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, "/debug/traces", strings.NewReader(`[{"name":"untrusted"}]`))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s returned %d, want %d", method, w.Code, want)
		}
	}
	check(http.MethodGet, "static", 200)
	check(http.MethodPost, "static", 405)
	t.Setenv("KONTINUE_TRACE_TOKENS_FILE", path)
	handler = OperatorCredentialsFromEnv().Handler(recorder)
	publish := func(data string) {
		t.Helper()
		if err := os.WriteFile(path+".next", []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".next", path); err != nil {
			t.Fatal(err)
		}
	}
	check(http.MethodGet, "static", 503)
	publish(`["old","new"]`)
	check(http.MethodGet, "", 401)
	check(http.MethodGet, "tenant", 401)
	check(http.MethodPost, "", 401)
	check(http.MethodPost, "old", 405)
	check(http.MethodGet, "old", 200)
	check(http.MethodGet, "new", 200)
	check(http.MethodGet, "static", 401)
	publish(`["new"]`)
	check(http.MethodGet, "old", 401)
	for _, invalid := range []string{`null`, `[""]`, `[]`, `["new",1]`, `{"token":"new"}`} {
		publish(invalid)
		check(http.MethodGet, "new", 503)
	}
	publish(`["new"]`)
	check(http.MethodGet, "new", 200)
	t.Setenv("KONTINUE_TRACE_TOKENS_FILE", "")
	t.Setenv("KONTINUE_TRACE_TOKEN", "")
	handler = OperatorCredentialsFromEnv().Handler(recorder)
	check(http.MethodGet, "", 404)
	handler = recorder.OperatorHandler("")
	check(http.MethodGet, "", 404)
	if got := recorder.Query("", "", "", false, 10); len(got) != 0 {
		t.Fatalf("trace writes on the network endpoint recorded %d spans", len(got))
	}
}
