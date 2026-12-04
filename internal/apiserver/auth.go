package apiserver

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type TenantKeys map[[32]byte]string

func OpenTenantKeys(path string) (*config.ProjectedFile[TenantKeys], error) {
	return config.OpenProjectedFile(path, parseTenantKeys)
}

func parseTenantKeys(raw []byte) (TenantKeys, error) {
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, errors.New("invalid tenant credentials file")
	}
	if len(entries) == 0 {
		return nil, errors.New("tenant credentials file is empty")
	}
	keys := make(TenantKeys, len(entries))
	for tenant, value := range entries {
		if strings.TrimSpace(tenant) == "" {
			return nil, errors.New("empty tenant identifier")
		}
		var tokens []string
		if len(value) > 0 && value[0] == '"' {
			var token string
			if err := json.Unmarshal(value, &token); err != nil {
				return nil, errors.New("invalid tenant credential")
			}
			tokens = []string{token}
		} else if err := json.Unmarshal(value, &tokens); err != nil || len(tokens) == 0 {
			return nil, errors.New("tenant requires a bearer token or a nonempty list of bearer tokens")
		}
		for _, token := range tokens {
			if strings.TrimSpace(token) == "" {
				return nil, errors.New("empty tenant credential")
			}
			hash := sha256.Sum256([]byte(token))
			if _, exists := keys[hash]; exists {
				return nil, errors.New("duplicate tenant credential")
			}
			keys[hash] = tenant
		}
	}
	return keys, nil
}

type principal struct{ tenant, sandboxID, token string }
type principalKey struct{}

const localTenant = "local"

func tenantID(ctx context.Context) string {
	p, _ := ctx.Value(principalKey{}).(principal)
	if p.tenant == "" {
		return localTenant
	}
	return p.tenant
}
func visible(ctx context.Context, owner string) bool {
	p, ok := ctx.Value(principalKey{}).(principal)
	if !ok {
		return true
	} // internal worker
	if owner == "" {
		owner = localTenant
	} // records created before tenant ownership
	return owner == p.tenant
}

var errCredential = errors.New("invalid sandbox credential")
var errOtherTenant = errors.New("resource not found")

func (s *Server) sandbox(ctx context.Context, id string) (*store.SandboxRecord, error) {
	b, err := s.cfg.Meta.GetSandbox(ctx, id)
	p, _ := ctx.Value(principalKey{}).(principal)
	if p.sandboxID != "" {
		if errors.Is(err, store.ErrNotFound) {
			return nil, errCredential
		}
		if err != nil {
			return nil, err
		}
		if p.sandboxID != id || p.token == "" || subtle.ConstantTimeCompare([]byte(b.AccessToken), []byte(p.token)) != 1 {
			return nil, errCredential
		}
		return b, nil
	}
	if err == nil && !visible(ctx, b.TenantID) {
		return nil, errOtherTenant
	}
	return b, err
}

func (s *Server) template(ctx context.Context, id string) (*store.TemplateRecord, error) {
	return visibleTemplate(ctx, s.cfg.Meta, id)
}

func visibleTemplate(ctx context.Context, sources store.SandboxSources, id string) (*store.TemplateRecord, error) {
	t, err := sources.GetTemplate(ctx, id)
	if err == nil && !visible(ctx, t.TenantID) {
		return nil, errOtherTenant
	}
	return t, err
}

func (s *Server) volume(ctx context.Context, id string) (*store.VolumeRecord, error) {
	volume, err := s.cfg.Meta.GetVolume(ctx, id)
	if err == nil && !visible(ctx, volume.TenantID) {
		return nil, errOtherTenant
	}
	return volume, err
}

func (s *Server) tenantHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isSignedFileRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		tenant := localTenant
		keys := s.cfg.TenantKeys
		if s.cfg.TenantKeyFile != nil {
			var err error
			keys, err = s.cfg.TenantKeyFile.Get()
			if err != nil {
				writeProblem(w, r, tenantAuthUnavailable, err)
				return
			}
		}
		if keys != nil {
			header := r.Header.Get("Authorization")
			scheme, token, ok := strings.Cut(header, " ")
			var exists bool
			tenant, exists = keys[sha256.Sum256([]byte(token))]
			if !ok || !strings.EqualFold(scheme, "Bearer") || !exists {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeProblem(w, r, tenantCredentialRequired, nil)
				return
			}
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, principal{tenant: tenant})))
	})
}

func isSignedFileRequest(r *http.Request) bool {
	if r.URL.Query().Get("signature") == "" || (r.Method != http.MethodGet && r.Method != http.MethodPut) {
		return false
	}
	parts := strings.Split(strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/"), "/"), "/")
	return len(parts) == 2 && parts[1] == "files"
}

// The gateway can wake or verify only the sandbox whose access credential it presents.
func (s *Server) gatewayAction(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p := principal{sandboxID: id, token: r.Header.Get(protocol.HeaderKontinueToken)}
	if p.token == "" {
		writeProblem(w, r, invalidSandboxCredential, nil)
		return
	}
	ctx := context.WithValue(r.Context(), principalKey{}, p)
	var err error
	switch r.PathValue("action") {
	case "authorize":
		_, err = s.sandbox(ctx, id)
	case "resume":
		_, err = s.ResumeSandbox(ctx, id)
	default:
		writeProblem(w, r, unknownSandboxAction, nil)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func createKeyDigest(ctx context.Context, key string) string {
	pair, _ := json.Marshal([2]string{tenantID(ctx), key})
	return fmt.Sprintf("%x", sha256.Sum256(pair))
}
