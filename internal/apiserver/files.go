package apiserver

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

const maxFileURLTTL = 3600

var errFileKeysUnavailable = errors.New("file URL signing keys unavailable")

func (s *Server) signingKeys() (config.SecretList, error) {
	if s.cfg.FileURLKeyFile == nil {
		return s.staticFileKeys, nil
	}
	keys, err := s.cfg.FileURLKeyFile.Get()
	if err != nil {
		return nil, errors.Join(errFileKeysUnavailable, err)
	}
	return keys, nil
}

type SignedFileURLRequest struct {
	Path             string `json:"path"`
	Operation        string `json:"operation"`
	ExpiresInSeconds int64  `json:"expiresInSeconds,omitempty"`
}

type SignedFileURLResponse struct {
	URL       string `json:"url"`
	Path      string `json:"path"`
	Operation string `json:"operation"`
	ExpiresAt int64  `json:"expiresAtUnixSeconds"`
}

func normalizeFileOperation(operation string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(operation)) {
	case "read", "download":
		return "read", true
	case "write", "upload":
		return "write", true
	default:
		return "", false
	}
}

func (s *Server) createSignedFileURL(ctx context.Context, sandboxID string, req SignedFileURLRequest) (*SignedFileURLResponse, error) {
	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if sbx.AccessToken == "" {
		return nil, errCredential
	}
	if !filepath.IsAbs(req.Path) || strings.ContainsRune(req.Path, 0) {
		return nil, fmt.Errorf("file URL path must be absolute")
	}
	operation, ok := normalizeFileOperation(req.Operation)
	if !ok {
		return nil, fmt.Errorf("file URL operation must be read or write")
	}
	expiresIn := req.ExpiresInSeconds
	if expiresIn == 0 {
		expiresIn = 300
	}
	if expiresIn < 1 || expiresIn > maxFileURLTTL {
		return nil, fmt.Errorf("file URL expiry must be between 1 and 3600 seconds")
	}
	expiresAt := time.Now().Unix() + expiresIn
	keys, err := s.signingKeys()
	if err != nil {
		return nil, err
	}
	signature := base64.RawURLEncoding.EncodeToString(fileURLMAC(keys[0], sandboxID, operation, req.Path, expiresAt, sbx.AccessToken))
	query := url.Values{}
	query.Set("v", "2")
	query.Set("path", req.Path)
	query.Set("operation", operation)
	query.Set("expiresAt", strconv.FormatInt(expiresAt, 10))
	query.Set("signature", signature)
	return &SignedFileURLResponse{
		URL:       "/v1/sandboxes/" + url.PathEscape(sandboxID) + "/files?" + query.Encode(),
		Path:      req.Path,
		Operation: operation,
		ExpiresAt: expiresAt,
	}, nil
}

func fileURLMAC(key []byte, sandboxID, operation, path string, expiresAt int64, token string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, sandboxID)
	_, _ = io.WriteString(mac, "\x00")
	_, _ = io.WriteString(mac, operation)
	_, _ = io.WriteString(mac, "\x00")
	_, _ = io.WriteString(mac, path)
	_, _ = io.WriteString(mac, "\x00")
	_, _ = io.WriteString(mac, strconv.FormatInt(expiresAt, 10))
	if token != "" {
		_, _ = io.WriteString(mac, "\x00"+token)
	}
	return mac.Sum(nil)
}

func (s *Server) verifyFileURL(r *http.Request, sbx *store.SandboxRecord) (string, string, error) {
	query := r.URL.Query()
	path := query.Get("path")
	operation, ok := normalizeFileOperation(query.Get("operation"))
	if !ok || !filepath.IsAbs(path) || strings.ContainsRune(path, 0) {
		return "", "", errCredential
	}
	expiresAt, err := strconv.ParseInt(query.Get("expiresAt"), 10, 64)
	if err != nil || expiresAt <= time.Now().Unix() {
		return "", "", errCredential
	}
	provided, err := base64.RawURLEncoding.DecodeString(query.Get("signature"))
	if err != nil {
		return "", "", errCredential
	}
	token := sbx.AccessToken
	switch query.Get("v") {
	case "2":
		if token == "" {
			return "", "", errCredential
		}
	case "":
		// Old signatures named only the public ID. Accept one only if this
		// record existed even at the earliest time the URL could be issued.
		if sbx.CreatedAt.IsZero() || sbx.CreatedAt.After(time.Unix(expiresAt-maxFileURLTTL, 0)) {
			return "", "", errCredential
		}
		token = ""
	default:
		return "", "", errCredential
	}
	keys, err := s.signingKeys()
	if err != nil {
		return "", "", err
	}
	for _, key := range keys {
		if hmac.Equal(provided, fileURLMAC(key, sbx.SandboxID, operation, path, expiresAt, token)) {
			return operation, path, nil
		}
	}
	return "", "", errCredential
}

func (s *Server) serveSignedFile(w http.ResponseWriter, r *http.Request, sandboxID string) {
	sbx, err := s.cfg.Meta.GetSandbox(r.Context(), sandboxID)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, invalidSandboxCredential, nil)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	operation, path, err := s.verifyFileURL(r, sbx)
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	if (operation == "read" && r.Method != http.MethodGet) || (operation == "write" && r.Method != http.MethodPut) {
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	// Resume re-reads metadata under the lifecycle lock. Bind that lookup to
	// the same instance even if a caller deletes and recreates its public ID.
	ctx := context.WithValue(r.Context(), principalKey{}, principal{sandboxID: sandboxID, token: sbx.AccessToken})
	switch sbx.State {
	case store.SandboxStateSuspended:
		sbx, err = s.ResumeSandbox(ctx, sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
	case store.SandboxStateRunning:
	default:
		writeProblem(w, r, transitionInProgress, nil)
		return
	}
	requestID := rand.Text()
	route, err := s.cfg.Catalog.AdmitRoute(ctx, sandboxID, requestID)
	if errors.Is(err, store.ErrNotFound) {
		sbx, err = s.ResumeSandbox(ctx, sandboxID)
		if err == nil {
			route, err = s.cfg.Catalog.AdmitRoute(ctx, sandboxID, requestID)
		}
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	ctx, finish := store.TrackAdmission(ctx, s.cfg.Catalog, sandboxID, requestID)
	defer finish()
	if (route.AccessDigest != "" && route.AccessDigest != protocol.AccessDigest(sbx.AccessToken)) || route.ExecutionID != sbx.ExecutionID || route.LifecycleID != sbx.LifecycleID || route.SlotID != sbx.CurrentSlotID || route.NodeID != sbx.CurrentNodeID {
		writeLifecycleError(w, r, store.ErrStaleExecutionFence)
		return
	}
	addr := route.PodIP
	if _, _, splitErr := net.SplitHostPort(addr); splitErr != nil {
		addr = net.JoinHostPort(addr, strconv.Itoa(protocol.DefaultKtdPort))
	}

	if operation == "read" {
		body, length, err := s.ktdClient.OpenFile(ctx, addr, sbx.AccessToken, path)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		defer body.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		if length >= 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		}
		_, _ = io.Copy(w, body)
		return
	}

	if err := s.ktdClient.WriteFileStreamN(ctx, addr, sbx.AccessToken, path, r.Body, r.ContentLength); err != nil {
		if errors.Is(err, protocol.ErrFileTooLarge) {
			writeProblem(w, r, lifecycleProblem{http.StatusRequestEntityTooLarge, publicError{"file_too_large", "file upload exceeds 64 MiB"}}, nil)
			return
		}
		writeLifecycleError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
