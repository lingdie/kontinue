package arena

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"k8s.io/utils/keymutex"
)

var ErrPageServerUnavailable = errors.New("prepare independently served ArenaFS view")

// The controller registers its exclusive mountpoint before sending a prepare.
// The page server records the mounted identity before replying, and removes the
// registration last on release. A delayed prepare cannot resurrect a retired ID.
type pageRegistration struct {
	SnapshotID string       `json:"snapshotId"`
	Mountpoint FileIdentity `json:"mountpoint"`
	Identity   ViewIdentity `json:"identity"`
	Copied     int64        `json:"copiedBytes"`
	Retiring   bool         `json:"retiring,omitempty"`
}

type pageRequest struct {
	HotPageIndices []uint32                   `json:"hotPageIndices,omitempty"`
	Manifest       *protocol.SnapshotManifest `json:"manifest"`
	Peer           string                     `json:"peer"`
	Mountpoint     FileIdentity               `json:"mountpoint"`
}

func (m *Manager) registrationPath(id string) string {
	return filepath.Join(m.cfg.L2CASDir, "page-views", id+".json")
}

// Publish only a complete record. The initial hardlink claims a new ID without
// replacing another registration; subsequent writes occur under its keyed lock.
func (m *Manager) storeRegistration(ctx context.Context, id string, record pageRegistration, initial bool) error {
	path := m.registrationPath(id)
	if err := writeWithPageReclaim(ctx, m.cfg.L2CASDir, path, 0, func() error {
		return publishRegistration(path, record, initial)
	}); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func publishRegistration(path string, record pageRegistration, initial bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".registration-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(record)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if initial {
		return os.Link(f.Name(), path)
	}
	return os.Rename(f.Name(), path)
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (m *Manager) registerPageRequest(ctx context.Context, id, path, snapshot string) (FileIdentity, error) {
	st, err := directoryIdentity(path)
	if err != nil || st == (FileIdentity{}) {
		return st, fmt.Errorf("identify ArenaFS mountpoint %s: %v", path, err)
	}
	return st, m.storeRegistration(ctx, id, pageRegistration{SnapshotID: snapshot, Mountpoint: st}, true)
}

type pageClient struct {
	http          *http.Client
	savePageHints func(*pageHints)
}

func newPageClient(socket string, save func(*pageHints)) *pageClient {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}}
	return &pageClient{http: &http.Client{Transport: transport}, savePageHints: save}
}

func (c *pageClient) call(ctx context.Context, method, path string, in, out any) error {
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://unix"+path, &body)
	if err != nil {
		return err
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("ArenaFS service returned %s: %s", resp.Status, bytes.TrimSpace(detail))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func (c *pageClient) prepare(ctx context.Context, id string, req pageRequest) (pageRegistration, error) {
	var result pageRegistration
	err := c.call(ctx, http.MethodPost, "/views/"+url.PathEscape(id), req, &result)
	if err == nil && (result.SnapshotID != req.Manifest.SnapshotID || result.Mountpoint != req.Mountpoint || result.Identity.Mountpoint != req.Mountpoint || result.Identity.PageServerID == "") {
		err = errors.New("ArenaFS service returned a different view")
	}
	return result, err
}

func (c *pageClient) release(ctx context.Context, id string, expected *ViewIdentity) error {
	var hints *pageHints
	if err := c.call(ctx, http.MethodDelete, "/views/"+url.PathEscape(id), expected, &hints); err != nil {
		return err
	}
	c.savePageHints(hints)
	return nil
}

type servedView struct {
	client   *pageClient
	id       string
	identity ViewIdentity
}

func (v *servedView) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return v.client.release(ctx, v.id, &v.identity)
}

func (m *Manager) PageServerInstance(ctx context.Context) (string, error) {
	if m.pages == nil {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var instance string
	err := m.pages.call(ctx, http.MethodGet, "/readyz", nil, &instance)
	if err == nil && instance == "" {
		err = errors.New("ArenaFS service returned no instance ID")
	}
	return instance, err
}

func (m *Manager) CheckPageServer(ctx context.Context) error {
	_, err := m.PageServerInstance(ctx)
	return err
}

func (m *Manager) PageServerTraces(ctx context.Context, q url.Values) ([]telemetry.RecordedSpan, error) {
	if m.pages == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result telemetry.DebugTraceResponse
	err := m.pages.call(ctx, http.MethodGet, protocol.PathDebugTraces+"?"+q.Encode(), nil, &result)
	return result.Spans, err
}

// PageServerHandler is served only on the worker's private Unix socket.
// Prepare and release for the same registered mountpoint are mutually exclusive.
func (m *Manager) PageServerHandler() http.Handler {
	mux := http.NewServeMux()
	locks := keymutex.NewHashed(128)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(m.pageServerID)
	})
	if m.cfg.Recorder != nil {
		mux.HandleFunc("GET "+protocol.PathDebugTraces, m.cfg.Recorder.Handler())
	}
	mux.HandleFunc("/views/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !protocol.ValidSnapshotID(id) {
			http.Error(w, "invalid view ID", http.StatusBadRequest)
			return
		}
		locks.LockKey(id)
		defer locks.UnlockKey(id)
		raw, err := os.ReadFile(m.registrationPath(id))
		if errors.Is(err, os.ErrNotExist) && r.Method == http.MethodDelete {
			// A repeated release is successful only after the view and staging are gone.
			if _, statErr := os.Lstat(filepath.Join(m.cfg.ViewsDir, id)); errors.Is(statErr, os.ErrNotExist) {
				if st, e := m.stagingIdentity(id); e == nil && st == (FileIdentity{}) {
					_ = json.NewEncoder(w).Encode(nil)
					return
				}
			}
		}
		var reg pageRegistration
		if err != nil || json.Unmarshal(raw, &reg) != nil || reg.Mountpoint == (FileIdentity{}) {
			http.Error(w, "missing or invalid ArenaFS registration", http.StatusConflict)
			return
		}
		switch r.Method {
		case http.MethodPost:
			var req pageRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Mountpoint != reg.Mountpoint ||
				req.Manifest == nil || !protocol.ValidSnapshotID(reg.SnapshotID) || validateManifestSnapshot(req.Manifest, reg.SnapshotID) != nil {
				http.Error(w, "invalid ArenaFS prepare", http.StatusBadRequest)
				return
			}
			ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
			if err := m.servePages(ctx, id, &reg, req); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			_ = json.NewEncoder(w).Encode(reg)
		case http.MethodDelete:
			var expected *ViewIdentity
			if err := json.NewDecoder(r.Body).Decode(&expected); err != nil && !errors.Is(err, io.EOF) {
				http.Error(w, "invalid release identity", http.StatusBadRequest)
				return
			}
			if expected != nil && *expected != reg.Identity {
				http.Error(w, "ArenaFS release identity changed", http.StatusConflict)
				return
			}
			hints, err := m.releaseServedPages(r.Context(), id, reg)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			_ = json.NewEncoder(w).Encode(hints)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	return mux
}

func (m *Manager) servePages(ctx context.Context, id string, reg *pageRegistration, req pageRequest) error {
	path := filepath.Join(m.cfg.ViewsDir, id)
	if reg.Retiring {
		return errors.New("ArenaFS view is being released")
	}
	if reg.Identity.PageServerID != "" {
		return verifyServedView(path, reg.Identity)
	}
	st, err := directoryIdentity(path)
	if err != nil || st != reg.Mountpoint {
		return fmt.Errorf("ArenaFS mountpoint changed: %s", id)
	}
	if st, err := m.stagingIdentity(id); err != nil || st != (FileIdentity{}) {
		return fmt.Errorf("ArenaFS staging is already occupied: %s", id)
	}
	_, copied, err := m.preparePages(ctx, path, req, false, true)
	if err != nil {
		return err
	}
	identity, err := m.DescribeView(path)
	if err == nil && identity.Mountpoint == reg.Mountpoint {
		identity.PageServerID = m.pageServerID
		reg.Identity, reg.Copied = *identity, copied
		err = m.storeRegistration(ctx, id, *reg, false)
	} else if err == nil {
		err = errors.New("ArenaFS mount covered a different directory")
	}
	if err != nil {
		return errors.Join(err, m.ReleaseView(path))
	}
	return nil
}

func (m *Manager) releaseServedPages(ctx context.Context, id string, reg pageRegistration) (*pageHints, error) {
	var hints *pageHints
	path := filepath.Join(m.cfg.ViewsDir, id)
	m.mu.RLock()
	active := m.activeViews[path] != nil
	m.mu.RUnlock()
	if active {
		// The mount may have succeeded before its identity was published.
		if reg.Identity.PageServerID == "" {
			live, err := m.DescribeView(path)
			if err != nil || !live.ArenaFS || live.Mountpoint != reg.Mountpoint {
				return nil, fmt.Errorf("unconfirmed ArenaFS mount: %s", id)
			}
			live.PageServerID = m.pageServerID
			reg.Identity = *live
		}
		if err := verifyServedView(path, reg.Identity); err != nil {
			st, statErr := directoryIdentity(path)
			if !reg.Retiring || statErr != nil || (st != reg.Mountpoint && st != (FileIdentity{})) {
				return nil, err
			}
		}
		st, err := m.stagingIdentity(id)
		if err != nil || (st != reg.Identity.Staging && !(reg.Retiring && st == (FileIdentity{}))) {
			return nil, fmt.Errorf("ArenaFS staging identity changed: %s", id)
		}
		if !reg.Retiring {
			reg.Retiring = true
			if err := m.storeRegistration(ctx, id, reg, false); err != nil {
				return nil, err
			}
		}
		hints, err = m.unmountView(path)
		if err != nil {
			return nil, err
		}
	} else if reg.Identity.PageServerID != "" {
		// The paging process itself restarted. Release only the recorded,
		// disconnected filesystem and its original staging directory.
		if err := m.ConfirmReleaseView(id, path, &reg.Identity); err != nil {
			return nil, err
		}
	} else {
		st, err := directoryIdentity(path)
		if err != nil {
			return nil, err
		}
		if stage, err := m.stagingIdentity(id); err != nil || stage != (FileIdentity{}) {
			return nil, fmt.Errorf("unconfirmed ArenaFS staging: %s", id)
		}
		if st != (FileIdentity{}) {
			if st != reg.Mountpoint {
				return nil, fmt.Errorf("ArenaFS mountpoint changed: %s", id)
			}
			if err := os.Remove(path); err != nil {
				return nil, err
			}
		}
	}
	regPath := m.registrationPath(id)
	if err := os.Remove(regPath); err != nil {
		return nil, err
	}
	return hints, syncDirectory(filepath.Dir(regPath))
}
