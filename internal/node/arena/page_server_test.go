package arena

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type pageFixture struct {
	*Manager
	handler http.Handler
	path    string
	request pageRequest
}

func newPageFixture(t *testing.T) pageFixture {
	t.Helper()
	m, err := NewManager(ManagerConfig{L2CASDir: t.TempDir(), ViewsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(m.cfg.ViewsDir, "view")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	id, err := m.registerPageRequest(t.Context(), "view", path, "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	return pageFixture{m, m.PageServerHandler(), path, pageRequest{
		Mountpoint: id, Manifest: &protocol.SnapshotManifest{SnapshotID: "snapshot"},
	}}
}

func (f pageFixture) rpc(t *testing.T, method string, body any, want int) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, httptest.NewRequest(method, "/views/view", bytes.NewReader(raw)))
	if w.Code != want {
		t.Fatalf("%s got %d (%s), want %d", method, w.Code, w.Body.String(), want)
	}
}

func TestPageRegistrationFencesDelayedRequests(t *testing.T) {
	f := newPageFixture(t)
	if _, err := f.registerPageRequest(t.Context(), "view", f.path, "different"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second registration: %v", err)
	}
	wrong := f.request
	wrong.Mountpoint.Inode++
	f.rpc(t, http.MethodPost, wrong, http.StatusBadRequest)
	f.rpc(t, http.MethodDelete, ViewIdentity{ArenaFS: true}, http.StatusConflict)
	if err := os.Rename(f.path, f.path+"-original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(f.path, 0700); err != nil {
		t.Fatal(err)
	}
	f.rpc(t, http.MethodPost, f.request, http.StatusConflict)
	f.rpc(t, http.MethodDelete, nil, http.StatusConflict)
	if err := os.Remove(f.path); err != nil {
		t.Fatalf("replacement directory was removed: %v", err)
	}
	if err := os.Rename(f.path+"-original", f.path); err != nil {
		t.Fatal(err)
	}
	f.rpc(t, http.MethodDelete, nil, http.StatusOK)
	f.rpc(t, http.MethodPost, f.request, http.StatusConflict)
	f.rpc(t, http.MethodDelete, nil, http.StatusOK)
	stage := filepath.Join(f.cfg.L2CASDir, "staging", "view")
	if err := os.MkdirAll(stage, 0700); err != nil {
		t.Fatal(err)
	}
	f.rpc(t, http.MethodDelete, nil, http.StatusConflict)
	if _, err := os.Stat(stage); err != nil {
		t.Fatal(err)
	}
}

type interruptedPageClose struct {
	path     string
	attempts int
}

func (c *interruptedPageClose) Close() error {
	c.attempts++
	if c.attempts == 1 {
		if err := os.RemoveAll(c.path); err != nil {
			return err
		}
		return errors.New("release interrupted after unmount")
	}
	return nil
}

func TestPageReleaseResumesAfterUnmount(t *testing.T) {
	f := newPageFixture(t)
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
		if err := os.WriteFile(filepath.Join(f.path, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	id, err := inspectView(f.path)
	if err != nil {
		t.Fatal(err)
	}
	id.ArenaFS, id.PageServerID, id.Mountpoint = true, f.pageServerID, f.request.Mountpoint
	closer := &interruptedPageClose{path: f.path}
	f.trackView(f.path, closer)
	if err := f.storeRegistration(t.Context(), "view", pageRegistration{SnapshotID: "snapshot", Mountpoint: id.Mountpoint, Identity: id}, false); err != nil {
		t.Fatal(err)
	}
	f.rpc(t, http.MethodDelete, id, http.StatusConflict)
	f.rpc(t, http.MethodPost, f.request, http.StatusConflict)
	f.rpc(t, http.MethodDelete, id, http.StatusOK)
	f.rpc(t, http.MethodDelete, id, http.StatusOK)
	if closer.attempts != 2 {
		t.Fatalf("close attempted %d times", closer.attempts)
	}
}
