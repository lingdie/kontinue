package hydrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	imagesapi "github.com/containerd/containerd/api/services/images/v1"
	"github.com/containerd/containerd/api/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Simulate ctr's exact-reference lookup and materialization using small files.
// A mutable tag must produce a new root without changing a live guest's old one.
func TestRootfsCacheFollowsImageDigest(t *testing.T) {
	dir := t.TempDir()
	ctr := filepath.Join(dir, "ctr")
	digestFile := filepath.Join(dir, "digest")
	t.Setenv("TEST_CTR_DIGEST", digestFile)
	script := `#!/bin/sh
set -eu
case "$4" in
  ls)
    test "$5" = 'name=="example:local"'
    printf 'example:local manifest %s\n' "$(cat "$TEST_CTR_DIGEST")"
    ;;
  mount) cp "$TEST_CTR_DIGEST" "$7/content" ;;
  unmount) exit 0 ;;
  *) exit 1 ;;
esac
`
	if err := os.WriteFile(ctr, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	driver := &GVisorSandboxDriver{cfg: GVisorDriverConfig{BaseRootfsCache: filepath.Join(dir, "cache"), CtrBinary: ctr}}
	stage := func(digest string) string {
		t.Helper()
		if err := os.WriteFile(digestFile, []byte(digest), 0600); err != nil {
			t.Fatal(err)
		}
		path, err := driver.ensureBaseRootfs(context.Background(), "example:local")
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	first := stage("sha256:first")
	if replay := stage("sha256:first"); replay != first {
		t.Fatalf("same digest changed rootfs: %s", replay)
	}
	second := stage("sha256:second")
	if first == second {
		t.Fatal("retag reused prior rootfs")
	}
	for root, want := range map[string]string{first: "sha256:first", second: "sha256:second"} {
		b, err := os.ReadFile(filepath.Join(root, "content"))
		if err != nil || string(b) != want {
			t.Fatalf("%s content %q: %v", root, b, err)
		}
	}
	if err := os.Remove(digestFile); err != nil {
		t.Fatal(err)
	}
	if _, err := driver.ensureBaseRootfs(context.Background(), "example:local"); err == nil {
		t.Fatal("unresolved tag reused cached rootfs")
	}
}

func TestRootfsMountIsPreservedUntilUnmountSucceeds(t *testing.T) {
	dir := t.TempDir()
	ctr := filepath.Join(dir, "ctr")
	busy := filepath.Join(dir, "busy")
	t.Setenv("TEST_CTR_BUSY", busy)
	if err := os.WriteFile(busy, nil, 0600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
case "$4" in
  ls) printf 'example:local manifest sha256:layer\n' ;;
  mount) printf 'mounted image contents\n' > "$7/content" ;;
  unmount) if test -f "$TEST_CTR_BUSY"; then echo 'mount still busy' >&2; exit 1; fi ;;
  *) exit 1 ;;
esac
`
	if err := os.WriteFile(ctr, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(dir, "cache")
	driver := &GVisorSandboxDriver{cfg: GVisorDriverConfig{BaseRootfsCache: cache, CtrBinary: ctr}}
	for range 2 {
		if _, err := driver.ensureBaseRootfs(context.Background(), "example:local"); err == nil || !strings.Contains(err.Error(), "mount still busy") {
			t.Fatalf("unconfirmed unmount was treated as success: %v", err)
		}
		paths, err := filepath.Glob(filepath.Join(cache, "*", "mnt", "content"))
		if err != nil || len(paths) != 1 {
			t.Fatalf("mount data was removed: %v %v", paths, err)
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(filepath.Dir(paths[0])), ".ready")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("busy stage was advertised as ready: %v", err)
		}
	}
	if err := os.Remove(busy); err != nil {
		t.Fatal(err)
	}
	root, err := driver.ensureBaseRootfs(context.Background(), "example:local")
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "content")); err != nil || string(data) != "mounted image contents\n" {
		t.Fatalf("rootfs did not recover: data=%q err=%v", data, err)
	}
}

type testImageStore struct {
	imagesapi.ImagesClient
	t     *testing.T
	ref   string
	image *imagesapi.Image
	err   error
}

func (s *testImageStore) Get(ctx context.Context, req *imagesapi.GetImageRequest, _ ...grpc.CallOption) (*imagesapi.GetImageResponse, error) {
	s.t.Helper()
	md, _ := metadata.FromOutgoingContext(ctx)
	namespaces := md.Get("containerd-namespace")
	if len(namespaces) != 1 || namespaces[0] != "k8s.io" || req.Name != s.ref {
		s.t.Fatalf("looked up %q in namespaces %v", req.Name, namespaces)
	}
	return &imagesapi.GetImageResponse{Image: s.image}, s.err
}

func TestImageIdentityReadsCurrentContainerdTarget(t *testing.T) {
	const ref = "example:local"
	cli := filepath.Join(t.TempDir(), "ctr")
	store := &testImageStore{t: t, ref: ref}
	d := &GVisorSandboxDriver{cfg: GVisorDriverConfig{Images: store, CtrBinary: cli}}
	for _, digit := range []string{"a", "b"} {
		digest := "sha256:" + strings.Repeat(digit, 64)
		store.image = &imagesapi.Image{Name: ref, Target: &types.Descriptor{Digest: digest}}
		if got, err := d.imageIdentity(t.Context(), ref); err != nil || got != ref+"@"+digest {
			t.Fatalf("image identity after retag: %q, %v", got, err)
		}
	}
	store.image.Name = "other:local"
	if _, err := d.imageIdentity(t.Context(), ref); err == nil {
		t.Fatal("accepted another image's descriptor")
	}
	store.image.Name = ref
	store.image.Target = nil
	if _, err := d.imageIdentity(t.Context(), ref); err == nil {
		t.Fatal("accepted an image without a target")
	}
	store.err = status.Error(codes.NotFound, "removed")
	if got, err := d.imageIdentity(t.Context(), ref); err != nil || got != "" {
		t.Fatalf("missing image: %q, %v", got, err)
	}

	digest := "sha256:" + strings.Repeat("c", 64)
	if err := os.WriteFile(cli, []byte("#!/bin/sh\necho 'example:local manifest "+digest+"'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	store.err = status.Error(codes.Unavailable, "temporary outage")
	if _, err := d.imageIdentity(t.Context(), ref); status.Code(err) != codes.Unavailable {
		t.Fatalf("lost image store error: %v", err)
	}
	store.err = status.Error(codes.Unimplemented, "CRI proxy")
	if got, err := d.imageIdentity(t.Context(), ref); err != nil || got != ref+"@"+digest {
		t.Fatalf("CLI fallback: %q, %v", got, err)
	}
}

// Run on a worker with ctr and an existing image in the k8s.io namespace.
func BenchmarkContainerdImageLookup(b *testing.B) {
	ref := os.Getenv("KONTINUE_BENCH_IMAGE")
	if ref == "" {
		b.Skip("set KONTINUE_BENCH_IMAGE to an exact local image name")
	}
	addr := os.Getenv("CONTAINERD_ADDRESS")
	if addr == "" {
		addr = "/run/containerd/containerd.sock"
	}
	conn, err := grpc.NewClient("unix://"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	d := &GVisorSandboxDriver{cfg: GVisorDriverConfig{CtrBinary: "ctr"}}
	want, err := d.imageIdentity(b.Context(), ref)
	if err != nil || want == "" {
		b.Fatalf("lookup %q: %q, %v", ref, want, err)
	}
	for _, mode := range []string{"ctr", "rpc"} {
		if mode == "rpc" {
			d.cfg.Images = imagesapi.NewImagesClient(conn)
		}
		b.Run(mode, func(b *testing.B) {
			for b.Loop() {
				got, err := d.imageIdentity(b.Context(), ref)
				if err != nil || got != want {
					b.Fatalf("lookup %q: got %q, want %q: %v", ref, got, want, err)
				}
			}
		})
	}
}
