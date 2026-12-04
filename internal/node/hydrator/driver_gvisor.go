package hydrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	imagesapi "github.com/containerd/containerd/api/services/images/v1"
	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const DefaultNativeRestoreConcurrency = 4

type GVisorDriverConfig struct {
	NativeRestoreConcurrency int

	Images          imagesapi.ImagesClient
	VolumeStore     *VolumeStore
	EgressPolicy    *config.ProjectedFile[egress.Profiles]
	RunscWrapperBin string
	RunscStateRoot  string
	BundlesDir      string
	BaseRootfsCache string
	CtrBinary       string
	UseHostNsenter  bool
	VolumeRootDir   string
}

// GVisorSandboxDriver runs standalone single-root gVisor sandboxes via Rust `kontinue-runsc`
// attached directly to each pre-warmed Carrier Pod's CNI network namespace.
type GVisorSandboxDriver struct {
	cfg         GVisorDriverConfig
	rootfsLoads singleflight.Group
	restores    *semaphore.Weighted
}

func NewGVisorSandboxDriver(cfg GVisorDriverConfig) *GVisorSandboxDriver {
	if cfg.RunscWrapperBin == "" {
		cfg.RunscWrapperBin = "/usr/local/bin/kontinue-runsc"
	}
	if cfg.RunscStateRoot == "" {
		cfg.RunscStateRoot = "/run/kontinue/runsc"
	}
	if cfg.BundlesDir == "" {
		cfg.BundlesDir = "/var/lib/kontinue-arena/bundles"
	}
	if cfg.BaseRootfsCache == "" {
		cfg.BaseRootfsCache = "/var/lib/kontinue-arena/base-rootfs"
	}
	if cfg.CtrBinary == "" {
		cfg.CtrBinary = "ctr"
	}
	if cfg.VolumeRootDir == "" {
		cfg.VolumeRootDir = "/var/lib/kontinue-volumes"
	}
	if os.Getenv("KONTINUE_HOST_NSENTER") == "true" {
		cfg.UseHostNsenter = true
	}
	_ = os.MkdirAll(cfg.RunscStateRoot, 0o700)
	_ = os.MkdirAll(cfg.BundlesDir, 0o700)
	_ = os.MkdirAll(cfg.BaseRootfsCache, 0o700)
	if cfg.NativeRestoreConcurrency <= 0 {
		cfg.NativeRestoreConcurrency = DefaultNativeRestoreConcurrency
	}
	return &GVisorSandboxDriver{cfg: cfg, restores: semaphore.NewWeighted(int64(cfg.NativeRestoreConcurrency))}
}

// RunscVersion queries the wrapper in the same mount namespace used for checkpoint and restore.
func (d *GVisorSandboxDriver) RunscVersion(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := d.hostCommand(ctx, d.cfg.RunscWrapperBin, "--version")
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("query %s --version: %w", d.cfg.RunscWrapperBin, err)
	}
	line, _, _ := strings.Cut(string(out), "\n")
	line = strings.TrimSpace(line)
	version, ok := strings.CutPrefix(line, "runsc version ")
	if !ok || strings.TrimSpace(version) == "" {
		return "", errors.New("runsc did not report a version")
	}
	return line, nil
}

func (d *GVisorSandboxDriver) runHostCmdWithFileLog(ctx context.Context, logPath, bin string, args ...string) error {
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer devNull.Close()

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}

	cmd := d.hostCommand(ctx, bin, args...)
	capturework.Inherit(ctx, cmd)
	// CRITICAL: Use *os.File (NOT an os.Pipe / CombinedOutput!) so Go's cmd.Run() returns immediately
	// upon `runsc create/start/restore` exit without blocking on background `runsc-sandbox` daemons
	// that inherit container stdio file descriptors!
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	runErr := cmd.Run()
	_ = logFile.Close()
	if runErr != nil {
		out, _ := os.ReadFile(logPath)
		var exit *exec.ExitError
		if bin == "unshare" && errors.As(runErr, &exit) && exit.ExitCode() == 75 {
			return fmt.Errorf("%w: %s", errVolumeMountUnavailable, out)
		}
		return fmt.Errorf("%w (%s)", runErr, string(out))
	}
	return nil
}

func (d *GVisorSandboxDriver) hostCommand(ctx context.Context, bin string, args ...string) *exec.Cmd {
	if !d.cfg.UseHostNsenter {
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = telemetry.InjectEnv(ctx, os.Environ())
		return cmd
	}
	var envArgs []string
	for _, kv := range telemetry.InjectEnv(ctx, nil) {
		envArgs = append(envArgs, kv)
	}
	nsArgs := []string{"-t", "1", "-m", "--"}
	if len(envArgs) > 0 {
		nsArgs = append(nsArgs, "env")
		nsArgs = append(nsArgs, envArgs...)
	}
	nsArgs = append(nsArgs, bin)
	nsArgs = append(nsArgs, args...)
	return exec.CommandContext(ctx, "nsenter", nsArgs...)
}

// Limit the native restore command independently of view preparation and
// guest initialization. Both can progress while other restores are running.
func (d *GVisorSandboxDriver) runNativeRestore(ctx context.Context, logPath, bin string, args ...string) error {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.wait_native_restore")
	err := d.restores.Acquire(ctx, 1)
	telemetry.EndSpan(span, err)
	if err != nil {
		return err
	}
	defer d.restores.Release(1)
	return d.runHostCmdWithFileLog(ctx, logPath, bin, args...)
}

func (d *GVisorSandboxDriver) SwapAndStartSandboxContainer(ctx context.Context, opts SwapContainerOptions) (string, string, error) {
	if opts.RestoreMode == protocol.RestoreModeFilesystemOnly && opts.RootfsLayerPath == "" {
		return "", "", fmt.Errorf("filesystem restore requires a verified rootfs layer")
	}
	netns := opts.Slot.NetNSPath
	runscArgs := []string{"--root=" + d.cfg.RunscStateRoot}
	if opts.pinnedNetwork != nil {
		netns = egress.PinnedPath(opts.pinnedNetwork)
		runscArgs = append(runscArgs, "--network=host")
	} else if d.cfg.EgressPolicy != nil {
		return "", "", errors.New("protected activation requires a verified Carrier namespace")
	}
	rootfsDir, err := d.ensureBaseRootfs(ctx, opts.BaseImage)
	if err != nil {
		return "", "", fmt.Errorf("prepare base rootfs for %s: %w", opts.BaseImage, err)
	}

	// Each attempt owns its own bundle and cgroup, even if a slot is reused.
	cid := opts.ContainerID
	if cid == "" || filepath.Base(cid) != cid || !strings.HasPrefix(cid, "kt-") {
		return "", "", fmt.Errorf("invalid runsc instance ID")
	}
	bundleDir := filepath.Join(d.cfg.BundlesDir, cid)
	if err := os.Mkdir(bundleDir, 0o700); err != nil {
		return "", "", err
	}
	if opts.RestoreMode == protocol.RestoreModeFilesystemOnly {
		isolatedRootfs := filepath.Join(bundleDir, "rootfs")
		if err := os.MkdirAll(isolatedRootfs, 0o755); err != nil {
			return "", "", err
		}
		if err := d.copyRootfs(ctx, rootfsDir, isolatedRootfs); err != nil {
			return "", "", err
		}
		if err := applyRootfsLayer(ctx, isolatedRootfs, opts.RootfsLayerPath); err != nil {
			return "", "", err
		}
		rootfsDir = isolatedRootfs
	}

	// Keep ownership outside the OCI spec shared by checkpoint and restore.
	instance := bundleIdentity{ContainerID: cid, SlotID: opts.Slot.SlotID, PodUID: opts.Slot.PodUID,
		SandboxID: opts.SandboxID, ExecutionID: opts.ExecutionID, LifecycleID: opts.LifecycleID, ViewPath: opts.RestoreViewDir}
	rawOwner, err := json.Marshal(instance)
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(filepath.Join(bundleDir, "owner.json"), rawOwner, 0600); err != nil {
		return "", "", err
	}

	mounts := []map[string]any{
		{"destination": "/proc", "type": "proc", "source": "proc"},
		{"destination": "/dev", "type": "tmpfs", "source": "tmpfs", "options": []string{"nosuid", "strictatime", "mode=755"}},
		{"destination": "/sys", "type": "sysfs", "source": "sysfs", "options": []string{"nosuid", "noexec", "nodev", "ro"}},
		{"destination": "/tmp", "type": "tmpfs", "source": "tmpfs", "options": []string{"nosuid", "nodev", "mode=1777"}},
	}
	volumeRoot := opts.VolumeRootDir
	if volumeRoot == "" {
		volumeRoot = d.cfg.VolumeRootDir
	}
	var storeRoot *os.File
	var bindSources []string
	bindDir := filepath.Join(bundleDir, "volume-sources")
	if len(opts.Volumes) > 0 && d.cfg.VolumeStore != nil {
		storeRoot, err = d.cfg.VolumeStore.openRoot()
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", errVolumeMountUnavailable, err)
		}
		defer storeRoot.Close()
		if err := os.Mkdir(bindDir, 0o700); err != nil {
			return "", "", err
		}
	}
	for i, volume := range opts.Volumes {
		var hostPath string
		if storeRoot == nil {
			hostPath, err = prepareVolume(volumeRoot, volume)
		} else {
			// Keep the verified directory pinned until runsc has opened all
			// bind sources, even if the host remounts the export during create.
			var dir *os.File
			dir, err = openVolumeDirectory(storeRoot, volume)
			if err != nil {
				return "", "", fmt.Errorf("%w: %v", errVolumeMountUnavailable, err)
			}
			defer dir.Close()
			hostPath = filepath.Join(bindDir, strconv.Itoa(i))
			bindSources = append(bindSources, dir.Name(), fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), dir.Fd()), hostPath)
		}
		if err != nil {
			return "", "", err
		}
		options := []string{"rbind", "nosuid", "nodev"}
		if volume.ReadOnly {
			options = append(options, "ro")
		} else {
			options = append(options, "rw")
		}
		mounts = append(mounts, map[string]any{"destination": volume.MountPath, "type": "bind", "source": hostPath, "options": options})
	}

	namespaces := []map[string]string{
		{"type": "pid"},
		{"type": "ipc"},
		{"type": "uts"},
		{"type": "mount"},
	}
	if netns != "" {
		namespaces = append(namespaces, map[string]string{
			"type": "network",
			"path": netns,
		})
	} else {
		namespaces = append(namespaces, map[string]string{"type": "network"})
	}

	spec := map[string]any{
		"ociVersion": "1.0.2",
		"root": map[string]any{
			"path":     rootfsDir,
			"readonly": false,
		},
		// Keep OCI spec fields (hostname, args, env) invariant across checkpoint and restore
		// to satisfy gVisor's validateRestoreSpec; dynamic SandboxID, Hostname, AccessToken,
		// and EnvVars are injected immediately after boot/restore via ktd HeldInit!
		"hostname": "kontinue-sandbox",
		"process": map[string]any{
			"terminal": false,
			"user":     map[string]int{"uid": 0, "gid": 0},
			"cwd":      "/root",
			"args": []string{
				"/usr/local/bin/ktd",
				"--listen", fmt.Sprintf("0.0.0.0:%d", protocol.DefaultKtdPort),
			},
			"env": []string{
				"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
				"HOME=/root",
				// Not on argv: /proc/1/cmdline is world-readable. Environ is mode 0400.
				// Value is invariant across checkpoint and restore for this sandbox.
				fmt.Sprintf("KTD_BOOTSTRAP_TOKEN=%s", opts.BootstrapToken),
			},
			"capabilities": map[string]any{
				"bounding":    defaultCaps(),
				"effective":   defaultCaps(),
				"inheritable": defaultCaps(),
				"permitted":   defaultCaps(),
				"ambient":     defaultCaps(),
			},
		},
		"mounts": mounts,
		"linux": map[string]any{
			"namespaces": namespaces,
		},
	}
	restoreFromView := opts.RestoreMode == protocol.RestoreModeMemory && opts.RestoreViewDir != ""
	if !restoreFromView {
		spec["annotations"] = telemetry.InjectAnnotations(ctx, map[string]string{protocol.AnnotationSandboxID: opts.SandboxID})
	}

	rawSpec, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), rawSpec, 0o600); err != nil {
		return "", "", err
	}

	runscBin := d.cfg.RunscWrapperBin
	if len(bindSources) > 0 {
		// The gofer has its own procfs. Present ordinary bind sources in a
		// private mount namespace for create and for start (which may restore).
		// Mounts disappear with the runtime and never cover host bundle files.
		args := []string{"--mount", "--propagation", "private", "--", "sh", "-ec", mountPinnedVolumes, "sh", bindDir}
		args = append(args, bindSources...)
		args = append(args, "--", runscBin)
		runscBin, runscArgs = "unshare", append(args, runscArgs...)
	}
	args := []string{"start", cid}
	if restoreFromView {
		// runsc restore creates the instance from this bundle if it does not
		// exist. Keep the pinned network and volume namespace for the whole call.
		args = []string{"restore", "--bundle", bundleDir, "--image-path=" + opts.RestoreViewDir, "--detach", cid}
	} else if err := d.runHostCmdWithFileLog(ctx, filepath.Join(bundleDir, "create.log"), runscBin,
		append(runscArgs, "create", "--bundle", bundleDir, cid)...,
	); err != nil {
		return "", "", fmt.Errorf("kontinue-runsc create %s failed: %w", cid, err)
	}
	start := d.runHostCmdWithFileLog
	if restoreFromView {
		start = d.runNativeRestore
	}
	if err := start(ctx, filepath.Join(bundleDir, "start.log"), runscBin, append(runscArgs, args...)...); err != nil {
		_ = d.StopSandboxContainer(context.Background(), opts.Slot, cid)
		return "", "", fmt.Errorf("kontinue-runsc start/restore %s failed: %w", cid, err)
	}
	if err := d.applyHostQuota(ctx, cid, opts.CPUMillis, opts.MemoryBytes); err != nil {
		_ = d.StopSandboxContainer(context.Background(), opts.Slot, cid)
		return "", "", err
	}

	return cid, carrierGuestEndpoint(opts.Slot.PodIP), nil
}

func (d *GVisorSandboxDriver) copyRootfs(ctx context.Context, source, target string) error {
	cmd := d.hostCommand(ctx, "cp", "-a", source+"/.", target+"/")
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("copy rootfs %s into %s: %w (%s)", source, target, err, output)
	}
	return nil
}

func (d *GVisorSandboxDriver) CheckpointSandboxContainer(ctx context.Context, containerID, rawOutputDir string) error {
	if err := os.MkdirAll(rawOutputDir, 0o700); err != nil {
		return err
	}
	args := []string{
		"--root=" + d.cfg.RunscStateRoot,
		"checkpoint",
		"--compression=none",
		"--image-path=" + rawOutputDir,
		"--leave-running",
		containerID,
	}

	ckptLog := filepath.Join(filepath.Dir(rawOutputDir), "ckpt-"+containerID+".log")
	defer func() { _ = os.Remove(ckptLog) }()
	if err := d.runHostCmdWithFileLog(ctx, ckptLog, d.cfg.RunscWrapperBin, args...); err != nil {
		return fmt.Errorf("kontinue-runsc checkpoint %s failed: %w", containerID, err)
	}
	return nil
}

func (d *GVisorSandboxDriver) StopSandboxContainer(ctx context.Context, _ protocol.CarrierSlot, activeContainerID string) error {
	if activeContainerID == "" {
		return nil
	}
	root := "--root=" + d.cfg.RunscStateRoot
	if out, err := d.hostCommand(ctx, d.cfg.RunscWrapperBin, root, "delete", "--force", activeContainerID).CombinedOutput(); err != nil {
		return fmt.Errorf("delete sandbox %s: %w (%s)", activeContainerID, err, out)
	}
	if err := d.releaseHostQuota(ctx, activeContainerID); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(d.cfg.BundlesDir, activeContainerID))
}

// An empty identity means the exact reference is missing from the local image store.
func (d *GVisorSandboxDriver) imageIdentity(ctx context.Context, imageRef string) (string, error) {
	if d.cfg.Images != nil {
		lookup := metadata.AppendToOutgoingContext(ctx, "containerd-namespace", "k8s.io")
		resp, err := d.cfg.Images.Get(lookup, &imagesapi.GetImageRequest{Name: imageRef})
		switch status.Code(err) {
		case codes.OK:
			img := resp.GetImage()
			digest := img.GetTarget().GetDigest()
			hexDigest, ok := strings.CutPrefix(digest, "sha256:")
			if img.GetName() != imageRef || !ok || !protocol.ValidChunkHash(hexDigest) {
				return "", fmt.Errorf("invalid image descriptor for %s", imageRef)
			}
			return imageRef + "@" + digest, nil
		case codes.NotFound:
			return "", nil
		case codes.Unimplemented:
			// A CRI-only endpoint may omit containerd's native image service.
		default:
			return "", fmt.Errorf("resolve image %s: %w", imageRef, err)
		}
	}
	out, err := d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "images", "ls", "name=="+strconv.Quote(imageRef)).Output()
	if err != nil {
		return "", fmt.Errorf("resolve image %s: %w", imageRef, err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == imageRef {
			if len(fields) < 3 || !strings.HasPrefix(fields[2], "sha256:") {
				return "", fmt.Errorf("missing digest for %s", imageRef)
			}
			return imageRef + "@" + fields[2], nil
		}
	}
	return "", nil
}

func (d *GVisorSandboxDriver) ensureBaseRootfs(ctx context.Context, imageRef string) (string, error) {
	if imageRef == "" {
		return "", fmt.Errorf("baseImage is empty")
	}
	value, err, _ := d.rootfsLoads.Do(imageRef, func() (any, error) { return d.stageBaseRootfs(ctx, imageRef) })
	if err != nil {
		return "", err
	}
	return value.(string), nil
}

func (d *GVisorSandboxDriver) stageBaseRootfs(ctx context.Context, imageRef string) (root string, err error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.prepare_base_rootfs")
	defer func() { telemetry.EndSpan(span, err) }()
	identity, err := d.imageIdentity(ctx, imageRef)
	if err != nil {
		return "", err
	}
	if identity == "" {
		if out, err := d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "images", "pull", imageRef).CombinedOutput(); err != nil {
			return "", fmt.Errorf("ctr pull %s: %w (%s)", imageRef, err, out)
		}
		identity, err = d.imageIdentity(ctx, imageRef)
		if err != nil {
			return "", err
		}
		if identity == "" {
			return "", fmt.Errorf("pulled image %s has no local digest", imageRef)
		}
	}
	sum := sha256.Sum256([]byte(identity))
	imgKey := hex.EncodeToString(sum[:10])
	targetRootfs := filepath.Join(d.cfg.BaseRootfsCache, imgKey, "rootfs")
	readyMarker := filepath.Join(d.cfg.BaseRootfsCache, imgKey, ".ready")
	if _, err := os.Stat(readyMarker); err == nil {
		return targetRootfs, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	mntDir := filepath.Join(d.cfg.BaseRootfsCache, imgKey, "mnt")
	if err := d.removeImageMount(ctx, mntDir); err != nil {
		return "", err
	}
	if err := os.RemoveAll(targetRootfs); err != nil {
		return "", err
	}
	if err := os.MkdirAll(mntDir, 0o755); err != nil {
		return "", err
	}
	if err := os.MkdirAll(targetRootfs, 0o755); err != nil {
		return "", err
	}
	if err := d.copyMountedRootfs(ctx, imageRef, mntDir, targetRootfs); err != nil {
		return "", err
	}
	_ = os.MkdirAll(filepath.Join(targetRootfs, "root"), 0o755)
	_ = os.MkdirAll(filepath.Join(targetRootfs, "etc"), 0o755)
	// A mutable tag can move while ctr mounts it. Publish only a verified cache entry.
	current, err := d.imageIdentity(ctx, imageRef)
	if err != nil {
		return "", err
	}
	if current != identity {
		return "", fmt.Errorf("image %s changed while staging rootfs", imageRef)
	}
	if err := os.WriteFile(readyMarker, []byte(imageRef+"\n"), 0o644); err != nil {
		return "", err
	}
	return targetRootfs, nil
}

func (d *GVisorSandboxDriver) copyMountedRootfs(ctx context.Context, imageRef, mntDir, targetRootfs string) (err error) {
	// A cancelled or failed mount command can still have created a mount.
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, d.removeImageMount(clean, mntDir))
	}()
	mntOut, err := d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "images", "mount", "--rw", imageRef, mntDir).CombinedOutput()
	if err != nil && strings.Contains(string(mntOut), "already exists") {
		_ = d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "snapshots", "rm", mntDir).Run()
		mntOut, err = d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "images", "mount", "--rw", imageRef, mntDir).CombinedOutput()
	}
	if err != nil {
		return fmt.Errorf("ctr images mount %s: %w (%s)", imageRef, err, string(mntOut))
	}

	cpOut, cpErr := d.hostCommand(ctx, "cp", "-a", mntDir+"/.", targetRootfs+"/").CombinedOutput()
	if cpErr != nil {
		return fmt.Errorf("stage rootfs %s: %w (%s)", imageRef, cpErr, string(cpOut))
	}
	return nil
}

func (d *GVisorSandboxDriver) removeImageMount(ctx context.Context, dir string) error {
	// A non-recursive removal is safe for an empty staging directory.
	if err := os.Remove(dir); err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if out, err := d.hostCommand(ctx, d.cfg.CtrBinary, "-n", "k8s.io", "images", "unmount", dir).CombinedOutput(); err != nil {
		return fmt.Errorf("unmount image rootfs at %s: %w (%s)", dir, err, out)
	}
	return os.RemoveAll(dir)
}

func defaultCaps() []string {
	return []string{
		"CAP_CHOWN",
		"CAP_DAC_OVERRIDE",
		"CAP_FSETID",
		"CAP_FOWNER",
		"CAP_MKNOD",
		"CAP_NET_RAW",
		"CAP_SETGID",
		"CAP_SETUID",
		"CAP_SETFCAP",
		"CAP_SETPCAP",
		"CAP_NET_BIND_SERVICE",
		"CAP_SYS_CHROOT",
		"CAP_KILL",
		"CAP_AUDIT_WRITE",
		// Needed so ktd can pidfd_getfd + shutdown external sockets during freeze.
		"CAP_SYS_PTRACE",
	}
}
