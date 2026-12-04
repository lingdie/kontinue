package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// Install pins the namespace checked against the CRI assignment. The returned
// descriptor stays open through runsc create/start/restore so the runtime joins
// the same namespace even if CNI replaces the original named mount.
func Install(ctx context.Context, path, podIP, rules string, hostMount bool) (*os.File, error) {
	addr, err := netip.ParseAddr(podIP)
	if err != nil || !addr.IsGlobalUnicast() || !filepath.IsAbs(path) || filepath.Clean(path) != path || rules == "" {
		return nil, errors.New("egress requires a Carrier address, namespace and ruleset")
	}
	ns, err := openNamespace(path, hostMount)
	if err != nil {
		return nil, err
	}
	if err := installPinned(ctx, ns, addr, rules, hostMount); err != nil {
		ns.Close()
		return nil, err
	}
	return ns, nil
}

// Resolve absolute symlinks such as the node's /var/run -> /run relative to
// its mount tree. Concatenating the path to /proc/1/root would follow the
// symlink back into the daemon container.
func openNamespace(path string, hostMount bool) (*os.File, error) {
	if !hostMount {
		return os.Open(path)
	}
	root, err := unix.Open("/proc/1/root", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(root)
	// Some CRI implementations return only the sandbox PID. procfs exposes
	// its namespace through a magic link, which RESOLVE_IN_ROOT cannot follow.
	// Resolve the containing directory under the node root, then allow just
	// the kernel's net entry in that procfs directory.
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) == 4 && parts[0] == "proc" && parts[2] == "ns" && parts[3] == "net" {
		pid, err := strconv.ParseUint(parts[1], 10, 31)
		if err != nil || pid == 0 {
			return nil, errors.New("Carrier procfs path requires a numeric sandbox PID")
		}
		return openProcessNetwork(root, path)
	}
	fd, err := unix.Openat2(root, path, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_IN_ROOT})
	if err != nil {
		return nil, fmt.Errorf("open Carrier network namespace: %w", err)
	}
	return os.NewFile(uintptr(fd), path), nil
}

func openProcessNetwork(root int, path string) (*os.File, error) {
	dir, err := unix.Openat2(root, filepath.Dir(path), &unix.OpenHow{Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_IN_ROOT})
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(dir, &fs); err != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return nil, errors.New("Carrier PID namespace path must resolve inside procfs")
	}
	fd, err := unix.Openat(dir, "net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func PinnedPath(ns *os.File) string {
	return "/proc/" + strconv.Itoa(os.Getpid()) + "/fd/" + strconv.FormatUint(uint64(ns.Fd()), 10)
}

func installPinned(ctx context.Context, ns *os.File, ip netip.Addr, rules string, hostMount bool) error {
	typ, err := unix.IoctlRetInt(int(ns.Fd()), unix.NS_GET_NSTYPE)
	if err != nil || typ != unix.CLONE_NEWNET {
		return errors.New("Carrier assignment must name a Linux network namespace")
	}
	target, err := ns.Stat()
	if err != nil {
		return err
	}
	if hostMount {
		// runsc resolves the OCI path in the node mount namespace.
		visible, err := os.Stat(filepath.Join("/proc/1/root", PinnedPath(ns)))
		if err != nil || !os.SameFile(visible, target) {
			return errors.New("worker namespace descriptor is not visible to the host runtime")
		}
	}
	for _, path := range []string{"/proc/1/ns/net", "/proc/self/ns/net"} {
		host, err := os.Stat(path)
		if err != nil {
			return err
		}
		if os.SameFile(host, target) {
			return errors.New("refusing to filter the worker network namespace")
		}
	}
	// Netlink operates in the target network namespace. Keep the worker
	// image's mount namespace so node OS images need no iproute2 or nft CLI.
	command := func(argv ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "nsenter", append([]string{"--net=/proc/self/fd/3", "--"}, argv...)...)
		cmd.ExtraFiles = []*os.File{ns}
		return cmd
	}
	raw, err := command("ip", "-j", "address", "show").Output()
	if err != nil {
		return fmt.Errorf("inspect Carrier network namespace: %w", err)
	}
	var links []struct {
		IfName    string `json:"ifname"`
		Addresses []struct {
			Local string `json:"local"`
		} `json:"addr_info"`
	}
	if err := json.Unmarshal(raw, &links); err != nil {
		return err
	}
	for _, link := range links {
		if link.IfName == "lo" {
			continue
		}
		for _, entry := range link.Addresses {
			if assigned, err := netip.ParseAddr(entry.Local); err == nil && assigned.Unmap() == ip.Unmap() {
				nft := command("nft", "-f", "-")
				nft.Stdin = strings.NewReader(rules)
				if out, err := nft.CombinedOutput(); err != nil {
					return fmt.Errorf("install Carrier egress rules: %w (%s)", err, strings.TrimSpace(string(out)))
				}
				return nil
			}
		}
	}
	return errors.New("Carrier network namespace does not own its assigned address")
}

// CheckRuntime verifies the worker tools and kernel in a disposable network
// namespace. Clone failure prevents the child from executing.
func CheckRuntime(ctx context.Context) error {
	if _, err := exec.LookPath("nsenter"); err != nil {
		return err
	}
	out, err := exec.CommandContext(ctx, "ip", "-j", "address", "show", "dev", "lo").Output()
	if err != nil || !json.Valid(out) {
		return errors.New("worker requires iproute2 with JSON address output")
	}
	p, err := Parse([]byte(`{"allow":[]}`))
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "nft", "-f", "-")
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNET}
	cmd.Stdin = strings.NewReader(p.base)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("probe Carrier nftables in disposable namespace: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}
