package egress

import (
	"bufio"

	"fmt"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Set KONTINUE_TEST_NETNS=1 on Linux with CAP_SYS_ADMIN, CAP_NET_ADMIN and
// iproute2, util-linux and nftables. All links and rules live in two new
// namespaces. Destroying the child processes releases both namespaces.
func TestCarrierFilterOnDualStackLinks(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_NETNS") != "1" {
		t.Skip("set KONTINUE_TEST_NETNS=1 for a Linux namespace fixture")
	}
	if err := CheckRuntime(t.Context()); err != nil {
		t.Fatal(err)
	}
	start := func(cmd *exec.Cmd) string {
		t.Helper()
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		ready, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil || ready != "ready\n" {
			t.Fatalf("fixture failed to start: %s %v", ready, err)
		}
		return strconv.Itoa(cmd.Process.Pid)
	}
	namespace := func() string {
		return start(exec.CommandContext(t.Context(), "unshare", "-n", "--", "sh", "-c", "echo ready; exec sleep 120"))
	}
	a, b := namespace(), namespace()
	run := func(pid string, argv ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "nsenter", append([]string{"-t", pid, "-n", "--"}, argv...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %s (%v)", argv[0], out, err)
		}
	}
	run(a, "ip", "link", "add", "guest0", "type", "veth", "peer", "name", "peer0")
	run(a, "ip", "link", "set", "peer0", "netns", b)
	for i, item := range []struct{ pid, dev string }{{a, "guest0"}, {b, "peer0"}} {
		run(item.pid, "ip", "link", "set", "lo", "up")
		run(item.pid, "ip", "link", "set", item.dev, "up")
		run(item.pid, "ip", "addr", "add", fmt.Sprintf("198.18.0.%d/24", i+1), "dev", item.dev)
		run(item.pid, "ip", "-6", "addr", "add", fmt.Sprintf("fd12::%d/64", i+1), "dev", item.dev, "nodad")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, pid := range []string{a, b} {
		cmd := exec.CommandContext(t.Context(), "nsenter", "-t", pid, "-n", "--", exe, "-test.run=^TestCarrierNetworkPeer$")
		cmd.Env = append(os.Environ(), "KT_PEER_ACTION=serve")
		start(cmd)
	}
	probe := func(pid, ipv4, ipv6, mode string) {
		run(pid, "env", "KT_PEER_ACTION=probe", "KT_PEER_V4="+ipv4, "KT_PEER_V6="+ipv6, "KT_PEER_EXPECT="+mode, exe, "-test.run=^TestCarrierNetworkPeer$")
	}
	probe(a, "198.18.0.2", "fd12::2", "all")
	run(a, "nft", "add", "table", "inet", "fixture_neighbor")
	profiles, err := Parse([]byte(`{
		"allow":[
			{"cidr":"198.18.0.2/32","protocol":"tcp","ports":[12345]}, {"cidr":"198.18.0.2/32","protocol":"udp","ports":[12345]},
			{"cidr":"fd12::2/128","protocol":"tcp","ports":[12345]}, {"cidr":"fd12::2/128","protocol":"udp","ports":[12345]}],
		"tenants":{"owner":{"allow":[{"cidr":"0.0.0.0/0","protocol":"tcp","ports":[12345,12346]},
			{"cidr":"::/0","protocol":"udp","ports":[12345,12346]}]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	rules, err := profiles.RulesForExecution("owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	install := func(policy string, hostMount bool) error {
		pinned, err := Install(t.Context(), "/proc/"+a+"/ns/net", "198.18.0.1", policy, hostMount)
		if err == nil {
			pinned.Close()
		}
		return err
	}
	for _, hostMount := range []bool{false, true} {
		if err := install(rules, hostMount); err != nil {
			t.Fatal(err)
		}
	}
	if err := install(rules+"invalid nft command\n", true); err == nil {
		t.Fatal("invalid transaction succeeded")
	}
	run(a, "nft", "list", "table", "inet", "fixture_neighbor")
	probe(a, "198.18.0.2", "fd12::2", "filtered")
	probe(b, "198.18.0.1", "fd12::1", "all")
	sandbox, err := profiles.RulesForExecution("owner", &protocol.EgressPolicy{Allow: []protocol.EgressRule{
		{CIDR: "::/0", Protocol: "udp", Ports: []uint16{12345, 12346}},
		{CIDR: "::/0", Protocol: "tcp", Ports: []uint16{12345, 12346}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := install(sandbox, true); err != nil {
		t.Fatal(err)
	}
	probe(a, "198.18.0.2", "fd12::2", "sandbox")
	probe(b, "198.18.0.1", "fd12::1", "all")
	base, err := profiles.RulesForExecution("different owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := install(base, true); err != nil {
		t.Fatal(err)
	}
	probe(a, "198.18.0.2", "fd12::2", "baseline")
}

// Subprocess helper executed inside the disposable namespace.
func TestCarrierNetworkPeer(t *testing.T) {
	switch os.Getenv("KT_PEER_ACTION") {
	case "":
		t.Skip("namespace subprocess")
	case "serve":
		for _, family := range []string{"4", "6"} {
			for _, port := range []string{"12345", "12346"} {
				at := net.JoinHostPort("", port)
				listener, err := net.Listen("tcp"+family, at)
				if err != nil {
					t.Fatal(err)
				}
				go func() {
					for {
						c, err := listener.Accept()
						if err != nil {
							return
						}
						_, _ = c.Write([]byte("ok"))
						c.Close()
					}
				}()
				packet, err := net.ListenPacket("udp"+family, at)
				if err != nil {
					t.Fatal(err)
				}
				go func() {
					var buf [8]byte
					for {
						_, peer, err := packet.ReadFrom(buf[:])
						if err != nil {
							return
						}
						_, _ = packet.WriteTo([]byte("ok"), peer)
					}
				}()
			}
		}
		fmt.Println("ready")
		time.Sleep(120 * time.Second)
	case "probe":
		for _, addr := range []string{os.Getenv("KT_PEER_V4"), os.Getenv("KT_PEER_V6")} {
			for _, port := range []string{"12345", "12346"} {
				for _, proto := range []string{"tcp", "udp"} {
					mode := os.Getenv("KT_PEER_EXPECT")
					want := mode == "all" || (port == "12345" && (mode == "baseline" || strings.Contains(addr, ":") == (proto == "udp")))
					if mode == "sandbox" {
						want = port == "12345" && strings.Contains(addr, ":") && proto == "udp"
					}
					c, err := net.DialTimeout(proto, net.JoinHostPort(addr, port), 500*time.Millisecond)
					reached := false
					if err == nil {
						_ = c.SetDeadline(time.Now().Add(500 * time.Millisecond))
						if proto == "udp" {
							_, _ = c.Write([]byte("echo"))
						}
						var data [8]byte
						n, err := c.Read(data[:])
						reached = err == nil && string(data[:n]) == "ok"
						c.Close()
					}
					if reached != want {
						t.Errorf("%s %s port %s: got %v, want %v", proto, addr, port, reached, want)
					}
				}
			}
		}
	default:
		t.Fatal("unknown peer action")
	}
}
