package protocol

import (
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"testing"
)

func TestRestrictEgressPreservesExactlyTheCommonDestinations(t *testing.T) {
	parent := &EgressPolicy{Deny: []string{"192.0.2.128/25"}, Allow: []EgressRule{
		{"192.0.2.0/24", "tcp", []uint16{80, 443}}, {"198.51.100.16/28", "tcp", []uint16{80}},
		{"2001:db8::/64", "udp", []uint16{53, 443}}, {"198.51.100.0/24", "udp", []uint16{443}},
	}}
	child := &EgressPolicy{Deny: []string{"192.0.2.0/27", "2001:db8::80/121"}, Allow: []EgressRule{
		{"192.0.2.0/24", "tcp", []uint16{80, 22}}, {"0.0.0.0/0", "tcp", []uint16{443}},
		{"198.51.100.0/24", "tcp", []uint16{80}}, {"2001:db8::/120", "udp", []uint16{53}},
	}}
	allows := func(p *EgressPolicy, addr netip.Addr, proto string, port uint16) bool {
		for _, cidr := range p.Deny {
			if netip.MustParsePrefix(cidr).Contains(addr) {
				return false
			}
		}
		for _, r := range p.Allow {
			if r.Protocol == proto && slices.Contains(r.Ports, port) && netip.MustParsePrefix(r.CIDR).Contains(addr) {
				return true
			}
		}
		return false
	}
	result, err := RestrictEgress(parent, child)
	if err != nil {
		t.Fatal(err)
	}
	for _, ip := range []string{"192.0.2.0", "198.51.100.0", "2001:db8::", "2001:db8:1::", "203.0.113.0"} {
		addr := netip.MustParseAddr(ip)
		for range 260 {
			for _, proto := range []string{"tcp", "udp"} {
				for _, port := range []uint16{22, 53, 80, 443} {
					if allows(result, addr, proto, port) != (allows(parent, addr, proto, port) && allows(child, addr, proto, port)) {
						t.Fatalf("incorrect intersection for %s %s %d", addr, proto, port)
					}
				}
			}
			addr = addr.Next()
		}
	}
	reverse, err := RestrictEgress(child, parent)
	if err != nil || !reflect.DeepEqual(result, reverse) {
		t.Fatal("unstable effective policy", err)
	}
	inherited, err := RestrictEgress(result, nil)
	if err != nil || !reflect.DeepEqual(inherited, result) {
		t.Fatal("lost inherited policy", err)
	}
	inherited.Allow[0].Ports[0] = 65535
	if reflect.DeepEqual(result, inherited) {
		t.Fatal("child aliases parent ports")
	}
	offline, err := RestrictEgress(result, &EgressPolicy{Allow: []EgressRule{}})
	if err != nil || offline.Allow == nil || len(offline.Allow) != 0 {
		t.Fatal("lost deny-all policy", err)
	}
	for _, raw := range []string{`{"allow":[],"notAField":1}`, `{"allow":[{"cidr":"0.0.0.0/0","ports":[0],"protocol":"tcp"}]}`, `{}`} {
		var invalid EgressPolicy
		if err := json.Unmarshal([]byte(raw), &invalid); !errors.Is(err, ErrInvalidEgressPolicy) {
			t.Fatalf("invalid policy accepted: %s", raw)
		}
	}
}
