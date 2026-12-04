package egress

import (
	"strings"
	"testing"
)

func TestCompileCarrierPolicy(t *testing.T) {
	profiles, err := Parse([]byte(`{"deny":["10.0.0.0/8"],"allow":[{"cidr":"0.0.0.0/0","protocol":"tcp","ports":[443,8443]},{"cidr":"2001:db8::/64","protocol":"udp","ports":[53]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	rules, err := profiles.RulesForExecution("", nil)
	if err != nil {
		t.Fatal(err)
	}
	previous := -1
	for _, expect := range []string{"policy drop;", "ct direction reply ct state established accept", "ip daddr 10.0.0.0/8 drop", "ip daddr 0.0.0.0/0 tcp dport { 443, 8443 } accept", "ip6 daddr 2001:db8::/64 udp dport { 53 } accept"} {
		index := strings.Index(rules, expect)
		if index <= previous {
			t.Fatalf("missing or misplaced rule %q", expect)
		}
		previous = index
	}
	if _, err := Parse([]byte(`{"allow":[]}`)); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{}`, `{"allow":null}`, `{"allow":[]}{}`, `{"allow":[],"permit":[]}`,
		`{"allow":[],"deny":["10.2.3.4/8"]}`, `{"allow":[],"deny":["::ffff:192.0.2.0/120"]}`,
		`{"allow":[{"cidr":"192.0.2.0/24","protocol":"ip","ports":[443]}]}`,
		`{"allow":[],"tenants":null}`, `{"allow":[],"tenants":{"x":{"allow":[],"incorrect":[]}}}`,
		`{"allow":[],"tenants":{" ":{"allow":[]}}}`, `{"allow":[],"tenants":{"x":null}}`,
		`{"allow":[{"cidr":"192.0.2.0/24","protocol":"udp","ports":[0]}]}`,
		`{"allow":[{"cidr":"192.0.2.0/24","protocol":"tcp"}]}`} {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("accepted invalid policy %s", raw)
		}
	}
}

func TestTenantBindingSelectsOnlyTheOwnerPolicy(t *testing.T) {
	p, err := Parse([]byte(`{"allow":[],"tenants":{"one":{"allow":[],"deny":["192.0.2.0/24"]},"two":{"allow":[],"deny":["198.51.100.0/24"]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.RulesForExecution("", nil); err == nil {
		t.Fatal("legacy activation accepted with tenant profiles")
	}
	one, err := p.RulesForExecution("one", nil)
	if err != nil || !strings.Contains(one, "192.0.2.0/24") || strings.Contains(one, "198.51.100.0/24") {
		t.Fatalf("wrong tenant profile: %v", err)
	}
	other, err := p.RulesForExecution("unlisted", nil)
	if err != nil || strings.Contains(other, "kontinue_egress tenant ") || !strings.Contains(other, "policy drop;") {
		t.Fatalf("missing operator baseline: %v", err)
	}
}
