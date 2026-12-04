// Package egress builds the Linux output filter for a Carrier network namespace.
package egress

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strconv"
	"strings"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// Profiles contains immutable nft commands compiled from a single projection.
type Profiles struct {
	base    string
	tenants map[string]string
}

func decode(raw []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return err
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("egress file must contain one policy")
	}
	return nil
}

func Parse(raw []byte) (Profiles, error) {
	var file struct {
		Deny    []string              `json:"deny,omitempty"`
		Allow   []protocol.EgressRule `json:"allow"`
		Tenants json.RawMessage       `json:"tenants"`
	}
	if err := decode(raw, &file); err != nil {
		return Profiles{}, err
	}
	base, err := compileChain(&protocol.EgressPolicy{Allow: file.Allow, Deny: file.Deny}, "output", 0)
	if err != nil {
		return Profiles{}, err
	}
	// Replacing our entire table removes any profile used by a previous
	// execution. All chains for the new execution share one transaction.
	p := Profiles{base: "add table inet kontinue_egress\ndelete table inet kontinue_egress\nadd table inet kontinue_egress\n" + base}
	if file.Tenants == nil {
		return p, nil
	}
	var overrides map[string]protocol.EgressPolicy
	if err := decode(file.Tenants, &overrides); err != nil || overrides == nil {
		return Profiles{}, errors.New("tenants must be an object mapping owners to egress policies")
	}
	p.tenants = make(map[string]string, len(overrides))
	for tenant, policy := range overrides {
		if strings.TrimSpace(tenant) == "" {
			return Profiles{}, errors.New("tenant egress requires a nonempty owner")
		}
		chain, err := compileChain(&policy, "tenant", 1)
		if err != nil {
			return Profiles{}, fmt.Errorf("tenant %q egress: %w", tenant, err)
		}
		p.tenants[tenant] = chain
	}
	return p, nil
}

func (p Profiles) RulesForExecution(owner string, sandbox *protocol.EgressPolicy) (string, error) {
	if owner == "" && (len(p.tenants) != 0 || sandbox != nil) {
		return "", errors.New("tenant egress requires a tenant-bound activation")
	}
	rules := p.base + p.tenants[owner]
	if sandbox == nil {
		return rules, nil
	}
	chain, err := compileChain(sandbox, "sandbox", 2)
	if err != nil {
		return "", err
	}
	return rules + chain, nil
}

func destination(cidr string) string {
	p := netip.MustParsePrefix(cidr) // Validated before compilation.
	if p.Addr().Is4() {
		return "ip daddr " + p.String()
	}
	return "ip6 daddr " + p.String()
}

func compileChain(p *protocol.EgressPolicy, name string, priority int) (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	prefix := "add rule inet kontinue_egress " + name + " "
	var b strings.Builder
	// A drop is final. An accepted packet also traverses subsequent base
	// chains on the same hook, so each profile can only narrow earlier rules.
	fmt.Fprintf(&b, "add chain inet kontinue_egress %s { type filter hook output priority %d; policy drop; }\n", name, priority)
	b.WriteString(prefix + "oifname \"lo\" accept\n")
	b.WriteString(prefix + "ct direction reply ct state established accept\n")
	b.WriteString(prefix + "ip6 hoplimit 255 icmpv6 type { nd-neighbor-solicit, nd-neighbor-advert } accept\n")
	for _, cidr := range p.Deny {
		b.WriteString(prefix + destination(cidr) + " drop\n")
	}
	for _, r := range p.Allow {
		ports := make([]string, len(r.Ports))
		for i, port := range r.Ports {
			ports[i] = strconv.Itoa(int(port))
		}
		b.WriteString(prefix + destination(r.CIDR) + " " + r.Protocol + " dport { " + strings.Join(ports, ", ") + " } accept\n")
	}
	return b.String(), nil
}
