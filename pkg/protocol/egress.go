package protocol

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
)

type EgressRule struct {
	CIDR     string   `json:"cidr"`
	Protocol string   `json:"protocol"`
	Ports    []uint16 `json:"ports"`
}

type EgressPolicy struct {
	Deny  []string     `json:"deny,omitempty"`
	Allow []EgressRule `json:"allow"`
}

var ErrInvalidEgressPolicy = errors.New("invalid egress policy")

const maxEgressRules = 256
const maxEgressPorts = 64

func (p *EgressPolicy) UnmarshalJSON(data []byte) error {
	type wire EgressPolicy
	var v wire
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&v); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEgressPolicy, err)
	}
	decoded := EgressPolicy(v)
	if err := decoded.Validate(); err != nil {
		return err
	}
	*p = decoded
	return nil
}

func parseNetwork(s string) (netip.Prefix, error) {
	n, err := netip.ParsePrefix(s)
	if err != nil || n.Addr().Is4In6() || n != n.Masked() {
		return netip.Prefix{}, fmt.Errorf("%w: invalid network prefix %q", ErrInvalidEgressPolicy, s)
	}
	return n, nil
}

func (p *EgressPolicy) Validate() error {
	if p == nil {
		return nil
	}
	if p.Allow == nil || len(p.Allow)+len(p.Deny) > maxEgressRules {
		return fmt.Errorf("%w: require an allow array and at most %d rules", ErrInvalidEgressPolicy, maxEgressRules)
	}
	for _, cidr := range p.Deny {
		if _, err := parseNetwork(cidr); err != nil {
			return err
		}
	}
	for _, r := range p.Allow {
		if _, err := parseNetwork(r.CIDR); err != nil {
			return err
		}
		if (r.Protocol != "tcp" && r.Protocol != "udp") || len(r.Ports) == 0 || len(r.Ports) > maxEgressPorts || slices.Contains(r.Ports, 0) {
			return fmt.Errorf("%w: require TCP or UDP and 1 to %d positive ports", ErrInvalidEgressPolicy, maxEgressPorts)
		}
	}
	return nil
}

func (p *EgressPolicy) Clone() *EgressPolicy {
	if p == nil {
		return nil
	}
	cp := &EgressPolicy{Deny: slices.Clone(p.Deny), Allow: slices.Clone(p.Allow)}
	for i := range cp.Allow {
		cp.Allow[i].Ports = slices.Clone(cp.Allow[i].Ports)
	}
	return cp
}

type prefixRule struct {
	network netip.Prefix
	proto   string
}

// RestrictEgress returns the effective policy for a derived sandbox. An absent
// policy inherits its counterpart. A present empty allowlist denies all.
func RestrictEgress(parent, requested *EgressPolicy) (*EgressPolicy, error) {
	if err := parent.Validate(); err != nil {
		return nil, err
	}
	if err := requested.Validate(); err != nil {
		return nil, err
	}
	if requested == nil {
		return parent.Clone(), nil
	}
	if parent == nil {
		return requested.Clone(), nil
	}
	result := &EgressPolicy{Allow: []EgressRule{}}
	if len(parent.Allow) == 0 || len(requested.Allow) == 0 {
		return result, nil
	}
	denied := make(map[netip.Prefix]bool)
	for _, p := range []*EgressPolicy{parent, requested} {
		for _, cidr := range p.Deny {
			denied[netip.MustParsePrefix(cidr)] = true
		}
	}
	relevantDenies := make(map[string]bool)
	for k, ports := range commonEgressPorts(parent.Allow, requested.Allow) {
		blocked := false
		for n := range denied {
			if n.Overlaps(k.network) && n.Bits() <= k.network.Bits() {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		for n := range denied {
			if n.Overlaps(k.network) {
				relevantDenies[n.String()] = true
			}
		}
		ordered := slices.Sorted(maps.Keys(ports))
		for group := range slices.Chunk(ordered, maxEgressPorts) {
			result.Allow = append(result.Allow, EgressRule{CIDR: k.network.String(), Protocol: k.proto, Ports: group})
		}
	}
	result.Deny = slices.Sorted(maps.Keys(relevantDenies))
	slices.SortFunc(result.Allow, func(a, b EgressRule) int {
		return cmp.Or(cmp.Compare(a.CIDR, b.CIDR), cmp.Compare(a.Protocol, b.Protocol), cmp.Compare(a.Ports[0], b.Ports[0]))
	})
	if err := result.Validate(); err != nil {
		return nil, err
	}
	return result, nil
}

func commonEgressPorts(parent, requested []EgressRule) map[prefixRule]map[uint16]bool {
	// CIDR intersections are either empty or the narrower of the two prefixes.
	// Group by network and transport to combine overlapping port sets.
	matches := make(map[prefixRule]map[uint16]bool)
	parentNets := make([]netip.Prefix, len(parent))
	for i, rule := range parent {
		parentNets[i] = netip.MustParsePrefix(rule.CIDR)
	}
	for _, child := range requested {
		childNet := netip.MustParsePrefix(child.CIDR)
		childPorts := make(map[uint16]bool, len(child.Ports))
		for _, port := range child.Ports {
			childPorts[port] = true
		}
		for i, rule := range parent {
			parentNet := parentNets[i]
			if child.Protocol != rule.Protocol || !parentNet.Overlaps(childNet) {
				continue
			}
			net := childNet
			if parentNet.Bits() > net.Bits() {
				net = parentNet
			}
			key := prefixRule{network: net, proto: rule.Protocol}
			for _, port := range rule.Ports {
				if childPorts[port] {
					if matches[key] == nil {
						matches[key] = make(map[uint16]bool)
					}
					matches[key][port] = true
				}
			}
		}
	}
	return matches
}
