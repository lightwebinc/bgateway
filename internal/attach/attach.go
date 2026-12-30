// Package attach binds a network to the kernel of a site gateway: one
// routing table (a Linux VRF) per network, the network's data device and
// its attachments in that table and no other, and the routes the gateway
// installs and removes there.
//
// An attachment is how a tenant's packets reach the network's table. Its
// kind is a word, so more can follow: "tun" is the network's own routed
// device, "vlan" a tagged (IEEE 802.1Q) sub-interface of a trunk. Stacked
// tags, VXLAN and tunnels are kinds that are not built.
//
// Everything is done with ip(8) through a Runner, so tests run with no
// privilege and nothing here is tied to one way of speaking to the kernel.
package attach

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Attachment kinds.
const (
	KindTUN  = "tun"
	KindVLAN = "vlan"
)

// DefaultProto is the routing protocol number the gateway's routes carry,
// so a site's routing daemon can pick them out and the gateway removes only
// its own. It is a number nothing in Taken names.
const DefaultProto = 201

// Taken are the routing protocol numbers that belong to someone: the
// kernel's own, those iproute2 and the Linux headers name, and those FRR
// gives its daemons. A routing daemon treats routes under its own number as
// its own (FRR's zebra does not redistribute them as kernel routes, and
// leaves or removes them as it sees fit), so the gateway takes none of
// them.
var Taken = map[int]string{
	0: "unspec", 1: "redirect", 2: "kernel", 3: "boot", 4: "static",
	8: "gated", 9: "ra", 10: "mrt", 11: "zebra", 12: "bird", 13: "dnrouted", 14: "xorp", 15: "ntk", 16: "dhcp", 17: "mrouted",
	18: "keepalived", 42: "babel", 84: "ovn", 99: "openr",
	186: "bgp", 187: "isis", 188: "ospf", 189: "rip", 190: "ripng (FRR)", 191: "nhrp (FRR)", 192: "eigrp", 193: "ldp (FRR)",
	194: "sharp (FRR)", 195: "pbr (FRR)", 196: "static (FRR)", 197: "openfabric (FRR)", 198: "srte (FRR)",
}

// unreachableMetric is the metric of the table's last route: a packet with
// no route in a network's table is refused there and never looked up in
// another table.
const unreachableMetric = "4278198272"

// ErrConfig is a binding that cannot be made.
var ErrConfig = errors.New("attach: bad configuration")

// Runner runs ip with args and returns what it printed.
type Runner interface {
	Run(ctx context.Context, args ...string) ([]byte, error)
}

// IP runs the ip command found at Path. When Path is empty the command is
// looked for in ipDirs, in order, and never by the PATH of the environment:
// the gateway runs it with the right to change the host's network.
type IP struct{ Path string }

// ipDirs is where ip is looked for.
var ipDirs = []string{"/usr/sbin", "/sbin", "/usr/bin", "/bin"}

// findIP is the first ip in dirs that is a file this process may run.
func findIP(dirs []string) (string, error) {
	for _, d := range dirs {
		p := filepath.Join(d, "ip")
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0 {
			return p, nil
		}
	}
	return "", fmt.Errorf("ip: not found in %s", strings.Join(dirs, ", "))
}

// Run runs one command.
func (r IP) Run(ctx context.Context, args ...string) ([]byte, error) {
	path := r.Path
	if path == "" {
		var err error
		if path, err = findIP(ipDirs); err != nil {
			return nil, err
		}
	}
	out, err := exec.CommandContext(ctx, path, args...).CombinedOutput() //nolint:gosec // the arguments are checked names and numbers
	if err != nil {
		return out, fmt.Errorf("ip %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// Attachment is one hand-off to a tenant.
type Attachment struct {
	// Kind is KindTUN or KindVLAN.
	Kind string
	// Interface is the attachment's interface: for a TUN the network's
	// device (empty means that), for a VLAN the sub-interface to make
	// (empty means PARENT.ID).
	Interface string
	// Parent and VLAN are a VLAN's trunk and its tag, 1 to 4094.
	Parent string
	VLAN   int
	// Addresses are put on the interface: the gateway's addresses toward
	// the tenant.
	Addresses []netip.Prefix
}

// Network is one network's binding.
type Network struct {
	// VRF is the routing table's device and Table its number.
	VRF   string
	Table uint32
	// Device is the network's data device: a TUN the gateway holds open.
	// Every route the gateway installs points at it.
	Device string
	// MTU is put on the device.
	MTU int
	// Address is the gateway's own address in the network, put on the
	// device.
	Address netip.Addr
	// Attachments are the hand-offs: at least one.
	Attachments []Attachment
	// Proto marks the gateway's routes; zero is DefaultProto.
	Proto int
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,14}$`)

func checkName(what, s string) error {
	if !nameRE.MatchString(s) {
		return fmt.Errorf("%w: %s %q is not an interface name (1 to 15 letters, digits, '_', '.', '-')", ErrConfig, what, s)
	}
	return nil
}

// name is the attachment's interface under n.
func (a *Attachment) name(n *Network) string {
	switch {
	case a.Interface != "":
		return a.Interface
	case a.Kind == KindTUN:
		return n.Device
	}
	return a.Parent + "." + strconv.Itoa(a.VLAN)
}

// Validate checks a gateway's networks together: each is well formed, and
// no table, device, interface or tag of a trunk belongs to two of them, so
// every attachment is bound to exactly one network.
func Validate(nets []Network) error {
	taken := map[string]string{}
	take := func(key, who string) error {
		if was, ok := taken[key]; ok {
			return fmt.Errorf("%w: %s is used by %s and by %s", ErrConfig, key, was, who)
		}
		taken[key] = who
		return nil
	}
	for i := range nets {
		n := &nets[i]
		who := "network " + n.VRF
		if err := checkName("vrf", n.VRF); err != nil {
			return err
		}
		if err := checkName("device", n.Device); err != nil {
			return err
		}
		switch {
		case n.Table == 0 || (n.Table >= 253 && n.Table <= 255):
			return fmt.Errorf("%w: %s: table %d is the kernel's own", ErrConfig, who, n.Table)
		case n.MTU < 1280 || n.MTU > 65535:
			return fmt.Errorf("%w: %s: device MTU %d", ErrConfig, who, n.MTU)
		case !n.Address.Is6() || n.Address.Is4In6() || n.Address.Zone() != "":
			return fmt.Errorf("%w: %s: address %v is not IPv6", ErrConfig, who, n.Address)
		case n.Proto < 0 || n.Proto > 255:
			return fmt.Errorf("%w: %s: route protocol %d", ErrConfig, who, n.Proto)
		case n.Proto != 0 && Taken[n.Proto] != "":
			return fmt.Errorf("%w: %s: route protocol %d is %s's: a routing daemon would take the gateway's routes for its own", ErrConfig, who, n.Proto, Taken[n.Proto])
		case len(n.Attachments) == 0:
			return fmt.Errorf("%w: %s has no attachment", ErrConfig, who)
		}
		for _, k := range []string{"interface " + n.VRF, "interface " + n.Device, "table " + strconv.FormatUint(uint64(n.Table), 10)} {
			if err := take(k, who); err != nil {
				return err
			}
		}
		tuns := 0
		for j := range n.Attachments {
			a := &n.Attachments[j]
			for _, p := range a.Addresses {
				if !p.IsValid() || !p.Addr().Is6() || p.Addr().Is4In6() || p.Addr().Zone() != "" {
					return fmt.Errorf("%w: %s: attachment address %v is not IPv6", ErrConfig, who, p)
				}
			}
			switch a.Kind {
			case KindTUN:
				if tuns++; tuns > 1 {
					return fmt.Errorf("%w: %s: a network has one device, so one TUN attachment", ErrConfig, who)
				}
				if a.Parent != "" || a.VLAN != 0 || (a.Interface != "" && a.Interface != n.Device) {
					return fmt.Errorf("%w: %s: a TUN attachment is the network's device %s", ErrConfig, who, n.Device)
				}
			case KindVLAN:
				if err := checkName("parent", a.Parent); err != nil {
					return err
				}
				if a.VLAN < 1 || a.VLAN > 4094 {
					return fmt.Errorf("%w: %s: VLAN id %d", ErrConfig, who, a.VLAN)
				}
				if err := checkName("interface", a.name(n)); err != nil {
					return err
				}
				if err := take("interface "+a.name(n), who); err != nil {
					return err
				}
				if err := take(fmt.Sprintf("VLAN %d of %s", a.VLAN, a.Parent), who); err != nil {
					return err
				}
			default:
				return fmt.Errorf("%w: %s: attachment kind %q is not built (tun, vlan)", ErrConfig, who, a.Kind)
			}
		}
	}
	// A trunk carries tags; it is no network's device.
	for i := range nets {
		for _, a := range nets[i].Attachments {
			if a.Kind != KindVLAN {
				continue
			}
			if was, ok := taken["interface "+a.Parent]; ok {
				return fmt.Errorf("%w: trunk %s is also an interface of %s", ErrConfig, a.Parent, was)
			}
		}
	}
	return nil
}

// Binding is a network bound to the kernel.
type Binding struct {
	r      Runner
	n      Network
	undo   [][]string // commands that take back what Bind did, last first
	routes map[netip.Prefix]bool
}

func (b *Binding) table() string { return strconv.FormatUint(uint64(b.n.Table), 10) }
func (b *Binding) proto() string {
	if b.n.Proto == 0 {
		return strconv.Itoa(DefaultProto)
	}
	return strconv.Itoa(b.n.Proto)
}

// Bind binds n: it makes the VRF (or takes one that exists with the same
// table), closes the table with an unreachable default route, puts the
// device in it with its MTU and address, and makes each VLAN attachment's
// sub-interface there, marked as the gateway's. The device must exist: the
// gateway has it open. A sub-interface that exists already is refused,
// unless it is one a killed gateway left (leftover): that one is removed
// and made again. So is a VRF a killed gateway left (vrfMarked, allMarked): one
// carrying the gateway's mark, with nothing in it but sub-interfaces a
// gateway marked; it may have had another table. Any other VRF that was
// there is used, when its table is the network's, and left when the
// gateway stops, with its closing routes. If any step fails, what was done
// is undone.
func Bind(ctx context.Context, r Runner, n Network) (*Binding, error) {
	if err := Validate([]Network{n}); err != nil {
		return nil, err
	}
	b := &Binding{r: r, n: n, routes: map[netip.Prefix]bool{}}
	run := func(undo []string, args ...string) error {
		if _, err := r.Run(ctx, args...); err != nil {
			return err
		}
		if undo != nil {
			b.undo = append(b.undo, undo)
		}
		return nil
	}
	fail := func(err error) (*Binding, error) {
		_ = b.Close(context.WithoutCancel(ctx))
		return nil, err
	}
	out, err := r.Run(ctx, "-d", "link", "show", "dev", n.VRF)
	made := err != nil
	if !made && vrfMarked(out, n.VRF) {
		// A VRF a gateway made: one a killed gateway left is removed and
		// made again. One that holds a device no gateway marked (a TUN a
		// running gateway has open) is no leftover: it is used as found.
		slaves, err := r.Run(ctx, "-o", "link", "show", "master", n.VRF)
		if err != nil {
			return fail(err)
		}
		if allMarked(slaves) {
			if _, err := r.Run(ctx, "link", "del", "dev", n.VRF); err != nil {
				return fail(err)
			}
			made = true
		}
	}
	switch {
	case made: // no such device: make it
		if err := run([]string{"link", "del", "dev", n.VRF}, "link", "add", n.VRF, "type", "vrf", "table", b.table()); err != nil {
			return fail(err)
		}
		if err := run(nil, "link", "set", "dev", n.VRF, "alias", vrfMark); err != nil {
			return fail(err)
		}
	case !vrfTable(out, b.table()):
		return fail(fmt.Errorf("%w: %s exists and is not a VRF of table %s", ErrConfig, n.VRF, b.table()))
	}
	if err := run(nil, "link", "set", "dev", n.VRF, "up"); err != nil {
		return fail(err)
	}
	for _, fam := range []string{"-6", "-4"} {
		// In a VRF that was there before, the closing route stays when the
		// gateway stops: it may be the operator's own.
		var undo []string
		if made {
			undo = []string{fam, "route", "del", "unreachable", "default", "metric", unreachableMetric, "table", b.table()}
		}
		if err := run(undo,
			fam, "route", "replace", "unreachable", "default", "metric", unreachableMetric, "table", b.table()); err != nil {
			return fail(err)
		}
	}
	up := func(dev string, mtu int, addrs []netip.Prefix) error {
		if err := run(nil, "link", "set", "dev", dev, "master", n.VRF); err != nil {
			return err
		}
		if mtu > 0 {
			if err := run(nil, "link", "set", "dev", dev, "mtu", strconv.Itoa(mtu)); err != nil {
				return err
			}
		}
		if err := run(nil, "link", "set", "dev", dev, "up"); err != nil {
			return err
		}
		for _, a := range addrs {
			if err := run(nil, "-6", "addr", "add", a.String(), "dev", dev, "nodad"); err != nil {
				return err
			}
		}
		return nil
	}
	devAddrs := []netip.Prefix{netip.PrefixFrom(n.Address, 128)}
	for _, a := range n.Attachments {
		if a.Kind == KindTUN {
			devAddrs = append(devAddrs, a.Addresses...)
		}
	}
	if err := up(n.Device, n.MTU, devAddrs); err != nil {
		return fail(err)
	}
	for i := range n.Attachments {
		a := &n.Attachments[i]
		if a.Kind != KindVLAN {
			continue
		}
		name := a.name(&n)
		if out, err := r.Run(ctx, "-d", "link", "show", "dev", name); err == nil {
			// One a gateway left behind when it was killed (the same parent
			// and number, and the mark a gateway puts on what it makes) is
			// removed and made again; any other interface of that name is
			// someone else's.
			if !leftover(out, name, a.Parent, a.VLAN) {
				return fail(fmt.Errorf("%w: interface %s exists already and is not this gateway's: a gateway makes its own sub-interface", ErrConfig, name))
			}
			if _, err := r.Run(ctx, "link", "del", "dev", name); err != nil {
				return fail(err)
			}
		}
		if err := run([]string{"link", "del", "dev", name},
			"link", "add", "link", a.Parent, "name", name, "type", "vlan", "id", strconv.Itoa(a.VLAN)); err != nil {
			return fail(err)
		}
		if err := run(nil, "link", "set", "dev", name, "alias", mark(a.Parent, a.VLAN)); err != nil {
			return fail(err)
		}
		if err := up(name, 0, a.Addresses); err != nil {
			return fail(err)
		}
	}
	return b, nil
}

// mark is the alias a gateway sets on a sub-interface it makes.
func mark(parent string, vlan int) string { return "bgw-site:" + parent + "." + strconv.Itoa(vlan) }

// leftover reports whether `ip -d link show` describes a sub-interface a
// gateway made: name on parent, an 802.1Q VLAN of that number, carrying the
// gateway's mark for exactly that parent and number.
func leftover(out []byte, name, parent string, vlan int) bool {
	f := strings.Fields(string(out))
	on, id, marked := false, false, false
	for i, w := range f {
		switch {
		case w == name+"@"+parent+":":
			on = true
		case w == "vlan" && i+4 < len(f) && f[i+1] == "protocol" && f[i+2] == "802.1Q" && f[i+3] == "id" && f[i+4] == strconv.Itoa(vlan):
			id = true
		case w == "alias" && i+1 < len(f) && f[i+1] == mark(parent, vlan):
			marked = true
		}
	}
	return on && id && marked
}

// vrfMark is the alias a gateway sets on a VRF it makes.
const vrfMark = "bgw-site:vrf"

// vrfMarked reports whether `ip -d link show` describes the VRF name,
// carrying the gateway's mark.
func vrfMarked(out []byte, name string) bool {
	f := strings.Fields(string(out))
	named, vrf, marked := false, false, false
	for i, w := range f {
		switch {
		case i == 1 && w == name+":":
			named = true
		case w == "vrf" && i+1 < len(f) && f[i+1] == "table":
			vrf = true
		case w == "alias" && i+1 < len(f) && f[i+1] == vrfMark:
			marked = true
		}
	}
	return named && vrf && marked
}

// allMarked reports whether every device `ip -o link show master` lists
// carries a gateway's mark: what a killed gateway leaves in its VRF.
func allMarked(out []byte) bool {
	for _, line := range strings.Split(string(out), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		f := strings.Fields(line)
		if i := slices.Index(f, "alias"); i < 0 || i+1 >= len(f) || !strings.HasPrefix(f[i+1], "bgw-site:") {
			return false
		}
	}
	return true
}

// vrfTable reports whether `ip -d link show` describes a VRF of the table.
func vrfTable(out []byte, table string) bool {
	f := strings.Fields(string(out))
	for i := 0; i+2 < len(f); i++ {
		if f[i] == "vrf" && f[i+1] == "table" && f[i+2] == table {
			return true
		}
	}
	return false
}

// Sync makes the gateway's routes in the network's table exactly want,
// each pointing at the device: it installs what is missing and removes what
// it installed before and is no longer wanted. It never reads the table:
// what the site's routing protocol put there is not the gateway's to learn
// from or to change. Only IPv6 prefixes are installed.
func (b *Binding) Sync(ctx context.Context, want []netip.Prefix) error {
	next := map[netip.Prefix]bool{}
	for _, p := range want {
		if p.IsValid() && p.Addr().Is6() && !p.Addr().Is4In6() {
			next[p.Masked()] = true
		}
	}
	var errs []error
	for _, p := range sorted(b.routes) {
		if next[p] {
			continue
		}
		if _, err := b.r.Run(ctx, "-6", "route", "del", p.String(), "dev", b.n.Device, "table", b.table(), "proto", b.proto()); err != nil {
			errs = append(errs, err)
			continue
		}
		delete(b.routes, p)
	}
	for _, p := range sorted(next) {
		if b.routes[p] {
			continue
		}
		if _, err := b.r.Run(ctx, "-6", "route", "replace", p.String(), "dev", b.n.Device, "table", b.table(), "proto", b.proto()); err != nil {
			errs = append(errs, err)
			continue
		}
		b.routes[p] = true
	}
	return errors.Join(errs...)
}

// Routes lists the routes the gateway has installed.
func (b *Binding) Routes() []netip.Prefix { return sorted(b.routes) }

func sorted(m map[netip.Prefix]bool) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// Close removes the gateway's routes and takes back what Bind made: the
// sub-interfaces, the table's unreachable routes, and the VRF when Bind
// made it. Every step is tried; the errors are joined.
func (b *Binding) Close(ctx context.Context) error {
	errs := []error{b.Sync(ctx, nil)}
	for i := len(b.undo) - 1; i >= 0; i-- {
		if _, err := b.r.Run(ctx, b.undo[i]...); err != nil {
			errs = append(errs, err)
		}
	}
	b.undo = nil
	return errors.Join(errs...)
}
