package attach

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
)

// fake is a kernel that remembers what it was asked.
type fake struct {
	calls  []string
	exists map[string]string // device -> `ip -d link show` output; "master X" -> what X holds
	failOn string            // a command prefix that fails
}

func (f *fake) Run(_ context.Context, args ...string) ([]byte, error) {
	c := strings.Join(args, " ")
	if len(args) >= 3 && args[len(args)-3] == "show" && args[len(args)-2] == "master" {
		return []byte(f.exists["master "+args[len(args)-1]]), nil
	}
	if len(args) >= 4 && args[len(args)-4] == "link" && args[len(args)-3] == "show" {
		out, ok := f.exists[args[len(args)-1]]
		if !ok {
			return nil, errors.New("does not exist")
		}
		return []byte(out), nil
	}
	f.calls = append(f.calls, c)
	if f.failOn != "" && strings.HasPrefix(c, f.failOn) {
		return nil, errors.New("refused")
	}
	return nil, nil
}

func network() Network {
	return Network{VRF: "blue", Table: 1001, Device: "bgwblue", MTU: 1280, Address: netip.MustParseAddr("2001:db8:a::2"),
		Attachments: []Attachment{
			{Kind: KindTUN, Addresses: []netip.Prefix{netip.MustParsePrefix("2001:db8:a:1::1/64")}},
			{Kind: KindVLAN, Parent: "eth1", VLAN: 100, Addresses: []netip.Prefix{netip.MustParsePrefix("2001:db8:a::1/64")}},
		}}
}

func TestBindSyncClose(t *testing.T) {
	f := &fake{exists: map[string]string{}}
	b, err := Bind(context.Background(), f, network())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"link add blue type vrf table 1001",
		"link set dev blue alias bgw-site:vrf",
		"link set dev blue up",
		"-6 route replace unreachable default metric 4278198272 table 1001",
		"-4 route replace unreachable default metric 4278198272 table 1001",
		"link set dev bgwblue master blue",
		"link set dev bgwblue mtu 1280",
		"link set dev bgwblue up",
		"-6 addr add 2001:db8:a::2/128 dev bgwblue nodad",
		"-6 addr add 2001:db8:a:1::1/64 dev bgwblue nodad",
		"link add link eth1 name eth1.100 type vlan id 100",
		"link set dev eth1.100 alias bgw-site:eth1.100",
		"link set dev eth1.100 master blue",
		"link set dev eth1.100 up",
		"-6 addr add 2001:db8:a::1/64 dev eth1.100 nodad",
	}
	if strings.Join(f.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("bind:\n%s", strings.Join(f.calls, "\n"))
	}
	f.calls = nil
	p := netip.MustParsePrefix
	if err := b.Sync(context.Background(), []netip.Prefix{p("2001:db8:b::/64"), p("2001:db8:c::/64"), p("192.0.2.0/24")}); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(context.Background(), []netip.Prefix{p("2001:db8:c::/64"), p("2001:db8:d::/64")}); err != nil {
		t.Fatal(err)
	}
	want = []string{
		"-6 route replace 2001:db8:b::/64 dev bgwblue table 1001 proto 201",
		"-6 route replace 2001:db8:c::/64 dev bgwblue table 1001 proto 201",
		"-6 route del 2001:db8:b::/64 dev bgwblue table 1001 proto 201",
		"-6 route replace 2001:db8:d::/64 dev bgwblue table 1001 proto 201",
	}
	if strings.Join(f.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("sync:\n%s", strings.Join(f.calls, "\n"))
	}
	f.calls = nil
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	want = []string{
		"-6 route del 2001:db8:c::/64 dev bgwblue table 1001 proto 201",
		"-6 route del 2001:db8:d::/64 dev bgwblue table 1001 proto 201",
		"link del dev eth1.100",
		"-4 route del unreachable default metric 4278198272 table 1001",
		"-6 route del unreachable default metric 4278198272 table 1001",
		"link del dev blue",
	}
	if strings.Join(f.calls, "\n") != strings.Join(want, "\n") {
		t.Fatalf("close:\n%s", strings.Join(f.calls, "\n"))
	}
	if len(b.Routes()) != 0 {
		t.Fatal("routes left")
	}
}

// A VRF that is there already with the same table is used and left; one
// with another table, or a sub-interface that exists, is refused.
func TestBindExisting(t *testing.T) {
	f := &fake{exists: map[string]string{"blue": "9: blue: <NOARP,MASTER,UP> mtu 65575\n    vrf table 1001 addrgenmode eui64"}}
	b, err := Bind(context.Background(), f, network())
	if err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	_ = b.Close(context.Background())
	if strings.Join(f.calls, "\n") != "link del dev eth1.100" {
		t.Fatalf("close of a VRF that was there:\n%s", strings.Join(f.calls, "\n"))
	}
	f = &fake{exists: map[string]string{"blue": "9: blue: ...\n    vrf table 1002 "}}
	if _, err := Bind(context.Background(), f, network()); !errors.Is(err, ErrConfig) {
		t.Fatalf("another table: %v", err)
	}
	f = &fake{exists: map[string]string{"eth1.100": "x"}}
	if _, err := Bind(context.Background(), f, network()); !errors.Is(err, ErrConfig) {
		t.Fatalf("a sub-interface that exists: %v", err)
	}
	if got := f.calls[len(f.calls)-1]; got != "link del dev blue" {
		t.Fatalf("not undone: %s", got)
	}
	// What a killed gateway left is taken over; a sub-interface with another
	// parent, another number or no mark is not.
	own := "7: eth1.100@eth1: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1500 qdisc noqueue master blue state UP mode DEFAULT group default qlen 1000\n" +
		"    link/ether 02:00:00:00:00:01 brd ff:ff:ff:ff:ff:ff promiscuity 0\n" +
		"    vlan protocol 802.1Q id 100 <REORDER_HDR> \n    vrf_slave table 1001 addrgenmode eui64\n    alias bgw-site:eth1.100\n"
	f = &fake{exists: map[string]string{"eth1.100": own}}
	if _, err := Bind(context.Background(), f, network()); err != nil {
		t.Fatalf("a gateway's own leftover: %v", err)
	}
	all := strings.Join(f.calls, "\n")
	if !strings.Contains(all, "link del dev eth1.100\nlink add link eth1 name eth1.100 type vlan id 100\nlink set dev eth1.100 alias bgw-site:eth1.100") {
		t.Fatalf("the leftover was not made again:\n%s", all)
	}
	for name, out := range map[string]string{
		"no mark":        strings.Replace(own, "alias bgw-site:eth1.100", "", 1),
		"another mark":   strings.Replace(own, "bgw-site:eth1.100", "bgw-site:eth2.100", 1),
		"another parent": strings.Replace(own, "eth1.100@eth1:", "eth1.100@eth2:", 1),
		"another number": strings.Replace(own, "802.1Q id 100", "802.1Q id 101", 1),
		"802.1ad":        strings.Replace(own, "protocol 802.1Q", "protocol 802.1ad", 1),
	} {
		f = &fake{exists: map[string]string{"eth1.100": out}}
		if _, err := Bind(context.Background(), f, network()); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A VRF a killed gateway left (marked, holding nothing but marked
// sub-interfaces) is removed and made again, whatever its table, and
// removed at the end; one that holds an unmarked device, as a running
// gateway's VRF holds its TUN, or carries no mark, is used as found (R373).
func TestBindVRFLeftover(t *testing.T) {
	own := "9: blue: <NOARP,MASTER,UP,LOWER_UP> mtu 65575 qdisc noqueue state UP mode DEFAULT group default qlen 1000\n" +
		"    link/ether e2:7b:c7:e8:fd:61 brd ff:ff:ff:ff:ff:ff promiscuity 0\n" +
		"    vrf table 1002 addrgenmode eui64 numtxqueues 1\n    alias bgw-site:vrf\n"
	sub := "7: eth1.100@eth1: <BROADCAST,MULTICAST> mtu 1500 qdisc noop master blue state DOWN\\    link/ether 6a:dc:b0:ed:5b:0e brd ff:ff:ff:ff:ff:ff\\    alias bgw-site:eth1.100\n"
	tun := "8: bgwblue: <POINTOPOINT,MULTICAST,NOARP> mtu 1500 qdisc noop master blue state DOWN\\    link/none \n"
	f := &fake{exists: map[string]string{"blue": own, "master blue": sub}}
	b, err := Bind(context.Background(), f, network())
	if err != nil {
		t.Fatal(err)
	}
	if all := strings.Join(f.calls, "\n"); !strings.HasPrefix(all, "link del dev blue\nlink add blue type vrf table 1001\nlink set dev blue alias bgw-site:vrf\n") {
		t.Fatalf("the leftover VRF was not made again:\n%s", all)
	}
	f.calls = nil
	_ = b.Close(context.Background())
	if all := strings.Join(f.calls, "\n"); !strings.HasSuffix(all, "link del dev blue") {
		t.Fatalf("the VRF made again was not removed at the end:\n%s", all)
	}
	for name, ex := range map[string]map[string]string{
		"holds a TUN":  {"blue": strings.Replace(own, "1002", "1001", 1), "master blue": sub + tun},
		"no mark":      {"blue": strings.Replace(strings.Replace(own, "1002", "1001", 1), "alias bgw-site:vrf", "", 1)},
		"another name": {"blue": strings.Replace(strings.Replace(own, "9: blue:", "9: green:", 1), "1002", "1001", 1)},
	} {
		f = &fake{exists: ex}
		b, err := Bind(context.Background(), f, network())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, c := range f.calls {
			if strings.HasPrefix(c, "link del dev blue") || strings.HasPrefix(c, "link add blue") {
				t.Fatalf("%s: the VRF was touched: %s", name, c)
			}
		}
		f.calls = nil
		_ = b.Close(context.Background())
		if slices.Contains(f.calls, "link del dev blue") {
			t.Fatalf("%s: a VRF found was removed at the end", name)
		}
	}
	// A marked VRF of another table that a running gateway holds is not
	// taken: it is refused, as any VRF of another table.
	f = &fake{exists: map[string]string{"blue": own, "master blue": tun}}
	if _, err := Bind(context.Background(), f, network()); !errors.Is(err, ErrConfig) {
		t.Fatalf("a running gateway's VRF of another table: %v", err)
	}
	if slices.Contains(f.calls, "link del dev blue") {
		t.Fatal("a running gateway's VRF was removed")
	}
}

func TestBindUndoesOnFailure(t *testing.T) {
	f := &fake{exists: map[string]string{}, failOn: "link set dev eth1.100 master"}
	if _, err := Bind(context.Background(), f, network()); err == nil {
		t.Fatal("bound")
	}
	tail := f.calls[len(f.calls)-4:]
	want := []string{"link del dev eth1.100", "-4 route del unreachable default metric 4278198272 table 1001",
		"-6 route del unreachable default metric 4278198272 table 1001", "link del dev blue"}
	if strings.Join(tail, "\n") != strings.Join(want, "\n") {
		t.Fatalf("undo:\n%s", strings.Join(f.calls, "\n"))
	}
}

func TestValidate(t *testing.T) {
	if err := Validate([]Network{network()}); err != nil {
		t.Fatal(err)
	}
	two := func(edit func(a, b *Network)) error {
		a, b := network(), network()
		b.VRF, b.Table, b.Device = "red", 1002, "bgwred"
		b.Attachments = []Attachment{{Kind: KindVLAN, Parent: "eth1", VLAN: 200}}
		edit(&a, &b)
		return Validate([]Network{a, b})
	}
	if err := two(func(a, b *Network) {}); err != nil {
		t.Fatalf("two networks on one trunk: %v", err)
	}
	for name, edit := range map[string]func(a, b *Network){
		"one table twice":       func(a, b *Network) { b.Table = a.Table },
		"one vrf twice":         func(a, b *Network) { b.VRF = a.VRF },
		"one device twice":      func(a, b *Network) { b.Device = a.Device },
		"one tag twice":         func(a, b *Network) { b.Attachments[0].VLAN = 100; b.Attachments[0].Interface = "other" },
		"one interface twice":   func(a, b *Network) { b.Attachments[0].Interface = "eth1.100" },
		"a trunk that is a vrf": func(a, b *Network) { b.Attachments[0].Parent = "blue" },
		"the main table":        func(a, b *Network) { b.Table = 254 },
		"table 0":               func(a, b *Network) { b.Table = 0 },
		"an unknown kind":       func(a, b *Network) { b.Attachments[0].Kind = "vxlan" },
		"tag 0":                 func(a, b *Network) { b.Attachments[0].VLAN = 0 },
		"tag 4095":              func(a, b *Network) { b.Attachments[0].VLAN = 4095 },
		"a name that is a flag": func(a, b *Network) { b.Device = "-6" },
		"a long name":           func(a, b *Network) { b.Device = "abcdefghijklmnop" },
		"a name with a space":   func(a, b *Network) { b.Attachments[0].Parent = "eth1 up" },
		"no attachment":         func(a, b *Network) { b.Attachments = nil },
		"two TUN attachments":   func(a, b *Network) { a.Attachments = append(a.Attachments, Attachment{Kind: KindTUN}) },
		"a TUN of another name": func(a, b *Network) { a.Attachments[0].Interface = "tun9" },
		"an IPv4 address":       func(a, b *Network) { a.Address = netip.MustParseAddr("192.0.2.1") },
		"an IPv4 hand-off": func(a, b *Network) {
			a.Attachments[0].Addresses = []netip.Prefix{netip.MustParsePrefix("192.0.2.1/24")}
		},
		"an MTU below IPv6's":    func(a, b *Network) { a.MTU = 1279 },
		"a kernel's route proto": func(a, b *Network) { a.Proto = 2 },
		"a daemon's route proto": func(a, b *Network) { a.Proto = 197 },
		"another daemon's proto": func(a, b *Network) { a.Proto = 12 },
	} {
		if err := two(edit); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The default mark is nobody's, and a number that is nobody's is taken.
func TestProto(t *testing.T) {
	if who := Taken[DefaultProto]; who != "" || DefaultProto < 5 || DefaultProto > 255 {
		t.Fatalf("the default route protocol %d is %s's", DefaultProto, who)
	}
	n := Network{VRF: "blue", Table: 1001, Device: "bgwblue", MTU: 1500, Address: netip.MustParseAddr("2001:db8:a::2"),
		Attachments: []Attachment{{Kind: KindTUN}}, Proto: 202}
	if err := Validate([]Network{n}); err != nil {
		t.Fatal(err)
	}
	for p := range Taken {
		if p == 0 {
			continue // the default
		}
		n.Proto = p
		if err := Validate([]Network{n}); !errors.Is(err, ErrConfig) {
			t.Errorf("route protocol %d: %v", p, err)
		}
	}
}
