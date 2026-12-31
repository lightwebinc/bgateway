// Command bgw-bench measures bgateway's router end to end on one host: a
// publisher writes BRC-149 delivery records over loopback TCP, and a router
// stage checks each batch (the shared checker, internal/fabric: the sheet
// once, then one stamp spend per batch), applies policy B, rewrites and
// emits every inner packet to a discarding emitter. It runs a
// fixed-duration phase per (backend, batch shape, core count) and prints
// batches and packets per second, in total and per core.
//
// What it isolates: the router's per-batch CPU. The publisher's carriers are
// built and signed before the timed phases (signing is the publisher's cost,
// not the router's), and the publisher only writes those bytes. By default
// the publisher is a separate process (this binary re-executed with
// -publish-to), so its writes and the sending half of the loopback copy are
// charged to it, not to the router's GOMAXPROCS or its CPU time; -publisher
// inproc runs it as goroutines in the router's process instead. Each phase
// runs the router with GOMAXPROCS set to the core count and one TCP stream
// per core (cores keyed by publisher). Each stream replays one cycle of
// -tree records: the first is Atomic BEEF carrying a sheet of -tree stamps
// and its BUMP (the sheet's first batch, checked cold in line), the rest
// are BEEF V2 with the sheet as a txid-only parent. Each stream's router
// side has its own checker and its own record of stamps used, both replaced
// at every cycle boundary, so each cycle checks its sheet cold once and
// spends each stamp once, as a publisher moving to a fresh sheet would. The
// streams share the header store, the policy (and its counters) and the
// emitter.
//
// What this does not measure: a router has one checker and one record of
// stamps used for every connection, so the locks streams would share there
// are not contended here (the efficiency column is not the router's scaling
// on a shared record). With -stamps-dir the log's Add path is measured, on
// at most -tree entries, not the router's write-through every -stamps-sync
// or a log grown large.
//
// -runs repeats the whole sweep (every backend, shape and core count) that
// many times, so each phase has several samples taken at different moments
// of a shared host's load; the closing table gives min, median and max.
// Each RESULT line also records the host's busy logical CPUs during the
// measured window (from /proc/stat), the router's and the publisher's CPU
// use, and the difference: what other tenants used.
//
// Usage:
//
//	GOWORK=off go run ./cmd/bgw-bench -duration 10s -cpus 1,2,4,8,16
//	GOWORK=off go run -tags bdk ./cmd/bgw-bench -backends bdk
//	GOWORK=off go run ./cmd/bgw-bench -stamps-dir /dev/shm
//
// Loopback only. Every result line starting with "RESULT" is key=value for
// scripts.
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/version"
)

const topic = "tm_bgw_lab"

const policyDoc = `{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "proto_port": {"default": "deny", "rules": [{"proto": 17, "dst_ports": "5000-5010", "action": "allow"}]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500,
  "mode": {"strip_emit": true}
}`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type config struct {
	duration, warmup time.Duration
	cpus             []int
	shapes           []shape
	backends         []backends.Name
	tree             int
	runs             int
	inproc           bool
	stampsDir        string // durable stamp record under this directory
}

type shape struct {
	name        string
	count, size int
}

func parseShape(s string) (shape, error) {
	a, b, ok := strings.Cut(s, "x")
	n, err1 := strconv.Atoi(a)
	z, err2 := strconv.Atoi(b)
	if !ok || err1 != nil || err2 != nil || n < 1 || n > record.MaxPackets || z < 48 || z > record.MaxPacketSize {
		return shape{}, fmt.Errorf("shape %q: want COUNTxSIZE, 1 to %d packets of 48 to %d bytes", s, record.MaxPackets, record.MaxPacketSize)
	}
	return shape{s, n, z}, nil
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bgw-bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var c config
	var cpus, shapes, bes, pub, pubTo, pubFile string
	var streams int
	fs.DurationVar(&c.duration, "duration", 10*time.Second, "measured time per phase")
	fs.DurationVar(&c.warmup, "warmup", 2*time.Second, "unmeasured time before each phase's measurement")
	fs.StringVar(&cpus, "cpus", "1,2,4,8,16", "comma-separated core counts (GOMAXPROCS, and one stream per core)")
	fs.StringVar(&shapes, "shapes", "1x1280,16x1280,64x1280,64x64", "comma-separated batch shapes COUNTxSIZE")
	fs.StringVar(&bes, "backends", "all", "comma-separated ECDSA backends, or all compiled in")
	fs.IntVar(&c.tree, "tree", 256, "stamps in the sheet (records per replayed cycle)")
	fs.IntVar(&c.runs, "runs", 3, "times the whole sweep is repeated")
	fs.StringVar(&c.stampsDir, "stamps-dir", "", "keep each cycle's record of stamps used in the router's durable log, in a fresh file under this directory (use a memory backed one); empty keeps it in memory")
	fs.StringVar(&pub, "publisher", "proc", "publisher placement: proc (separate process) or inproc (goroutines in the router's process)")
	fs.StringVar(&pubTo, "publish-to", "", "internal: run as the publisher process, writing to this loopback address")
	fs.StringVar(&pubFile, "publish-file", "", "internal: the cycle file the publisher process replays")
	fs.IntVar(&streams, "streams", 1, "internal: the publisher process's stream count")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, version.String("bgw-bench"))
		return 0
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "bgw-bench: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if pubTo != "" {
		if err := publisherProcess(pubTo, pubFile, streams); err != nil {
			fmt.Fprintln(stderr, "bgw-bench publisher:", err)
			return 1
		}
		return 0
	}
	switch pub {
	case "proc":
	case "inproc":
		c.inproc = true
	default:
		fmt.Fprintf(stderr, "bgw-bench: -publisher %q: want proc or inproc\n", pub)
		return 2
	}
	for _, s := range strings.Split(cpus, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 || n > runtime.NumCPU() {
			fmt.Fprintf(stderr, "bgw-bench: -cpus %q\n", s)
			return 2
		}
		c.cpus = append(c.cpus, n)
	}
	for _, s := range strings.Split(shapes, ",") {
		sh, err := parseShape(strings.TrimSpace(s))
		if err != nil {
			fmt.Fprintln(stderr, "bgw-bench:", err)
			return 2
		}
		c.shapes = append(c.shapes, sh)
	}
	if bes == "all" {
		c.backends = backends.Available()
	} else {
		for _, s := range strings.Split(bes, ",") {
			n := backends.Name(strings.TrimSpace(s))
			if !backends.Install(n) {
				fmt.Fprintf(stderr, "bgw-bench: backend %q not compiled in (have %v)\n", n, backends.Available())
				return 2
			}
			c.backends = append(c.backends, n)
		}
		backends.InstallDefault()
	}
	if c.tree < 2 || c.tree > realtree.MaxSheetOutputs || c.duration <= 0 || c.warmup < 0 || c.runs < 1 {
		fmt.Fprintf(stderr, "bgw-bench: -tree must be 2 to %d, -duration positive and -runs at least 1\n", realtree.MaxSheetOutputs)
		return 2
	}
	if err := bench(c, stdout, stderr); err != nil {
		fmt.Fprintln(stderr, "bgw-bench:", err)
		return 1
	}
	return 0
}

// workload is one shape's pre-built cycle of delivery records.
type workload struct {
	shape   shape
	store   *lab.HeaderStore
	cycle   []byte // one sheet's delivery records back to back
	file    string // the cycle written out, for the publisher process
	records int
	objV2   int // BEEF V2 object bytes of one batch
	objCold int // Atomic BEEF object bytes of a sheet's first batch
}

func buildPacket(i, size int) []byte {
	src := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:1::10"), uint16(40000+i%1000))
	dst := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:2::20"), 5000)
	return packet.BuildUDP(src, dst, 64, make([]byte, size-48))
}

// stage is the router side shared by every stream of one phase.
type stage struct {
	w         *workload
	pol       *policy.Policy
	rw        *emit.Rewriter
	out       *emit.Discard
	stampsDir string
	batches   atomic.Uint64
	packets   atomic.Uint64
	refused   atomic.Uint64
	dropped   atomic.Uint64
	firstMu   sync.Mutex
	first     error
}

func (s *stage) fail(err error) {
	s.firstMu.Lock()
	if s.first == nil {
		s.first = err
	}
	s.firstMu.Unlock()
}

// serveConn reads back-to-back delivery records (bounded before allocating,
// as bgw-router does) and runs each through the check, policy, rewrite and emit.
func (s *stage) serveConn(ctx context.Context, c net.Conn) {
	defer c.Close()
	br := bufio.NewReaderSize(c, 256<<10)
	maxRec := objfmt.BEEFDeliveryHeaderSize + objfmt.BEEFRecordMaxEnvelope + carrier.MaxObjectOpen
	var hdr [objfmt.BEEFDeliveryHeaderSize]byte
	var c2 *cycle2
	defer func() { c2.close() }()
	n := 0
	for ctx.Err() == nil {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(hdr[32:36])
		if size == 0 || int(size) > maxRec-len(hdr) {
			s.fail(fmt.Errorf("record declares %d bytes", size))
			return
		}
		rec := make([]byte, len(hdr)+int(size))
		copy(rec, hdr[:])
		if _, err := io.ReadFull(br, rec[len(hdr):]); err != nil {
			return
		}
		if n%s.w.records == 0 {
			var err error
			c2.close()
			c2, err = s.newCycle2()
			if err != nil {
				s.fail(err)
				return
			}
		}
		n++
		b, err := s.check2(ctx, c2, rec)
		if err != nil {
			if ctx.Err() != nil {
				return // the phase ended under this check: not a refusal
			}
			s.refused.Add(1)
			s.fail(err)
			continue
		}
		d := s.pol.Decide(b)
		sent := 0
		for i, vd := range d.Packets {
			if !vd.Allow {
				s.dropped.Add(1)
				continue
			}
			pkt := b.Packets[i]
			if err := s.rw.Apply(pkt); err != nil {
				s.dropped.Add(1)
				continue
			}
			if err := s.out.Emit(pkt); err == nil {
				sent++
			}
		}
		s.batches.Add(1)
		s.packets.Add(uint64(sent))
	}
}

// publish writes the cycle over and over until ctx ends.
func publish(ctx context.Context, addr string, cycle []byte) error {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	for ctx.Err() == nil {
		if _, err := c.Write(cycle); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
	return nil
}

// publisherProcess is the separate publisher: it loads the cycle and writes
// it over streams connections until the router closes them.
func publisherProcess(addr, file string, streams int) error {
	if !strings.HasPrefix(addr, "127.0.0.1:") {
		return fmt.Errorf("-publish-to %q: loopback only", addr)
	}
	cycle, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if streams < 1 || streams > runtime.NumCPU() {
		return fmt.Errorf("-streams %d", streams)
	}
	var wg sync.WaitGroup
	errs := make(chan error, streams)
	for range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			for {
				if _, err := c.Write(cycle); err != nil {
					return // the router closed the stream: the phase is over
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}

// procCPU is a process's user plus system CPU time from /proc/PID/stat.
func procCPU(pid int) time.Duration {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	i := strings.LastIndexByte(string(b), ')')
	if i < 0 {
		return 0
	}
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 13 {
		return 0
	}
	ut, _ := strconv.ParseUint(f[11], 10, 64)
	st, _ := strconv.ParseUint(f[12], 10, 64)
	return time.Duration(ut+st) * (time.Second / 100) // USER_HZ
}

// hostTicks is the host's busy and total CPU ticks over all logical CPUs
// (the first line of /proc/stat; busy excludes idle and iowait).
func hostTicks() (busy, total uint64) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	line, _, _ := strings.Cut(string(b), "\n")
	f := strings.Fields(line)
	if len(f) < 9 || f[0] != "cpu" {
		return 0, 0
	}
	for i, x := range f[1:9] { // user nice system idle iowait irq softirq steal
		n, _ := strconv.ParseUint(x, 10, 64)
		total += n
		if i != 3 && i != 4 {
			busy += n
		}
	}
	return busy, total
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

type result struct {
	run           int
	backend       backends.Name
	shape         shape
	cores         int
	batches, pkts float64 // per second
	cpuUtil       float64 // router process CPU seconds per wall second per core
	// Logical CPUs in use during the measured window: the whole host, the
	// router process, the publisher process (0 when in-process), and the
	// rest (other tenants).
	hostCPUs, routerCPUs, pubCPUs, otherCPUs float64
}

func phase(c config, w *workload, be backends.Name, cores int) (result, error) {
	pol, err := policy.Parse([]byte(policyDoc), nil)
	if err != nil {
		return result{}, err
	}
	rw, err := emit.NewRewriter(pol.Config().Rewrite)
	if err != nil {
		return result{}, err
	}
	s := &stage{w: w, pol: pol, rw: rw, out: &emit.Discard{}, stampsDir: c.stampsDir}
	backends.Install(be)
	defer backends.InstallDefault()
	prev := runtime.GOMAXPROCS(cores)
	defer runtime.GOMAXPROCS(prev)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return result{}, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
				defer stop()
				s.serveConn(ctx, conn)
			}()
		}
	}()
	pubErr := make(chan error, cores+1)
	var child *exec.Cmd
	childDone := make(chan struct{})
	if c.inproc {
		for range cores {
			wg.Add(1)
			go func() {
				defer wg.Done()
				pubErr <- publish(ctx, ln.Addr().String(), w.cycle)
			}()
		}
	} else {
		exe, err := os.Executable()
		if err != nil {
			cancel()
			_ = ln.Close()
			return result{}, err
		}
		child = exec.Command(exe, "-publish-to", ln.Addr().String(), "-publish-file", w.file, "-streams", strconv.Itoa(cores))
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			cancel()
			_ = ln.Close()
			return result{}, fmt.Errorf("publisher process: %w", err)
		}
		go func() {
			if err := child.Wait(); err != nil && ctx.Err() == nil {
				pubErr <- fmt.Errorf("publisher process exited early: %w", err)
			}
			close(childDone)
		}()
	}
	pubCPU := func() time.Duration {
		if child == nil {
			return 0
		}
		return procCPU(child.Process.Pid)
	}
	time.Sleep(c.warmup)
	hb0, ht0 := hostTicks()
	b0, p0, cpu0, pc0, t0 := s.batches.Load(), s.packets.Load(), cpuTime(), pubCPU(), time.Now()
	time.Sleep(c.duration)
	b1, p1, cpu1, pc1, t1 := s.batches.Load(), s.packets.Load(), cpuTime(), pubCPU(), time.Now()
	hb1, ht1 := hostTicks()
	cancel()
	_ = ln.Close()
	wg.Wait()
	if child != nil {
		select {
		case <-childDone:
		case <-time.After(5 * time.Second):
			_ = child.Process.Kill()
			<-childDone
		}
	}
	close(pubErr)
	for err := range pubErr {
		if err != nil {
			return result{}, fmt.Errorf("publisher: %w", err)
		}
	}
	if s.first != nil {
		return result{}, fmt.Errorf("router refused a batch: %w", s.first)
	}
	if s.dropped.Load() > 0 {
		return result{}, fmt.Errorf("policy or rewrite dropped %d packets", s.dropped.Load())
	}
	sec := t1.Sub(t0).Seconds()
	r := result{
		backend: be, shape: w.shape, cores: cores,
		batches:    float64(b1-b0) / sec,
		pkts:       float64(p1-p0) / sec,
		cpuUtil:    (cpu1 - cpu0).Seconds() / sec / float64(cores),
		routerCPUs: (cpu1 - cpu0).Seconds() / sec,
		pubCPUs:    (pc1 - pc0).Seconds() / sec,
	}
	if ht1 > ht0 {
		r.hostCPUs = float64(hb1-hb0) / float64(ht1-ht0) * float64(runtime.NumCPU())
		r.otherCPUs = max(0, r.hostCPUs-r.routerCPUs-r.pubCPUs)
	}
	if r.batches == 0 {
		return result{}, errors.New("no batch checked in the measured window")
	}
	return r, nil
}

func bench(c config, stdout, stderr io.Writer) error {
	ctx := context.Background()
	pubMode := "separate process"
	if c.inproc {
		pubMode = "in process"
	}
	fmt.Fprintf(stdout, "bgw-bench: %s, GOMAXPROCS max %d, NumCPU %d, record version 2, sheet %d, warmup %s, duration %s, runs %d, publisher %s\n",
		runtime.Version(), runtime.GOMAXPROCS(0), runtime.NumCPU(), c.tree, c.warmup, c.duration, c.runs, pubMode)
	dir, err := os.MkdirTemp("", "bgw-bench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	loads := make(map[string]*workload)
	for i, sh := range c.shapes {
		t := time.Now()
		w, err := build2(ctx, sh, c.tree, uint64(i)+11)
		if err != nil {
			return fmt.Errorf("build %s: %w", sh.name, err)
		}
		w.file = fmt.Sprintf("%s/cycle-%s.bin", dir, sh.name)
		if err := os.WriteFile(w.file, w.cycle, 0o600); err != nil {
			return err
		}
		loads[sh.name] = w
		fmt.Fprintf(stderr, "built %s: %d records, %d bytes per cycle, V2 object %d B, cold object %d B, in %s\n",
			sh.name, w.records, len(w.cycle), w.objV2, w.objCold, time.Since(t).Round(time.Millisecond))
	}
	var results []result
	for run := 1; run <= c.runs; run++ {
		for _, be := range c.backends {
			for _, sh := range c.shapes {
				for _, n := range c.cpus {
					r, err := phase(c, loads[sh.name], be, n)
					if err != nil {
						return fmt.Errorf("run %d %s %s cores %d: %w", run, be, sh.name, n, err)
					}
					r.run = run
					results = append(results, r)
					fmt.Fprintf(stdout, "RESULT run=%d record=2 backend=%s shape=%s cores=%d batches_per_s=%.0f pkts_per_s=%.0f pkts_per_s_per_core=%.0f cpu_util=%.2f host_cpus=%.1f router_cpus=%.2f pub_cpus=%.2f other_cpus=%.1f load=%s\n",
						run, be, sh.name, n, r.batches, r.pkts, r.pkts/float64(n), r.cpuUtil, r.hostCPUs, r.routerCPUs, r.pubCPUs, r.otherCPUs, loadAvg())
				}
			}
		}
	}
	// Per phase: packets per second over the runs, and the efficiency range
	// against 1 core (lowest N-core over N times the highest 1-core, to
	// highest over N times the lowest).
	type key struct {
		be    backends.Name
		shape string
		cores int
	}
	samples := map[key][]float64{}
	var keys []key
	for _, r := range results {
		k := key{r.backend, r.shape.name, r.cores}
		if _, ok := samples[k]; !ok {
			keys = append(keys, k)
		}
		samples[k] = append(samples[k], r.pkts)
	}
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "backend\tshape\tcores\truns\tpackets/s min\tmedian\tmax\tefficiency\t")
	for _, k := range keys {
		v := slices.Sorted(slices.Values(samples[k]))
		eff := "-"
		if b := samples[key{k.be, k.shape, 1}]; k.cores > 1 && len(b) > 0 {
			lo := v[0] / (slices.Max(b) * float64(k.cores))
			hi := v[len(v)-1] / (slices.Min(b) * float64(k.cores))
			eff = fmt.Sprintf("%.2f to %.2f", lo, hi)
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%.0f\t%.0f\t%.0f\t%s\t\n", k.be, k.shape, k.cores, len(v), v[0], v[len(v)/2], v[len(v)-1], eff)
	}
	return tw.Flush()
}

func loadAvg() string {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return "unknown"
	}
	f := strings.Fields(string(b))
	if len(f) < 1 {
		return "unknown"
	}
	return f[0]
}
