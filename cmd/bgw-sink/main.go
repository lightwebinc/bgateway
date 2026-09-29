// Command bgw-sink is the R1 measurement sink. It listens where a consumer's
// BEEF lane lands (the edge listener dials it), reads BRC-149 delivery
// records (TopicID[32], u32 BE length, the submission record verbatim),
// decodes each carrier's batch record for its seq and created time, stamps
// the arrival, optionally verifies and times the verify, and writes one
// receive log line per batch.
//
// Usage:
//
//	bgw-sink [flags]                          listen and log (the default)
//	bgw-sink report -send F -recv F           join a send log and a receive log
//	bgw-sink relay -listen A -to B            loopback stand-in for the plane (dry runs only)
//
// Listen flags:
//
//	-addr     listen address of the consumer's BEEF lane
//	-topic    elected topic names, comma separated (labels and the topic check)
//	-log      receive log path ("-" = stdout)
//	-verify   none, or spv-anyroot: Atomic BEEF or BEEF V2 only, carrier shape, no
//	          proof on the carrier, tree cache, the tree's Merkle path, and the
//	          interpreter on the carrier's input (the one ECDSA signature), with
//	          every root accepted (lab trees sit on a synthetic chain), so it
//	          measures verify cost and never trust; a failure is logged with its
//	          reason (tree_miss, script, ...). A txid-only batch whose tree is
//	          not cached yet parks, as on the router, until its tree's Atomic
//	          batch verifies; its line then carries parked_us, and only a batch
//	          whose tree did not arrive within -park-max-age is tree_miss
//	-park-max-age how long a parked batch waits for its tree (0 = the router's
//	          default, 2s)
//	-backend  ECDSA verifier: default, decred, or bdk (built with -tags bdk)
//	-limit    object bound: open (1 MiB) or authenticated (8 MiB)
//	-count    exit after this many batches (0 = until interrupted)
//	-queue    per-connection handler queue depth
//	-idle     drop a lane connection idle this long (the edge redials)
//
// Latency in the report is arrival (this host's clock) minus created (the
// publisher's clock): across hosts it needs chrony on both, and a same-host
// run measures only the local path.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/spv"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/verify"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("bgw-sink: ")
	args := os.Args[1:]
	var err error
	switch {
	case len(args) > 0 && args[0] == "report":
		err = report(args[1:])
	case len(args) > 0 && args[0] == "relay":
		err = relay(args[1:])
	default:
		err = listen(args)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func listen(args []string) error {
	fs := flag.NewFlagSet("bgw-sink", flag.ExitOnError)
	addr := fs.String("addr", "[::1]:9171", "listen address of the consumer's BEEF lane")
	topics := fs.String("topic", "tm_bgw_lab", "elected topic names, comma separated")
	logPath := fs.String("log", "bgw-recv.log", `receive log path ("-" = stdout)`)
	verifyMode := fs.String("verify", "none", "none, or spv-anyroot (verify cost; roots are not checked)")
	backend := fs.String("backend", string(backends.Default), "ECDSA verifier: default, decred, or bdk")
	limit := fs.String("limit", "open", "object bound: open (1 MiB) or authenticated (8 MiB)")
	count := fs.Uint64("count", 0, "exit after this many batches (0 = until interrupted)")
	queue := fs.Int("queue", pubsink.DefaultQueue, "per-connection handler queue depth")
	idle := fs.Duration("idle", pubsink.DefaultIdle, "drop a lane connection idle this long")
	parkAge := fs.Duration("park-max-age", verify.DefaultParkMaxAge, "with -verify: how long a txid-only batch waits for its tree before it is logged as tree_miss (0 = the default)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *parkAge < 0 || *parkAge > time.Minute {
		return fmt.Errorf("-park-max-age %v: want 0 to 1m", *parkAge)
	}
	lim := carrier.MaxObjectOpen
	switch *limit {
	case "open":
	case "authenticated":
		lim = carrier.MaxObjectAuthenticated
	default:
		return fmt.Errorf("-limit %q: want open or authenticated", *limit)
	}
	if !backends.Install(backends.Name(*backend)) {
		return fmt.Errorf("-backend %q is not in this binary (have %v)", *backend, backends.Available())
	}
	var ver pubsink.Verifier
	var spvv *pubsink.SPVVerifier
	switch *verifyMode {
	case "none":
	case "spv-anyroot":
		v, err := pubsink.NewSPVVerifier(&spv.GullibleHeadersClient{}, lim)
		if err != nil {
			return err
		}
		v.SetPark(verify.ParkOptions{MaxAge: *parkAge})
		ver, spvv = v, v
		log.Printf("verify spv-anyroot on backend %s: signatures and Merkle paths are computed, roots are NOT checked (lab chain); this measures cost, not trust", *backend)
		log.Printf("txid-only batches whose tree is not cached park for up to %v", v.ParkOptions().MaxAge)
	default:
		return fmt.Errorf("-verify %q: want none or spv-anyroot", *verifyMode)
	}
	var names []string
	for _, t := range strings.Split(*topics, ",") {
		if t = strings.TrimSpace(t); t != "" {
			names = append(names, t)
		}
	}

	var logw io.Writer = os.Stdout
	if *logPath != "-" {
		f, err := os.OpenFile(*logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		logw = f
	}
	sink, err := pubsink.NewSink(pubsink.SinkConfig{
		Topics:   names,
		Limit:    lim,
		Verifier: ver,
		Log:      logw,
		Queue:    *queue,
		Idle:     *idle,
		Errors:   os.Stderr,
	})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	log.Printf("listening %s for delivery records, topics %v", ln.Addr(), names)
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		fast := time.NewTicker(50 * time.Millisecond)
		defer fast.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Printf("%+v", sink.Stats())
			case <-fast.C:
				if *count > 0 && sink.Stats().Batches >= *count {
					cancel()
					return
				}
			}
		}
	}()
	err = sink.Serve(ctx, ln)
	if spvv != nil {
		// Parked batches get their lines within the park's age.
		dctx, dcancel := context.WithTimeout(context.Background(), spvv.ParkOptions().MaxAge+time.Second)
		if derr := spvv.Drain(dctx); derr != nil {
			log.Printf("parked batches not finished: %v", derr)
		}
		dcancel()
		log.Printf("park: %+v", spvv.ParkStats())
	}
	log.Printf("stopped: %+v", sink.Stats())
	return err
}

func report(args []string) error {
	fs := flag.NewFlagSet("bgw-sink report", flag.ExitOnError)
	send := fs.String("send", "bgw-send.log", "send log (from bgw-pub)")
	recv := fs.String("recv", "bgw-recv.log", "receive log (from bgw-sink)")
	out := fs.String("out", "-", `report path ("-" = stdout)`)
	if err := fs.Parse(args); err != nil {
		return err
	}
	sf, err := os.Open(*send)
	if err != nil {
		return err
	}
	defer sf.Close()
	rf, err := os.Open(*recv)
	if err != nil {
		return err
	}
	defer rf.Close()
	rep, err := pubsink.JoinReaders(sf, rf)
	if err != nil {
		return err
	}
	var w io.Writer = os.Stdout
	if *out != "-" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	return rep.Write(w)
}

// relay is a loopback stand-in for the plane: it accepts publisher
// connections on -listen and forwards each submission record as a delivery
// record over one connection it dials to -to. It exists to rehearse a run on
// one host; its numbers say nothing about the plane.
func relay(args []string) error {
	fs := flag.NewFlagSet("bgw-sink relay", flag.ExitOnError)
	listenAddr := fs.String("listen", "[::1]:8725", "where bgw-pub connects")
	to := fs.String("to", "[::1]:9171", "where bgw-sink listens")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	log.Printf("relay %s -> %s (loopback stand-in, not the plane)", ln.Addr(), *to)
	for {
		in, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go func() {
			defer in.Close()
			out, err := net.Dial("tcp", *to)
			if err != nil {
				log.Printf("dial %s: %v", *to, err)
				return
			}
			defer out.Close()
			n, err := pubsink.Relay(in, out, carrier.MaxObjectAuthenticated)
			if err != nil && !errors.Is(err, net.ErrClosed) {
				log.Printf("relayed %d records, then: %v", n, err)
				return
			}
			log.Printf("relayed %d records", n)
		}()
	}
}
