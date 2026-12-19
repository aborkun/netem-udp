// SPDX-License-Identifier: MIT

// Command netem-udp runs a deterministic, user-space UDP network emulator for
// repeatable A/B transport benchmarks without root privileges or namespaces.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	netem "github.com/aborkun/netem-udp"
)

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	var (
		listenAddr    = flag.String("listen", "127.0.0.1:14434", "client-facing UDP listen address (ignored when -route is set)")
		targetAddr    = flag.String("target", "127.0.0.1:4434", "upstream UDP server target address (ignored when -route is set)")
		upDelay       = flag.Duration("up-delay", 150*time.Millisecond, "one-way uplink base delay")
		dnDelay       = flag.Duration("down-delay", 150*time.Millisecond, "one-way downlink base delay")
		upJitter      = flag.Duration("up-jitter", 0, "uplink uniform +/- jitter")
		dnJitter      = flag.Duration("down-jitter", 0, "downlink uniform +/- jitter")
		pathSkew      = flag.String("path-skew", "0", "comma-separated per-path extra one-way delay in ms (applied symmetrically, e.g. 0,8,18,32)")
		upLoss        = flag.Float64("up-loss", 0, "uplink loss rate [0..1)")
		dnLoss        = flag.Float64("down-loss", 0, "downlink loss rate [0..1)")
		lossCorr      = flag.Float64("loss-corr", 0, "Gilbert-Elliott burst correlation [0..0.99] (0 = i.i.d.)")
		upMbps        = flag.Float64("up-mbps", 0, "uplink wire rate cap in Mbps (0 = unlimited)")
		dnMbps        = flag.Float64("down-mbps", 0, "downlink wire rate cap in Mbps (0 = unlimited)")
		queueMs       = flag.Int("queue-ms", 80, "tail-drop queue depth in ms in shaper mode, or default burst horizon in policer mode (<=0 defaults to 80ms)")
		rateMode      = flag.String("rate-mode", "shaper", "rate limiting mode: shaper (FIFO tail-drop queue) or policer (queue-less token bucket)")
		burstBytes    = flag.Int("burst-bytes", 0, "token-bucket burst size in bytes for -rate-mode policer (0 = derive from rate * queue-ms)")
		dropFirst     = flag.Bool("drop-first", false, "apply loss before rate cap (downstream bottleneck); default caps rate before transit loss")
		idle          = flag.Duration("idle", 2*time.Minute, "evict idle flows after this duration (<=0 disables eviction)")
		statsInterval = flag.Duration("stats-interval", 0, "periodic stats print interval (0 = only on signal/exit)")
		flowStats     = flag.Bool("flow-stats", false, "also print per-flow counters on stats snapshots and exit")
		jsonStats     = flag.Bool("json", false, "emit stats snapshots as single-line JSON (NDJSON) instead of text")
		seed          = flag.Int64("seed", 42, "deterministic PRNG seed")
	)
	var routeFlags, stepFlags stringList
	flag.Var(&routeFlags, "route", "repeatable listen=target route sharing the bottleneck (e.g. 127.0.0.1:14431=127.0.0.1:4431)")
	flag.Var(&stepFlags, "step", "repeatable timed path step <dur>:<key>=<val>[,...] (e.g. 20s:up-delay=90ms,down-delay=90ms)")
	flag.Parse()

	skews, err := netem.ParseSkewList(*pathSkew)
	if err != nil {
		log.Fatalf("invalid -path-skew: %v", err)
	}
	var routes []netem.Route
	for _, spec := range routeFlags {
		r, err := netem.ParseRoute(spec)
		if err != nil {
			log.Fatalf("invalid -route: %v", err)
		}
		routes = append(routes, r)
	}
	var schedule []netem.PathStep
	for _, spec := range stepFlags {
		st, err := netem.ParseStep(spec)
		if err != nil {
			log.Fatalf("invalid -step: %v", err)
		}
		schedule = append(schedule, st)
	}

	idleTimeout := *idle
	if idleTimeout <= 0 {
		idleTimeout = -1
	}

	cfg := netem.Config{
		UpDelay:    *upDelay,
		DownDelay:  *dnDelay,
		UpJitter:   *upJitter,
		DownJitter: *dnJitter,
		PathSkew:   skews,
		UpLoss:     *upLoss,
		DownLoss:   *dnLoss,
		LossCorr:   *lossCorr,
		UpMbps:     *upMbps,
		DownMbps:   *dnMbps,
		QueueDepth: time.Duration(*queueMs) * time.Millisecond,
		RateMode:   netem.RateMode(*rateMode),
		BurstBytes: *burstBytes,
		DropFirst:  *dropFirst,
		Schedule:   schedule,
		OnStep: func(idx int, st netem.PathStep) {
			log.Printf("[NETEM STEP %d] %s", idx, st)
		},
		IdleTimeout: idleTimeout,
		Seed:        *seed,
	}
	if len(routes) > 0 {
		cfg.Routes = routes
	} else {
		cfg.ListenAddr = *listenAddr
		cfg.TargetAddr = *targetAddr
	}

	emu, err := netem.Start(cfg)
	if err != nil {
		log.Fatal(err)
	}

	if len(routes) > 0 {
		addrs := emu.Addrs()
		pairs := make([]string, len(routes))
		for i, r := range routes {
			pairs[i] = fmt.Sprintf("%s->%s", addrs[i], r.TargetAddr)
		}
		log.Printf("netem-udp routes=[%s] up=(%v±%v loss=%.1f%% rate=%gM) dn=(%v±%v loss=%.1f%% rate=%gM) skew=%v corr=%.2f dropFirst=%v steps=%d seed=%d",
			strings.Join(pairs, " "), *upDelay, *upJitter, *upLoss*100, *upMbps, *dnDelay, *dnJitter, *dnLoss*100, *dnMbps, skews, *lossCorr, *dropFirst, len(schedule), *seed)
	} else {
		log.Printf("netem-udp listening=%s target=%s up=(%v±%v loss=%.1f%% rate=%gM) dn=(%v±%v loss=%.1f%% rate=%gM) skew=%v corr=%.2f dropFirst=%v steps=%d seed=%d",
			emu.Addr(), *targetAddr, *upDelay, *upJitter, *upLoss*100, *upMbps, *dnDelay, *dnJitter, *dnLoss*100, *dnMbps, skews, *lossCorr, *dropFirst, len(schedule), *seed)
	}

	showFlows := *flowStats || len(routes) > 1
	printStats := func(tag string) {
		st := emu.Stats()
		if *jsonStats {
			fmt.Println(st.JSON(tag, showFlows))
			return
		}
		fmt.Println(st.Format(tag))
		if showFlows {
			if fl := st.FormatFlows(tag); fl != "" {
				fmt.Println(fl)
			}
		}
	}

	sigCh := make(chan os.Signal, 2)
	notifySignals(sigCh)
	defer stopSignals(sigCh)

	var tickC <-chan time.Time
	if *statsInterval > 0 {
		tk := time.NewTicker(*statsInterval)
		defer tk.Stop()
		tickC = tk.C
	}

	for {
		select {
		case <-tickC:
			printStats("SNAP")
		case sig := <-sigCh:
			if isSnapSignal(sig) {
				printStats("SNAP")
				continue
			}
			printStats("FINAL")
			_ = emu.Close()
			return
		}
	}
}
