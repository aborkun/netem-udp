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
		listenAddr = flag.String("listen", "127.0.0.1:14434", "client-facing UDP listen address (ignored when -route is set)")
		targetAddr = flag.String("target", "127.0.0.1:4434", "upstream UDP server target address (ignored when -route is set)")

		delay     = flag.Duration("delay", 150*time.Millisecond, "symmetric one-way base delay default (overridden by -up-delay/-down-delay)")
		upDelay   = flag.Duration("up-delay", 150*time.Millisecond, "one-way uplink base delay")
		dnDelay   = flag.Duration("down-delay", 150*time.Millisecond, "one-way downlink base delay")
		jitter    = flag.Duration("jitter", 0, "symmetric uniform +/- jitter default (overridden by -up-jitter/-down-jitter)")
		upJitter  = flag.Duration("up-jitter", 0, "uplink uniform +/- jitter")
		dnJitter  = flag.Duration("down-jitter", 0, "downlink uniform +/- jitter")
		pathSkew  = flag.String("path-skew", "0", "comma-separated per-path extra one-way delay in ms (applied symmetrically, e.g. 0,8,18,32)")

		loss       = flag.Float64("loss", 0, "symmetric loss rate [0..1] default (1 = blackout; overridden by -up-loss/-down-loss)")
		upLoss     = flag.Float64("up-loss", 0, "uplink loss rate [0..1] (1 = blackout)")
		dnLoss     = flag.Float64("down-loss", 0, "downlink loss rate [0..1] (1 = blackout)")
		lossCorr   = flag.Float64("loss-corr", 0, "symmetric Gilbert-Elliott burst correlation [0..0.99] (0 = i.i.d.)")
		upLossCorr = flag.Float64("up-loss-corr", 0, "uplink Gilbert-Elliott burst correlation [0..0.99] (overrides -loss-corr)")
		dnLossCorr = flag.Float64("down-loss-corr", 0, "downlink Gilbert-Elliott burst correlation [0..0.99] (overrides -loss-corr)")

		mbps         = flag.Float64("mbps", 0, "symmetric wire rate cap in Mbps (0 = unlimited; alias -rate)")
		rate         = flag.Float64("rate", 0, "alias for -mbps")
		upMbps       = flag.Float64("up-mbps", 0, "uplink wire rate cap in Mbps (0 = unlimited; alias -up-rate)")
		dnMbps       = flag.Float64("down-mbps", 0, "downlink wire rate cap in Mbps (0 = unlimited; alias -down-rate)")
		upRate       = flag.Float64("up-rate", 0, "alias for -up-mbps")
		dnRate       = flag.Float64("down-rate", 0, "alias for -down-mbps")
		queueMs      = flag.Int("queue-ms", 80, "tail-drop queue depth in ms in shaper mode, or default burst horizon in policer mode (<=0 defaults to 80ms)")
		upQueueMs    = flag.Int("up-queue-ms", 0, "uplink queue/burst horizon in ms (overrides -queue-ms)")
		dnQueueMs    = flag.Int("down-queue-ms", 0, "downlink queue/burst horizon in ms (overrides -queue-ms)")
		rateMode     = flag.String("rate-mode", "shaper", "rate limiting mode: shaper (FIFO tail-drop queue) or policer (queue-less token bucket)")
		upRateMode   = flag.String("up-rate-mode", "", "uplink rate mode override (shaper or policer)")
		dnRateMode   = flag.String("down-rate-mode", "", "downlink rate mode override (shaper or policer)")
		burstBytes   = flag.Int("burst-bytes", 0, "token-bucket burst size in bytes for -rate-mode policer (0 = derive from rate * queue-ms)")
		upBurstBytes = flag.Int("up-burst-bytes", 0, "uplink policer burst size in bytes (overrides -burst-bytes)")
		dnBurstBytes = flag.Int("down-burst-bytes", 0, "downlink policer burst size in bytes (overrides -burst-bytes)")
		dropFirst    = flag.Bool("drop-first", false, "apply loss before rate cap (downstream bottleneck); default caps rate before transit loss")

		sockBuf       = flag.Int("sock-buf", 16<<20, "UDP SO_RCVBUF/SO_SNDBUF request in bytes (<=0 leaves OS default)")
		idle          = flag.Duration("idle", 2*time.Minute, "evict idle flows after this duration (<=0 disables eviction)")
		statsInterval = flag.Duration("stats-interval", 0, "periodic stats print interval (0 = only on signal/exit)")
		flowStats     = flag.Bool("flow-stats", false, "also print per-flow counters on stats snapshots and exit")
		jsonStats     = flag.Bool("json", false, "emit stats snapshots as single-line JSON (NDJSON) instead of text")
		seed          = flag.Int64("seed", 42, "deterministic PRNG seed")
	)
	var routeFlags, stepFlags stringList
	flag.Var(&routeFlags, "route", "repeatable listen=target route sharing the bottleneck (e.g. 127.0.0.1:14431=127.0.0.1:4431)")
	flag.Var(&stepFlags, "step", "repeatable timed path step <dur>:<key>=<val>[,...] (supports multi-step e.g. 3s:loss=1,4s:loss=0)")
	flag.Parse()

	explicit := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })

	if explicit["mbps"] && explicit["rate"] {
		log.Fatal("specify either -mbps or -rate, not both")
	}
	if explicit["up-mbps"] && explicit["up-rate"] {
		log.Fatal("specify either -up-mbps or -up-rate, not both")
	}
	if explicit["down-mbps"] && explicit["down-rate"] {
		log.Fatal("specify either -down-mbps or -down-rate, not both")
	}

	effUpDelay := *upDelay
	effDnDelay := *dnDelay
	if explicit["delay"] {
		if !explicit["up-delay"] {
			effUpDelay = *delay
		}
		if !explicit["down-delay"] {
			effDnDelay = *delay
		}
	}
	effUpJitter := *upJitter
	effDnJitter := *dnJitter
	if explicit["jitter"] {
		if !explicit["up-jitter"] {
			effUpJitter = *jitter
		}
		if !explicit["down-jitter"] {
			effDnJitter = *jitter
		}
	}
	effUpLoss := *upLoss
	effDnLoss := *dnLoss
	if explicit["loss"] {
		if !explicit["up-loss"] {
			effUpLoss = *loss
		}
		if !explicit["down-loss"] {
			effDnLoss = *loss
		}
	}
	effUpCorr := *lossCorr
	effDnCorr := *lossCorr
	if explicit["up-loss-corr"] {
		effUpCorr = *upLossCorr
	}
	if explicit["down-loss-corr"] {
		effDnCorr = *dnLossCorr
	}

	symMbps := *mbps
	if explicit["rate"] {
		symMbps = *rate
	}
	effUpMbps := symMbps
	if explicit["up-mbps"] {
		effUpMbps = *upMbps
	} else if explicit["up-rate"] {
		effUpMbps = *upRate
	}
	effDnMbps := symMbps
	if explicit["down-mbps"] {
		effDnMbps = *dnMbps
	} else if explicit["down-rate"] {
		effDnMbps = *dnRate
	}

	effUpQueue := time.Duration(*queueMs) * time.Millisecond
	effDnQueue := time.Duration(*queueMs) * time.Millisecond
	if explicit["up-queue-ms"] {
		effUpQueue = time.Duration(*upQueueMs) * time.Millisecond
	}
	if explicit["down-queue-ms"] {
		effDnQueue = time.Duration(*dnQueueMs) * time.Millisecond
	}

	effUpMode := netem.RateMode(*rateMode)
	effDnMode := netem.RateMode(*rateMode)
	if explicit["up-rate-mode"] {
		effUpMode = netem.RateMode(*upRateMode)
	}
	if explicit["down-rate-mode"] {
		effDnMode = netem.RateMode(*dnRateMode)
	}

	effUpBurst := *burstBytes
	effDnBurst := *burstBytes
	if explicit["up-burst-bytes"] {
		effUpBurst = *upBurstBytes
	}
	if explicit["down-burst-bytes"] {
		effDnBurst = *dnBurstBytes
	}

	effSockBuf := *sockBuf
	if effSockBuf <= 0 {
		effSockBuf = -1
	}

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
		sts, err := netem.ParseSteps(spec)
		if err != nil {
			log.Fatalf("invalid -step: %v", err)
		}
		schedule = append(schedule, sts...)
	}

	idleTimeout := *idle
	if idleTimeout <= 0 {
		idleTimeout = -1
	}

	cfg := netem.Config{
		UpDelay:        effUpDelay,
		DownDelay:      effDnDelay,
		UpJitter:       effUpJitter,
		DownJitter:     effDnJitter,
		PathSkew:       skews,
		UpLoss:         effUpLoss,
		DownLoss:       effDnLoss,
		UpLossCorr:     effUpCorr,
		DownLossCorr:   effDnCorr,
		UpMbps:         effUpMbps,
		DownMbps:       effDnMbps,
		UpQueueDepth:   effUpQueue,
		DownQueueDepth: effDnQueue,
		UpRateMode:     effUpMode,
		DownRateMode:   effDnMode,
		UpBurstBytes:   effUpBurst,
		DownBurstBytes: effDnBurst,
		DropFirst:      *dropFirst,
		Schedule:       schedule,
		OnStep: func(idx int, st netem.PathStep) {
			log.Printf("[NETEM STEP %d] %s", idx, st)
		},
		IdleTimeout: idleTimeout,
		SocketBuf:   effSockBuf,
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

	initSt := emu.Stats()
	if len(routes) > 0 {
		addrs := emu.Addrs()
		pairs := make([]string, len(routes))
		for i, r := range routes {
			pairs[i] = fmt.Sprintf("%s->%s", addrs[i], r.TargetAddr)
		}
		log.Printf("netem-udp routes=[%s] up=(%v±%v loss=%.1f%% corr=%.2f rate=%gM/%s) dn=(%v±%v loss=%.1f%% corr=%.2f rate=%gM/%s) skew=%v dropFirst=%v sockbuf=%d/%d steps=%d seed=%d",
			strings.Join(pairs, " "), effUpDelay, effUpJitter, effUpLoss*100, effUpCorr, effUpMbps, effUpMode,
			effDnDelay, effDnJitter, effDnLoss*100, effDnCorr, effDnMbps, effDnMode,
			skews, *dropFirst, initSt.SockRcvBuf, initSt.SockSndBuf, len(schedule), *seed)
	} else {
		log.Printf("netem-udp listening=%s target=%s up=(%v±%v loss=%.1f%% corr=%.2f rate=%gM/%s) dn=(%v±%v loss=%.1f%% corr=%.2f rate=%gM/%s) skew=%v dropFirst=%v sockbuf=%d/%d steps=%d seed=%d",
			emu.Addr(), *targetAddr, effUpDelay, effUpJitter, effUpLoss*100, effUpCorr, effUpMbps, effUpMode,
			effDnDelay, effDnJitter, effDnLoss*100, effDnCorr, effDnMbps, effDnMode,
			skews, *dropFirst, initSt.SockRcvBuf, initSt.SockSndBuf, len(schedule), *seed)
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
		if st.Up.SockDrop > 0 || st.Down.SockDrop > 0 {
			log.Printf("[NETEM %s WARN] kernel socket receive drops detected: up=%d dn=%d (raise net.core.rmem_max or -sock-buf)", tag, st.Up.SockDrop, st.Down.SockDrop)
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
