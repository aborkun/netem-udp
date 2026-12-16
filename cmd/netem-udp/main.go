// SPDX-License-Identifier: MIT

// Command netem-udp runs a deterministic, user-space UDP network emulator for
// repeatable A/B transport benchmarks without root privileges or namespaces.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	netem "github.com/aborkun/netem-udp"
)

func main() {
	var (
		listenAddr    = flag.String("listen", "127.0.0.1:14434", "client-facing UDP listen address")
		targetAddr    = flag.String("target", "127.0.0.1:4434", "upstream UDP server target address")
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
		queueMs       = flag.Int("queue-ms", 80, "tail-drop queue depth in ms when a rate cap is set (<=0 defaults to 80ms)")
		dropFirst     = flag.Bool("drop-first", false, "apply loss before rate cap (downstream bottleneck); default caps rate before transit loss")
		idle          = flag.Duration("idle", 2*time.Minute, "evict idle flows after this duration (<=0 disables eviction)")
		statsInterval = flag.Duration("stats-interval", 0, "periodic stats print interval (0 = only on signal/exit)")
		seed          = flag.Int64("seed", 42, "deterministic PRNG seed")
	)
	flag.Parse()

	skews, err := netem.ParseSkewList(*pathSkew)
	if err != nil {
		log.Fatalf("invalid -path-skew: %v", err)
	}
	idleTimeout := *idle
	if idleTimeout <= 0 {
		idleTimeout = -1
	}

	emu, err := netem.Start(netem.Config{
		ListenAddr:  *listenAddr,
		TargetAddr:  *targetAddr,
		UpDelay:     *upDelay,
		DownDelay:   *dnDelay,
		UpJitter:    *upJitter,
		DownJitter:  *dnJitter,
		PathSkew:    skews,
		UpLoss:      *upLoss,
		DownLoss:    *dnLoss,
		LossCorr:    *lossCorr,
		UpMbps:      *upMbps,
		DownMbps:    *dnMbps,
		QueueDepth:  time.Duration(*queueMs) * time.Millisecond,
		DropFirst:   *dropFirst,
		IdleTimeout: idleTimeout,
		Seed:        *seed,
	})
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("netem-udp listening=%s target=%s up=(%v±%v loss=%.1f%% rate=%gM) dn=(%v±%v loss=%.1f%% rate=%gM) skew=%v corr=%.2f dropFirst=%v seed=%d",
		emu.Addr(), *targetAddr, *upDelay, *upJitter, *upLoss*100, *upMbps, *dnDelay, *dnJitter, *dnLoss*100, *dnMbps, skews, *lossCorr, *dropFirst, *seed)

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
			fmt.Println(emu.Stats().Format("SNAP"))
		case sig := <-sigCh:
			if isSnapSignal(sig) {
				fmt.Println(emu.Stats().Format("SNAP"))
				continue
			}
			fmt.Println(emu.Stats().Format("FINAL"))
			_ = emu.Close()
			return
		}
	}
}
