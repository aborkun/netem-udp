# netem-udp

A small, deterministic, user-space UDP network emulator in pure Go (stdlib only, zero external dependencies).

Useful when you want repeatable A/B benchmarks for UDP/QUIC transports on localhost without touching `tc netem`, root privileges, or Linux network namespaces. Works on Linux, macOS, Windows, and FreeBSD.

## What it emulates

- Symmetric or asymmetric uplink/downlink base delay and uniform `±jitter` (with directional overrides inheriting symmetric defaults)
- Per-flow RTT skew (`-path-skew`, e.g. multi-path tests with different latencies per client port)
- Fixed-seed Gilbert-Elliott 2-state Markov burst loss per direction (`-loss-corr`, `-up-loss-corr`, `-down-loss-corr`; `corr=0` reduces to exact i.i.d. loss; `loss=1` models a deterministic 100% blackout)
- Per-direction wire-rate limiting (`-up-mbps`/`-up-rate`, `-down-mbps`/`-down-rate`) with independent per-direction `shaper` (bounded FIFO tail-drop queue with `-queue-ms`) or queue-less token-bucket `policer` (`-up-rate-mode`/`-down-rate-mode`, `-up-burst-bytes`/`-down-burst-bytes`); by default rate limiting runs before transit loss (pass `-drop-first` for a downstream bottleneck after a lossy hop)
- Multi-route shared bottleneck (`-route listen=target`) so independent servers or transports compete in the same bottleneck queue, with per-flow counters
- Timed mid-run path changes (`-step`, including comma/semicolon-separated multi-step sequences such as `3s:loss=1,4s:loss=0` for blackouts) and live programmatic updates (`Emulator.Apply`)
- Zero-allocation steady-state packet path using `net/netip.AddrPort` (plus Linux `recvmmsg`/`sendmmsg` batching and `SO_RXQ_OVFL` kernel drop telemetry using pure Go stdlib)
- Exact global and per-flow counters, forwarding throughput (`tx_mbps`), queueing-delay P50/P95/Max (`queue_p50_ms`, `queue_p95_ms`, `queue_max_ms`), kernel socket overflow counters (`sock_drop`), and Gilbert-Elliott loss-burst run-length histograms (`loss_burst`) on `SIGUSR1` (Unix), `-stats-interval`, or exit as text or single-line NDJSON (`-json`)
- Optional zero-socket deterministic `SimLink` (`netem.NewSim`) sharing the exact same impairment engine for fast virtual-clock multi-seed Go tests

## Install

```sh
go install github.com/aborkun/netem-udp/cmd/netem-udp@latest
```

Requires Go 1.22+.

## Usage

Put `netem-udp` between your UDP client and server:

```sh
# Asymmetric link: +80ms reverse-only delay, 70% downlink / 0% uplink loss,
# 80 Mbps uplink token-bucket policer + 500 Mbps downlink FIFO shaper
netem-udp \
  -listen 127.0.0.1:14433 \
  -target 127.0.0.1:4433 \
  -up-delay 20ms -down-delay 100ms \
  -up-loss 0 -down-loss 0.70 -down-loss-corr 0.40 \
  -up-rate 80 -up-rate-mode policer \
  -down-rate 500 -down-rate-mode shaper -down-queue-ms 80 \
  -seed 42
```

Timed 1-second 100% blackout outage and recovery:

```sh
netem-udp \
  -listen 127.0.0.1:14433 -target 127.0.0.1:4433 \
  -delay 55ms -rate 100 \
  -step 3s:loss=1,4s:loss=0 \
  -json
```

Multi-route shared bottleneck fairness test (two independent servers competing over one 60 Mbps / 180 ms FIFO queue, printing per-flow counters automatically):

```sh
netem-udp \
  -route 127.0.0.1:14431=127.0.0.1:4431 \
  -route 127.0.0.1:14432=127.0.0.1:4432 \
  -delay 55ms \
  -rate 60 -queue-ms 180 \
  -stats-interval 10s
```

Send `SIGUSR1` (on Unix) for a live snapshot, or pass `-stats-interval 5s` for periodic printing (add `-flow-stats` for per-flow lines on single-route runs, or `-json` for single-line NDJSON including `queue_p50_ms`/`queue_p95_ms`/`queue_max_ms`, `tx_mbps`, `sock_drop`, and `loss_burst`):

```text
[NETEM FINAL] elapsed=15.01s flows=2 | UP rx=18240 tx=17319 lossDrop=921 qDrop=0 (5.05%) wire=1.42Mbps | DN rx=94112 tx=79921 lossDrop=14191 qDrop=0 (15.08%) wire=67.84Mbps
[NETEM FINAL FLOW 0] route=0 127.0.0.1:51204->127.0.0.1:4431 | UP rx=9120 tx=8660 lossDrop=460 qDrop=0 (5.04%) tx=0.68Mbps | DN rx=47056 tx=39960 lossDrop=7096 qDrop=0 (15.08%) tx=28.81Mbps
```

## Loss model

Each flow derives its own PCG substreams from `-seed` and its arrival index, so repeated runs with the same seed hit the same drop and jitter sequences.

For loss rate $p \in [0, 1)$ and correlation $c \in [0, 0.99]$:

- $P(\text{Bad} \mid \text{Good}) = (1 - c)\, p$
- $P(\text{Bad} \mid \text{Bad}) = p + c(1 - p)$

Stationary loss probability is $p$, with mean drop burst length $\frac{1}{(1 - c)(1 - p)}$. Setting `corr = 0` gives independent Bernoulli($p$) drops; setting `loss = 1` produces a deterministic 100% blackout.

## Embedding in Go tests

### Live UDP socket emulator

```go
steps, err := netem.ParseSteps("3s:loss=1,4s:loss=0")
if err != nil {
	t.Fatal(err)
}
emu, err := netem.Start(netem.Config{
	ListenAddr:   "127.0.0.1:0",
	TargetAddr:   serverAddr,
	UpDelay:      20 * time.Millisecond,
	DownDelay:    100 * time.Millisecond,
	UpMbps:       80,
	UpRateMode:   netem.RateModePolicer,
	DownMbps:     500,
	DownRateMode: netem.RateModeShaper,
	Schedule:     steps,
	Seed:         42,
})
if err != nil {
	t.Fatal(err)
}
defer emu.Close()
```

### Zero-socket deterministic `SimLink` (virtual clock)

```go
t0 := time.Unix(1000, 0)
sim, err := netem.NewSim(netem.Config{
	UpDelay:    20 * time.Millisecond,
	DownDelay:  100 * time.Millisecond,
	DownLoss:   0.70,
	LossCorr:   0.40,
	DownMbps:   100,
	QueueDepth: 80 * time.Millisecond,
	Seed:       42,
}, t0)
if err != nil {
	t.Fatal(err)
}
sim.SendDown(t0, pkt)
next, ok := sim.NextDown()
// ... advance virtual clock to next and call sim.PopDown(next)
```

## Flags

| Flag | Default | Description |
|---|---|---|
| `-listen` | `127.0.0.1:14434` | Client-facing UDP listen address (ignored if `-route` is set) |
| `-target` | `127.0.0.1:4434` | Upstream UDP server target address (ignored if `-route` is set) |
| `-route` | *(none)* | Repeatable `listen=target` route sharing the same bottleneck |
| `-delay` / `-up-delay` / `-down-delay` | `150ms` | Symmetric or directional one-way base delay |
| `-jitter` / `-up-jitter` / `-down-jitter` | `0` | Symmetric or directional uniform `±jitter` |
| `-path-skew` | `0` | Comma-separated extra one-way delay in ms per flow |
| `-loss` / `-up-loss` / `-down-loss` | `0` | Loss probability in `[0, 1]` (`1` = 100% blackout) |
| `-loss-corr` / `-up-loss-corr` / `-down-loss-corr` | `0` | Gilbert-Elliott burst correlation in `[0, 0.99]` |
| `-mbps` (`-rate`) / `-up-mbps` (`-up-rate`) / `-down-mbps` (`-down-rate`) | `0` | Wire rate cap in Mbps (`0` = unlimited) |
| `-queue-ms` / `-up-queue-ms` / `-down-queue-ms` | `80` | Tail-drop queue horizon in `shaper` mode, or default burst horizon in `policer` mode |
| `-rate-mode` / `-up-rate-mode` / `-down-rate-mode` | `shaper` | Rate limiting mode: `shaper` (FIFO tail-drop queue) or `policer` (queue-less token bucket) |
| `-burst-bytes` / `-up-burst-bytes` / `-down-burst-bytes` | `0` | Token-bucket burst size in bytes for `policer` mode (`0` = `rate * queue-ms`, min 4 KiB) |
| `-drop-first` | `false` | Apply loss before rate cap (downstream bottleneck); default caps rate before transit loss |
| `-sock-buf` | `16777216` (16 MiB) | UDP `SO_RCVBUF`/`SO_SNDBUF` request in bytes (`<=0` leaves OS default) |
| `-step` | *(none)* | Repeatable `<dur>:<key>=<val>[,...]` timed path step (supports multi-step e.g. `3s:loss=1,4s:loss=0`) |
| `-idle` | `2m` | Evict idle flows after this duration (`<=0` disables) |
| `-stats-interval` | `0` | Periodic stats interval (`0` = signal/exit only) |
| `-flow-stats` | `false` | Print per-flow counters on snapshots/exit (always enabled with >1 `-route`) |
| `-json` | `false` | Emit stats snapshots as single-line JSON (NDJSON) instead of text |
| `-seed` | `42` | Deterministic PRNG seed |

## License

MIT
