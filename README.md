# netem-udp

A small, deterministic, user-space UDP network emulator in pure Go (stdlib only).

Useful when you want repeatable A/B benchmarks for UDP/QUIC transports on localhost without touching `tc netem`, root privileges, or Linux network namespaces. Works on Linux, macOS, Windows, and FreeBSD.

## What it emulates

- Asymmetric uplink/downlink base delay and uniform `±jitter`
- Per-flow RTT skew (`-path-skew`, e.g. multi-path tests with different latencies per client port)
- Fixed-seed Gilbert-Elliott 2-state Markov burst loss (`-loss-corr=0` reduces to exact i.i.d. loss)
- Optional per-direction wire-rate cap (`-up-mbps` / `-down-mbps`) in either `shaper` mode (bounded FIFO tail-drop queue with `-queue-ms`, default) or queue-less token-bucket `policer` mode (`-rate-mode policer -burst-bytes`); by default rate limiting runs before transit loss (modeling an egress policer; pass `-drop-first` for a downstream bottleneck after a lossy hop)
- Multi-route shared bottleneck (`-route listen=target`) so independent servers or transports compete in the same FIFO bottleneck queue, with per-flow counters
- Timed mid-run path changes (`-step`) and live programmatic updates (`Emulator.Apply`) for RTT steps, loss spikes, and bandwidth shifts
- Exact global and per-flow packet, loss-drop, queue-drop, and wire-rate counters on `SIGUSR1` (Unix), `-stats-interval`, or exit, as human-readable text or single-line NDJSON (`-json`)

## Install

```sh
go install github.com/aborkun/netem-udp/cmd/netem-udp@latest
```

Requires Go 1.22+.

## Usage

Put `netem-udp` between your UDP client and server:

```sh
# 100ms asymmetric RTT, +-10ms downlink jitter, 15% bursty downlink loss, 200 Mbps cap
netem-udp \
  -listen 127.0.0.1:14433 \
  -target 127.0.0.1:4433 \
  -up-delay 40ms -down-delay 60ms \
  -down-jitter 10ms \
  -up-loss 0.05 -down-loss 0.15 -loss-corr 0.4 \
  -down-mbps 200 -queue-ms 80 \
  -seed 42
```

Multi-route shared bottleneck fairness test (two independent servers competing over one 60 Mbps / 180 ms FIFO queue, printing per-flow counters automatically):

```sh
netem-udp \
  -route 127.0.0.1:14431=127.0.0.1:4431 \
  -route 127.0.0.1:14432=127.0.0.1:4432 \
  -up-delay 55ms -down-delay 55ms \
  -up-mbps 60 -down-mbps 60 -queue-ms 180 \
  -stats-interval 10s
```

Timed mid-run path steps (e.g. RTT step-up at 20s, followed by a rate drop + bursty loss spike at 40s):

```sh
netem-udp \
  -listen 127.0.0.1:14433 -target 127.0.0.1:4433 \
  -up-delay 55ms -down-delay 55ms \
  -down-mbps 100 -queue-ms 120 \
  -step 20s:up-delay=90ms,down-delay=90ms \
  -step 40s:down-mbps=40,down-loss=0.15,loss-corr=0.35
```

Multi-path RTT skew example (round-robin extra one-way delay per client source port):

```sh
netem-udp \
  -listen 127.0.0.1:14433 \
  -target 127.0.0.1:4433 \
  -up-delay 100ms -down-delay 100ms \
  -path-skew 0,8,18,32 \
  -down-loss 0.20 -loss-corr 0.5 \
  -seed 42
```

Queue-less ISP token-bucket policer (80 Mbps cap, 256 KiB burst, zero added queueing delay) with NDJSON stats output:

```sh
netem-udp \
  -listen 127.0.0.1:14433 \
  -target 127.0.0.1:4433 \
  -up-delay 55ms -down-delay 55ms \
  -down-mbps 80 -rate-mode policer -burst-bytes 262144 \
  -down-loss 0.10 \
  -stats-interval 5s -json \
  -seed 42
```

Send `SIGUSR1` (on Unix) for a live snapshot, or pass `-stats-interval 5s` for periodic printing (add `-flow-stats` for per-flow lines on single-route runs, or `-json` for single-line NDJSON):

```text
[NETEM FINAL] elapsed=15.01s flows=2 | UP rx=18240 tx=17319 lossDrop=921 qDrop=0 (5.05%) wire=1.42Mbps | DN rx=94112 tx=79921 lossDrop=14191 qDrop=0 (15.08%) wire=67.84Mbps
[NETEM FINAL FLOW 0] route=0 127.0.0.1:51204->127.0.0.1:4431 | UP rx=9120 tx=8660 lossDrop=460 qDrop=0 (5.04%) tx=0.68Mbps | DN rx=47056 tx=39960 lossDrop=7096 qDrop=0 (15.08%) tx=28.81Mbps
[NETEM FINAL FLOW 1] route=1 127.0.0.1:51205->127.0.0.1:4432 | UP rx=9120 tx=8659 lossDrop=461 qDrop=0 (5.05%) tx=0.68Mbps | DN rx=47056 tx=39961 lossDrop=7095 qDrop=0 (15.08%) tx=28.82Mbps
```

## Loss model

Each flow derives its own PCG substreams from `-seed` and its arrival index, so repeated runs with the same seed hit the same drop and jitter sequences.

For loss rate $p \in [0, 1)$ and correlation $c \in [0, 0.99]$:

- $P(\text{Bad} \mid \text{Good}) = (1 - c)\, p$
- $P(\text{Bad} \mid \text{Bad}) = p + c(1 - p)$

Stationary loss probability is $p$, with mean drop burst length $\frac{1}{(1 - c)(1 - p)}$. Setting `-loss-corr 0` gives independent Bernoulli($p$) drops.

## Embedding in Go tests

You can import the root package directly in tests, including multi-route bottlenecks and timed or live steps:

```go
stepDelay := 90 * time.Millisecond
emu, err := netem.Start(netem.Config{
	Routes: []netem.Route{
		{ListenAddr: "127.0.0.1:0", TargetAddr: serverA},
		{ListenAddr: "127.0.0.1:0", TargetAddr: serverB},
	},
	UpDelay:    55 * time.Millisecond,
	DownDelay:  55 * time.Millisecond,
	DownMbps:   60,
	QueueDepth: 120 * time.Millisecond,
	Schedule: []netem.PathStep{
		{At: 20 * time.Second, UpDelay: &stepDelay, DownDelay: &stepDelay},
	},
	Seed: 42,
})
if err != nil {
	t.Fatal(err)
}
defer emu.Close()

// Point client A at emu.Addrs()[0], client B at emu.Addrs()[1].
// Or apply a live change at any point via emu.Apply(step).
```

## Flags

| Flag | Default | Description |
|---|---|---|
| `-listen` | `127.0.0.1:14434` | Client-facing UDP listen address (ignored if `-route` is set) |
| `-target` | `127.0.0.1:4434` | Upstream UDP server target address (ignored if `-route` is set) |
| `-route` | *(none)* | Repeatable `listen=target` route sharing the same bottleneck |
| `-up-delay` / `-down-delay` | `150ms` | One-way base delay |
| `-up-jitter` / `-down-jitter` | `0` | Uniform `±jitter` added to delay |
| `-path-skew` | `0` | Comma-separated extra one-way delay in ms per flow |
| `-up-loss` / `-down-loss` | `0` | Loss probability in `[0, 1)` |
| `-loss-corr` | `0` | Gilbert-Elliott burst correlation in `[0, 0.99]` |
| `-up-mbps` / `-down-mbps` | `0` | Wire rate cap in Mbps (`0` = unlimited) |
| `-queue-ms` | `80` | Tail-drop queue horizon in `shaper` mode, or default burst horizon in `policer` mode |
| `-rate-mode` | `shaper` | Rate limiting mode: `shaper` (FIFO tail-drop queue) or `policer` (queue-less token bucket) |
| `-burst-bytes` | `0` | Token-bucket burst size in bytes for `-rate-mode policer` (`0` = `rate * queue-ms`, min 4 KiB) |
| `-drop-first` | `false` | Apply loss before rate cap (downstream bottleneck); default caps rate before transit loss |
| `-step` | *(none)* | Repeatable `<dur>:<key>=<val>[,...]` timed mid-run path step (supports `rate-mode`, `burst-bytes`) |
| `-idle` | `2m` | Evict idle flows after this duration (`<=0` disables) |
| `-stats-interval` | `0` | Periodic stats interval (`0` = signal/exit only) |
| `-flow-stats` | `false` | Print per-flow counters on snapshots/exit (always enabled with >1 `-route`) |
| `-json` | `false` | Emit stats snapshots as single-line JSON (NDJSON) instead of text |
| `-seed` | `42` | Deterministic PRNG seed |

## License

MIT
