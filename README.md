# netem-udp

A small, deterministic, user-space UDP network emulator in pure Go (stdlib only).

Useful when you want repeatable A/B benchmarks for UDP/QUIC transports on localhost without touching `tc netem`, root privileges, or Linux network namespaces. Works on Linux, macOS, Windows, and FreeBSD.

## What it emulates

- Asymmetric uplink/downlink base delay and uniform `±jitter`
- Per-flow RTT skew (`-path-skew`, e.g. multi-path tests with different latencies per client port)
- Fixed-seed Gilbert-Elliott 2-state Markov burst loss (`-loss-corr=0` reduces to exact i.i.d. loss)
- Optional per-direction wire-rate cap (`-up-mbps` / `-down-mbps`) with a bounded tail-drop queue (`-queue-ms`); by default rate shaping runs before transit loss (modeling an egress policer; pass `-drop-first` for a downstream bottleneck after a lossy hop)
- Exact per-direction packet, loss-drop, queue-drop, and wire-rate counters on `SIGUSR1` (Unix), `-stats-interval`, or exit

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

Send `SIGUSR1` (on Unix) for a live snapshot, or pass `-stats-interval 5s` for periodic printing:

```text
[NETEM FINAL] elapsed=15.01s flows=4 | UP rx=18240 tx=17319 lossDrop=921 qDrop=0 (5.05%) wire=1.42Mbps | DN rx=94112 tx=79921 lossDrop=14191 qDrop=0 (15.08%) wire=67.84Mbps
```

## Loss model

Each flow derives its own PCG substreams from `-seed` and its arrival index, so repeated runs with the same seed hit the same drop and jitter sequences.

For loss rate $p \in [0, 1)$ and correlation $c \in [0, 0.99]$:

- $P(\text{Bad} \mid \text{Good}) = (1 - c)\, p$
- $P(\text{Bad} \mid \text{Bad}) = p + c(1 - p)$

Stationary loss probability is $p$, with mean drop burst length $\frac{1}{(1 - c)(1 - p)}$. Setting `-loss-corr 0` gives independent Bernoulli($p$) drops.

## Embedding in Go tests

You can also import the root package directly in tests:

```go
emu, err := netem.Start(netem.Config{
	ListenAddr: "127.0.0.1:0",
	TargetAddr: serverAddr,
	UpDelay:    40 * time.Millisecond,
	DownDelay:  40 * time.Millisecond,
	DownLoss:   0.15,
	LossCorr:   0.4,
	Seed:       42,
})
if err != nil {
	t.Fatal(err)
}
defer emu.Close()

// Point client at emu.Addr()
```

## Flags

| Flag | Default | Description |
|---|---|---|
| `-listen` | `127.0.0.1:14434` | Client-facing UDP listen address |
| `-target` | `127.0.0.1:4434` | Upstream UDP server target address |
| `-up-delay` / `-down-delay` | `150ms` | One-way base delay |
| `-up-jitter` / `-down-jitter` | `0` | Uniform `±jitter` added to delay |
| `-path-skew` | `0` | Comma-separated extra one-way delay in ms per flow |
| `-up-loss` / `-down-loss` | `0` | Loss probability in `[0, 1)` |
| `-loss-corr` | `0` | Gilbert-Elliott burst correlation in `[0, 0.99]` |
| `-up-mbps` / `-down-mbps` | `0` | Wire rate cap in Mbps (`0` = unlimited) |
| `-queue-ms` | `80` | Tail-drop queue horizon when rate cap is enabled |
| `-drop-first` | `false` | Apply loss before rate cap (downstream bottleneck); default caps rate before transit loss |
| `-idle` | `2m` | Evict idle flows after this duration (`<=0` disables) |
| `-stats-interval` | `0` | Periodic stats interval (`0` = signal/exit only) |
| `-seed` | `42` | Deterministic PRNG seed |

## License

MIT
