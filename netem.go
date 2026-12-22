// SPDX-License-Identifier: MIT

// Package netem implements a deterministic, user-space UDP network emulator for
// repeatable A/B transport benchmarks without root privileges or network
// namespaces.
//
// It sits in front of one or more UDP servers as a transparent per-flow proxy
// and applies:
//   - symmetric or asymmetric uplink/downlink base delay, uniform jitter, and
//     per-flow RTT skew,
//   - fixed-seed Gilbert-Elliott 2-state Markov burst loss (corr=0 reduces to
//     i.i.d.; loss=1.0 produces a deterministic 100% blackout),
//   - optional per-direction wire-rate shaping (FIFO tail-drop queue) or
//     queue-less token-bucket policing shared across all flows and routes,
//   - timed or programmatic mid-run path parameter steps (RTT, loss, blackout,
//     and rate/mode changes),
//   - zero-allocation steady-state packet forwarding with exact global and
//     per-flow packet, drop, kernel socket-overflow, queueing-delay P50/P95/Max,
//     and loss-burst run-length telemetry,
//   - an optional zero-socket deterministic SimLink for virtual-clock Go tests.
package netem

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBufSize     = 65535
	smallBufSize       = 2048
	defaultSocketBuf   = 16 << 20
	defaultPipeBuffer  = 16384
	defaultQueueDepth  = 80 * time.Millisecond
	defaultIdleTimeout = 2 * time.Minute
	ipUDPOverheadBytes = 28 // IPv4 (20B) + UDP (8B) wire overhead estimate (IPv6+UDP is 48B)
	maxDurationArg     = time.Duration(math.MaxInt64 / 2)
)

// RateMode selects how UpMbps / DownMbps enforce the wire-rate cap.
type RateMode string

const (
	// RateModeShaper (default) models a FIFO tail-drop queue with serialization
	// delay up to QueueDepth.
	RateModeShaper RateMode = "shaper"
	// RateModePolicer models a queue-less token-bucket policer that admits bursts
	// up to BurstBytes with zero queueing delay and drops packets when tokens run dry.
	RateModePolicer RateMode = "policer"
)

func normalizeRateMode(m RateMode) (RateMode, error) {
	switch strings.ToLower(strings.TrimSpace(string(m))) {
	case "", string(RateModeShaper):
		return RateModeShaper, nil
	case string(RateModePolicer):
		return RateModePolicer, nil
	default:
		return "", fmt.Errorf("netem: unknown RateMode %q (want shaper or policer)", m)
	}
}

// Config controls an Emulator or SimLink instance.
//
// Symmetric impairment fields (Delay, Jitter, Loss, LossCorr, Mbps, QueueDepth,
// RateMode, BurstBytes) act as defaults for any corresponding directional field
// (Up* / Down*) left at its zero value.
type Config struct {
	ListenAddr string  // single-route client-facing UDP address (e.g. "127.0.0.1:14434" or "127.0.0.1:0")
	TargetAddr string  // single-route upstream UDP server address (e.g. "127.0.0.1:4434")
	Routes     []Route // optional multi-route listeners sharing one bottleneck (mutually exclusive with ListenAddr/TargetAddr)

	Delay      time.Duration   // symmetric one-way base delay default (inherited when UpDelay/DownDelay == 0)
	UpDelay    time.Duration   // one-way client->server base delay
	DownDelay  time.Duration   // one-way server->client base delay
	Jitter     time.Duration   // symmetric uniform +/- jitter default (inherited when UpJitter/DownJitter == 0)
	UpJitter   time.Duration   // uplink uniform +/- jitter
	DownJitter time.Duration   // downlink uniform +/- jitter
	PathSkew   []time.Duration // per-flow extra one-way delay (applied symmetrically, round-robin)

	Loss         float64 // symmetric loss probability default in [0, 1] (inherited when UpLoss/DownLoss == 0)
	UpLoss       float64 // uplink loss probability in [0, 1] (1.0 = deterministic 100% blackout)
	DownLoss     float64 // downlink loss probability in [0, 1] (1.0 = deterministic 100% blackout)
	LossCorr     float64 // symmetric Gilbert-Elliott burst correlation in [0, 0.99] (0 = i.i.d.)
	UpLossCorr   float64 // uplink Gilbert-Elliott burst correlation in [0, 0.99] (0 inherits LossCorr)
	DownLossCorr float64 // downlink Gilbert-Elliott burst correlation in [0, 0.99] (0 inherits LossCorr)

	Mbps           float64       // symmetric wire rate cap default in Mbps (0 = unlimited)
	UpMbps         float64       // uplink wire rate cap in Mbps (0 inherits Mbps)
	DownMbps       float64       // downlink wire rate cap in Mbps (0 inherits Mbps)
	QueueDepth     time.Duration // symmetric tail-drop horizon in shaper mode, or default policer burst horizon (<=0 defaults to 80ms)
	UpQueueDepth   time.Duration // optional uplink queue/burst horizon override (<=0 inherits QueueDepth)
	DownQueueDepth time.Duration // optional downlink queue/burst horizon override (<=0 inherits QueueDepth)
	RateMode       RateMode      // symmetric rate mode default: "shaper" (default) or "policer"
	UpRateMode     RateMode      // optional uplink rate mode override ("" inherits RateMode)
	DownRateMode   RateMode      // optional downlink rate mode override ("" inherits RateMode)
	BurstBytes     int           // symmetric token-bucket burst size in bytes for policer mode (<=0 derives from rate * QueueDepth, min 4 KiB)
	UpBurstBytes   int           // optional uplink policer burst override (<=0 inherits BurstBytes)
	DownBurstBytes int           // optional downlink policer burst override (<=0 inherits BurstBytes)
	DropFirst      bool          // apply Markov loss before rate cap (downstream bottleneck); default caps rate first (egress policer)

	Schedule []PathStep          // optional timed mid-run path changes (sorted by At)
	OnStep   func(int, PathStep) // optional callback invoked when each scheduled step fires

	IdleTimeout time.Duration // evict idle flows after this duration (0 = 2m, <0 = disabled)
	PipeBuffer  int           // per-flow direction queue capacity (<=0 defaults to 16384)
	BufSize     int           // per-packet read buffer size (<=0 defaults to 65535)
	SocketBuf   int           // UDP socket SO_RCVBUF/SO_SNDBUF request in bytes (0 = 16 MiB, <0 = OS default)
	Seed        int64         // deterministic PCG base seed
}

func (c Config) validateImpairment() error {
	for _, d := range []struct {
		name string
		val  time.Duration
	}{
		{"Delay", c.Delay},
		{"UpDelay", c.UpDelay},
		{"DownDelay", c.DownDelay},
		{"Jitter", c.Jitter},
		{"UpJitter", c.UpJitter},
		{"DownJitter", c.DownJitter},
		{"QueueDepth", c.QueueDepth},
		{"UpQueueDepth", c.UpQueueDepth},
		{"DownQueueDepth", c.DownQueueDepth},
	} {
		if d.val < 0 || d.val > maxDurationArg {
			return fmt.Errorf("netem: %s out of range: %v", d.name, d.val)
		}
	}
	for _, s := range c.PathSkew {
		if s < 0 || s > maxDurationArg {
			return errors.New("netem: path skew entry out of range")
		}
	}
	for _, p := range []struct {
		name string
		val  float64
	}{
		{"Loss", c.Loss},
		{"UpLoss", c.UpLoss},
		{"DownLoss", c.DownLoss},
	} {
		if math.IsNaN(p.val) || p.val < 0 || p.val > 1 {
			return fmt.Errorf("netem: %s must be in [0, 1], got %v", p.name, p.val)
		}
	}
	for _, corr := range []struct {
		name string
		val  float64
	}{
		{"LossCorr", c.LossCorr},
		{"UpLossCorr", c.UpLossCorr},
		{"DownLossCorr", c.DownLossCorr},
	} {
		if math.IsNaN(corr.val) || corr.val < 0 || corr.val > 0.99 {
			return fmt.Errorf("netem: %s must be in [0, 0.99], got %v", corr.name, corr.val)
		}
	}
	for _, r := range []float64{c.Mbps, c.UpMbps, c.DownMbps} {
		if math.IsNaN(r) || math.IsInf(r, 0) || r < 0 {
			return errors.New("netem: rate caps must be finite and >= 0")
		}
	}
	if _, err := normalizeRateMode(c.RateMode); err != nil {
		return err
	}
	if c.UpRateMode != "" {
		if _, err := normalizeRateMode(c.UpRateMode); err != nil {
			return err
		}
	}
	if c.DownRateMode != "" {
		if _, err := normalizeRateMode(c.DownRateMode); err != nil {
			return err
		}
	}
	if c.BurstBytes < 0 || c.UpBurstBytes < 0 || c.DownBurstBytes < 0 {
		return errors.New("netem: burst sizes must be >= 0")
	}
	for i, step := range c.Schedule {
		if err := step.Validate(); err != nil {
			return fmt.Errorf("netem: schedule[%d]: %w", i, err)
		}
	}
	return nil
}

// Validate checks configuration bounds before binding sockets.
func (c Config) Validate() error {
	if len(c.Routes) > 0 {
		if c.ListenAddr != "" || c.TargetAddr != "" {
			return errors.New("netem: cannot specify both Routes and ListenAddr/TargetAddr")
		}
		for i, r := range c.Routes {
			if r.ListenAddr == "" || r.TargetAddr == "" {
				return fmt.Errorf("netem: route[%d] requires both ListenAddr and TargetAddr", i)
			}
		}
	} else {
		if c.ListenAddr == "" {
			return errors.New("netem: ListenAddr is required")
		}
		if c.TargetAddr == "" {
			return errors.New("netem: TargetAddr is required")
		}
	}
	return c.validateImpairment()
}

func (c Config) resolvedParams() linkParams {
	upDelay := c.UpDelay
	if upDelay == 0 {
		upDelay = c.Delay
	}
	dnDelay := c.DownDelay
	if dnDelay == 0 {
		dnDelay = c.Delay
	}
	upJitter := c.UpJitter
	if upJitter == 0 {
		upJitter = c.Jitter
	}
	dnJitter := c.DownJitter
	if dnJitter == 0 {
		dnJitter = c.Jitter
	}
	upLoss := c.UpLoss
	if upLoss == 0 {
		upLoss = c.Loss
	}
	dnLoss := c.DownLoss
	if dnLoss == 0 {
		dnLoss = c.Loss
	}
	upCorr := c.UpLossCorr
	if upCorr == 0 {
		upCorr = c.LossCorr
	}
	dnCorr := c.DownLossCorr
	if dnCorr == 0 {
		dnCorr = c.LossCorr
	}
	upMbps := c.UpMbps
	if upMbps == 0 {
		upMbps = c.Mbps
	}
	dnMbps := c.DownMbps
	if dnMbps == 0 {
		dnMbps = c.Mbps
	}
	baseQ := c.QueueDepth
	if baseQ <= 0 {
		baseQ = defaultQueueDepth
	}
	upQ := c.UpQueueDepth
	if upQ <= 0 {
		upQ = baseQ
	}
	dnQ := c.DownQueueDepth
	if dnQ <= 0 {
		dnQ = baseQ
	}
	baseMode, _ := normalizeRateMode(c.RateMode)
	upMode := baseMode
	if c.UpRateMode != "" {
		upMode, _ = normalizeRateMode(c.UpRateMode)
	}
	dnMode := baseMode
	if c.DownRateMode != "" {
		dnMode, _ = normalizeRateMode(c.DownRateMode)
	}
	upBurst := c.UpBurstBytes
	if upBurst <= 0 {
		upBurst = c.BurstBytes
	}
	dnBurst := c.DownBurstBytes
	if dnBurst <= 0 {
		dnBurst = c.BurstBytes
	}
	return linkParams{
		upDelay:        upDelay,
		downDelay:      dnDelay,
		upJitter:       upJitter,
		downJitter:     dnJitter,
		upLoss:         upLoss,
		downLoss:       dnLoss,
		upLossCorr:     upCorr,
		downLossCorr:   dnCorr,
		upMbps:         upMbps,
		downMbps:       dnMbps,
		upQueueDepth:   upQ,
		downQueueDepth: dnQ,
		upRateMode:     upMode,
		downRateMode:   dnMode,
		upBurstBytes:   upBurst,
		downBurstBytes: dnBurst,
		dropFirst:      c.DropFirst,
	}
}

// ParseSkewList parses a comma-separated list of per-path extra one-way delays
// in milliseconds (e.g. "0,8,18,32"). An empty string returns []time.Duration{0}.
func ParseSkewList(s string) ([]time.Duration, error) {
	if strings.TrimSpace(s) == "" {
		return []time.Duration{0}, nil
	}
	parts := strings.Split(s, ",")
	out := make([]time.Duration, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		ms, err := strconv.ParseFloat(p, 64)
		if err != nil || math.IsNaN(ms) || math.IsInf(ms, 0) || ms < 0 {
			return nil, fmt.Errorf("invalid path skew entry %q", p)
		}
		ns := ms * float64(time.Millisecond)
		if ns > float64(maxDurationArg) {
			return nil, fmt.Errorf("path skew entry %q overflows duration", p)
		}
		out = append(out, time.Duration(ns))
	}
	if len(out) == 0 {
		return []time.Duration{0}, nil
	}
	return out, nil
}

type schedPkt struct {
	due       time.Time
	seq       uint64
	bp        *[]byte
	pool      *sync.Pool // pool that owns bp (smallPool or largePool)
	n         int
	dst       netip.AddrPort // valid when sending via shared front socket (server->client)
	dstIsV6   bool           // true when front socket is AF_INET6 (including dual-stack)
	conn      *net.UDPConn
	stats     *atomicDirStats
	flowStats *atomicDirStats
}

// pktHeap is a typed binary min-heap ordered by (due, seq). Avoiding
// container/heap eliminates per-packet interface boxing allocations.
type pktHeap []schedPkt

func (h pktHeap) less(i, j int) bool {
	if !h[i].due.Equal(h[j].due) {
		return h[i].due.Before(h[j].due)
	}
	return h[i].seq < h[j].seq
}

func (h *pktHeap) push(pkt schedPkt) {
	s := append(*h, pkt)
	i := len(s) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if !s.less(i, parent) {
			break
		}
		s[i], s[parent] = s[parent], s[i]
		i = parent
	}
	*h = s
}

func (h *pktHeap) pop() schedPkt {
	s := *h
	n := len(s) - 1
	top := s[0]
	s[0] = s[n]
	s[n] = schedPkt{}
	s = s[:n]
	i := 0
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && s.less(right, left) {
			smallest = right
		}
		if !s.less(smallest, i) {
			break
		}
		s[i], s[smallest] = s[smallest], s[i]
		i = smallest
	}
	*h = s
	return top
}

// markovLoss implements a stationary 2-state Gilbert-Elliott loss model:
//
//	P(Bad | Good) = (1 - corr) * loss
//	P(Bad | Bad)  = loss + corr * (1 - loss)
//
// Its stationary probability of being in Bad (dropping) is exactly loss, and
// its expected burst length is 1 / ((1 - corr) * (1 - loss)). When corr == 0,
// transitions are independent and drops are exact i.i.d. Bernoulli(loss).
// When loss == 1.0, every packet is deterministically dropped (100% blackout).
type markovLoss struct {
	loss   float64
	corr   float64
	pG2B   float64
	pB2B   float64
	inBad  bool
	curRun uint64
	rng    *rand.Rand
}

func newMarkovLoss(loss, corr float64, seed1, seed2 uint64) *markovLoss {
	ml := &markovLoss{rng: rand.New(rand.NewPCG(seed1, seed2))}
	ml.sync(loss, corr)
	return ml
}

func (m *markovLoss) sync(loss, corr float64) {
	if loss < 0 {
		loss = 0
	}
	if loss > 1 {
		loss = 1
	}
	if corr < 0 {
		corr = 0
	}
	if corr > 0.99 {
		corr = 0.99
	}
	if m.loss == loss && m.corr == corr {
		return
	}
	lossChanged := m.loss != loss
	m.loss = loss
	m.corr = corr
	if loss >= 1 {
		m.pG2B = 1
		m.pB2B = 1
		m.inBad = true
		return
	}
	m.pG2B = (1 - corr) * loss
	m.pB2B = loss + corr*(1-loss)
	if loss <= 0 {
		m.inBad = false
	} else if lossChanged {
		m.inBad = m.rng.Float64() < loss
	}
}

func (m *markovLoss) drop() bool {
	if m.loss <= 0 {
		return false
	}
	if m.loss >= 1 {
		m.inBad = true
		return true
	}
	u := m.rng.Float64()
	if m.inBad {
		m.inBad = u < m.pB2B
	} else {
		m.inBad = u < m.pG2B
	}
	return m.inBad
}

// dropTracked evaluates drop(), tracks consecutive drop-run lengths, and
// records completed bursts into stats/flowStats with zero allocations.
func (m *markovLoss) dropTracked(stats, flowStats *atomicDirStats) bool {
	if m.drop() {
		m.curRun++
		if flowStats != nil {
			flowStats.curLossRun.Store(m.curRun)
		} else if stats != nil {
			stats.curLossRun.Store(m.curRun)
		}
		return true
	}
	if m.curRun > 0 {
		run := m.curRun
		m.curRun = 0
		if stats != nil {
			stats.lossRuns.record(run)
			if flowStats == nil {
				stats.curLossRun.Store(0)
			}
		}
		if flowStats != nil {
			flowStats.lossRuns.record(run)
			flowStats.curLossRun.Store(0)
		}
	}
	return false
}

func (m *markovLoss) flushRun(stats, flowStats *atomicDirStats) {
	if m.curRun == 0 {
		return
	}
	run := m.curRun
	m.curRun = 0
	if stats != nil {
		stats.lossRuns.record(run)
		if flowStats == nil {
			stats.curLossRun.Store(0)
		}
	}
	if flowStats != nil {
		flowStats.lossRuns.record(run)
		flowStats.curLossRun.Store(0)
	}
}

type rateLimiter struct {
	active   atomic.Bool
	mu       sync.Mutex
	bps      float64       // bytes per second (0 = unlimited)
	maxQueue time.Duration // tail-drop horizon (shaper) or default burst horizon (policer)
	policer  bool          // true = queue-less token bucket; false = FIFO shaper
	burst    float64       // token-bucket capacity in bytes (policer mode)
	tokens   float64       // available tokens in bytes (policer mode)
	lastRef  time.Time     // last token refill timestamp (policer mode)
	nextTx   time.Time     // next serialization departure time (shaper mode)
}

func newRateLimiter(mbps float64, maxQueue time.Duration) *rateLimiter {
	rl := &rateLimiter{}
	rl.configureMode(mbps, maxQueue, RateModeShaper, 0)
	return rl
}

func newRateLimiterWithMode(mbps float64, maxQueue time.Duration, mode RateMode, burstBytes int) *rateLimiter {
	rl := &rateLimiter{}
	rl.configureMode(mbps, maxQueue, mode, burstBytes)
	return rl
}

func (r *rateLimiter) configure(mbps float64, maxQueue time.Duration) {
	r.configureMode(mbps, maxQueue, RateModeShaper, 0)
}

func (r *rateLimiter) configureMode(mbps float64, maxQueue time.Duration, mode RateMode, burstBytes int) {
	r.mu.Lock()
	r.policer = mode == RateModePolicer
	if mbps <= 0 {
		r.bps = 0
		r.maxQueue = maxQueue
		r.burst = 0
		r.tokens = 0
		r.lastRef = time.Time{}
		r.nextTx = time.Time{}
		r.active.Store(false)
	} else {
		r.bps = mbps * 1e6 / 8.0
		r.maxQueue = maxQueue
		if r.policer {
			b := float64(burstBytes)
			if b <= 0 {
				b = r.bps * maxQueue.Seconds()
				if b < 4096 {
					b = 4096
				}
			}
			r.burst = b
			if r.lastRef.IsZero() || r.tokens > b {
				r.tokens = b
			}
		} else {
			r.burst = 0
			r.tokens = 0
			r.lastRef = time.Time{}
		}
		r.active.Store(true)
	}
	r.mu.Unlock()
}

// admit returns (txTime, queueWait, ok). Returns ok=false on tail-drop queue
// overflow (shaper mode) or token exhaustion (policer mode). In policer mode,
// admitted packets always depart at now with zero added queueing delay.
func (r *rateLimiter) admit(now time.Time, wireBytes int) (time.Time, time.Duration, bool) {
	if r == nil || !r.active.Load() {
		return now, 0, true
	}
	r.mu.Lock()
	if r.bps <= 0 {
		r.mu.Unlock()
		return now, 0, true
	}
	if r.policer {
		if r.lastRef.IsZero() {
			r.lastRef = now
			r.tokens = r.burst
		} else if dt := now.Sub(r.lastRef); dt > 0 {
			r.tokens += r.bps * dt.Seconds()
			if r.tokens > r.burst {
				r.tokens = r.burst
			}
			r.lastRef = now
		}
		need := float64(wireBytes + ipUDPOverheadBytes)
		if r.tokens < need {
			r.mu.Unlock()
			return time.Time{}, 0, false
		}
		r.tokens -= need
		r.mu.Unlock()
		return now, 0, true
	}
	serNs := float64(wireBytes+ipUDPOverheadBytes) / r.bps * float64(time.Second)
	var ser time.Duration
	if math.IsInf(serNs, 0) || math.IsNaN(serNs) || serNs > float64(maxDurationArg) {
		ser = maxDurationArg
	} else {
		ser = time.Duration(serNs)
	}
	if r.nextTx.Before(now) {
		r.nextTx = now
	}
	qWait := r.nextTx.Sub(now)
	if qWait > r.maxQueue {
		r.mu.Unlock()
		return time.Time{}, 0, false
	}
	r.nextTx = r.nextTx.Add(ser)
	tx := r.nextTx
	r.mu.Unlock()
	return tx, qWait, true
}

type pipe struct {
	ch        chan schedPkt
	closed    chan struct{}
	closeOnce sync.Once
	seq       atomic.Uint64
	pool      *sync.Pool
	wg        *sync.WaitGroup
}

func newPipe(bufCap int, pool *sync.Pool, wg *sync.WaitGroup) *pipe {
	p := &pipe{
		ch:     make(chan schedPkt, bufCap),
		closed: make(chan struct{}),
		pool:   pool,
		wg:     wg,
	}
	wg.Add(1)
	go p.run()
	return p
}

// enqueue schedules pkt unless the pipe is full or closed. p.ch is never
// closed so concurrent enqueue/close cannot panic; any buffer buffered right at
// teardown is reclaimed by GC once the pipe is unreachable.
func (p *pipe) enqueue(pkt schedPkt) bool {
	select {
	case <-p.closed:
		return false
	default:
	}
	pkt.seq = p.seq.Add(1)
	select {
	case p.ch <- pkt:
		return true
	case <-p.closed:
		return false
	default:
		return false
	}
}

func releasePkt(pkt schedPkt, fallback *sync.Pool) {
	if pkt.bp == nil {
		return
	}
	if pkt.pool != nil {
		pkt.pool.Put(pkt.bp)
	} else if fallback != nil {
		fallback.Put(pkt.bp)
	}
}

func (p *pipe) run() {
	defer p.wg.Done()
	var (
		h          pktHeap
		writer     udpBatchWriter
		batch      [sendBatchSize]schedPkt
		timerArmed bool
		timerDue   time.Time
	)
	defer func() {
		for len(h) > 0 {
			releasePkt(h.pop(), p.pool)
		}
		for {
			select {
			case pkt := <-p.ch:
				releasePkt(pkt, p.pool)
			default:
				return
			}
		}
	}()

	timer := time.NewTimer(time.Hour)
	stopTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerArmed = false
	}
	stopTimer()
	defer timer.Stop()

	drainIncoming := func() bool {
		for i := 0; i < 256; i++ {
			select {
			case pkt := <-p.ch:
				h.push(pkt)
			case <-p.closed:
				return false
			default:
				return true
			}
		}
		return true
	}

	for {
		if len(h) == 0 {
			if timerArmed {
				stopTimer()
			}
			select {
			case pkt := <-p.ch:
				h.push(pkt)
			case <-p.closed:
				return
			}
			if !drainIncoming() {
				return
			}
		}

		// Skip time.Now() and timer churn when the timer is already armed for <= h[0].due.
		if !timerArmed || h[0].due.Before(timerDue) {
			now := time.Now()
			for len(h) > 0 && !h[0].due.After(now) {
				if timerArmed {
					stopTimer()
				}
				nb := 0
				for nb < sendBatchSize && len(h) > 0 && !h[0].due.After(now) {
					batch[nb] = h.pop()
					nb++
				}
				sentPkts, sentBytes := writer.writeBatch(batch[:nb])
				if sentPkts > 0 {
					if st := batch[0].stats; st != nil {
						st.txPkts.Add(sentPkts)
						st.txBytes.Add(sentBytes)
					}
					if fst := batch[0].flowStats; fst != nil {
						fst.txPkts.Add(sentPkts)
						fst.txBytes.Add(sentBytes)
					}
				}
				for i := 0; i < nb; i++ {
					releasePkt(batch[i], p.pool)
					batch[i] = schedPkt{}
				}
				if len(h) > 0 && h[0].due.After(now) {
					now = time.Now()
				}
			}
			if len(h) == 0 {
				continue
			}
			if timerArmed {
				stopTimer()
			}
			wait := h[0].due.Sub(now)
			if wait <= 0 {
				continue
			}
			timer.Reset(wait)
			timerArmed = true
			timerDue = h[0].due
		}

		select {
		case pkt := <-p.ch:
			h.push(pkt)
			if !drainIncoming() {
				return
			}
			// Never let a busy channel starve a ready timer.
			select {
			case <-timer.C:
				timerArmed = false
			default:
			}
		case <-timer.C:
			timerArmed = false
			if !drainIncoming() {
				return
			}
		case <-p.closed:
			return
		}
	}
}

func (p *pipe) close() {
	p.closeOnce.Do(func() {
		close(p.closed)
	})
}

type linkParams struct {
	upDelay        time.Duration
	downDelay      time.Duration
	upJitter       time.Duration
	downJitter     time.Duration
	upLoss         float64
	downLoss       float64
	upLossCorr     float64
	downLossCorr   float64
	upMbps         float64
	downMbps       float64
	upQueueDepth   time.Duration
	downQueueDepth time.Duration
	upRateMode     RateMode
	downRateMode   RateMode
	upBurstBytes   int
	downBurstBytes int
	dropFirst      bool
}

func (cur linkParams) withStep(step PathStep) (next linkParams, upRLChanged, dnRLChanged bool) {
	next = cur
	if step.UpDelay != nil {
		next.upDelay = *step.UpDelay
	}
	if step.DownDelay != nil {
		next.downDelay = *step.DownDelay
	}
	if step.UpJitter != nil {
		next.upJitter = *step.UpJitter
	}
	if step.DownJitter != nil {
		next.downJitter = *step.DownJitter
	}
	if step.UpLoss != nil {
		next.upLoss = *step.UpLoss
	}
	if step.DownLoss != nil {
		next.downLoss = *step.DownLoss
	}
	if step.LossCorr != nil {
		next.upLossCorr = *step.LossCorr
		next.downLossCorr = *step.LossCorr
	}
	if step.UpLossCorr != nil {
		next.upLossCorr = *step.UpLossCorr
	}
	if step.DownLossCorr != nil {
		next.downLossCorr = *step.DownLossCorr
	}
	if step.UpMbps != nil {
		next.upMbps = *step.UpMbps
		upRLChanged = true
	}
	if step.DownMbps != nil {
		next.downMbps = *step.DownMbps
		dnRLChanged = true
	}
	if step.QueueDepth != nil {
		next.upQueueDepth = *step.QueueDepth
		next.downQueueDepth = *step.QueueDepth
		upRLChanged = true
		dnRLChanged = true
	}
	if step.UpQueueDepth != nil {
		next.upQueueDepth = *step.UpQueueDepth
		upRLChanged = true
	}
	if step.DownQueueDepth != nil {
		next.downQueueDepth = *step.DownQueueDepth
		dnRLChanged = true
	}
	if step.RateMode != nil {
		if m, err := normalizeRateMode(*step.RateMode); err == nil {
			next.upRateMode = m
			next.downRateMode = m
			upRLChanged = true
			dnRLChanged = true
		}
	}
	if step.UpRateMode != nil {
		if m, err := normalizeRateMode(*step.UpRateMode); err == nil {
			next.upRateMode = m
			upRLChanged = true
		}
	}
	if step.DownRateMode != nil {
		if m, err := normalizeRateMode(*step.DownRateMode); err == nil {
			next.downRateMode = m
			dnRLChanged = true
		}
	}
	if step.BurstBytes != nil {
		next.upBurstBytes = *step.BurstBytes
		next.downBurstBytes = *step.BurstBytes
		upRLChanged = true
		dnRLChanged = true
	}
	if step.UpBurstBytes != nil {
		next.upBurstBytes = *step.UpBurstBytes
		upRLChanged = true
	}
	if step.DownBurstBytes != nil {
		next.downBurstBytes = *step.DownBurstBytes
		dnRLChanged = true
	}
	if step.DropFirst != nil {
		next.dropFirst = *step.DropFirst
	}
	return next, upRLChanged, dnRLChanged
}

type flowKey struct {
	route int
	addr  netip.AddrPort
}

type routeBinding struct {
	idx       int
	front     *net.UDPConn
	frontIsV6 bool
	taddr     *net.UDPAddr
	target    string
}

type flow struct {
	idx       uint64
	routeIdx  int
	front     *net.UDPConn
	frontIsV6 bool
	target    string
	key       flowKey
	cliAddr   netip.AddrPort
	cliStr    string
	backConn  *net.UDPConn
	skew      time.Duration
	upLoss    *markovLoss
	dnLoss    *markovLoss
	upRng     *rand.Rand
	dnRng     *rand.Rand
	upPipe    *pipe
	dnPipe    *pipe
	upStats   atomicDirStats
	dnStats   atomicDirStats
	lastSeen  atomic.Int64
	evicted   atomic.Bool
}

// Emulator is a running user-space UDP network emulator.
type Emulator struct {
	cfg            Config
	sockBuf        int
	sockRcvBuf     int
	sockSndBuf     int
	skews          []time.Duration
	routes         []*routeBinding
	upRL           *rateLimiter
	dnRL           *rateLimiter
	upStats        atomicDirStats
	dnStats        atomicDirStats
	startTime      time.Time
	pool           sync.Pool // large datagram pool (cfg.BufSize)
	smallPool      sync.Pool // MTU-sized datagram pool (2048 B, 32x smaller memory footprint)
	backReaderPool sync.Pool // pooled batch readers for connected back sockets

	stepMu sync.Mutex
	params atomic.Pointer[linkParams]

	mu      sync.RWMutex
	closed  bool
	flows   map[flowKey]*flow
	flowSeq atomic.Uint64

	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// Start resolves addresses, binds the client-facing UDP socket(s), and starts
// forwarding packets according to cfg. Call Close to stop cleanly.
func Start(cfg Config) (*Emulator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.PipeBuffer <= 0 {
		cfg.PipeBuffer = defaultPipeBuffer
	}
	if cfg.BufSize <= 0 {
		cfg.BufSize = defaultBufSize
	} else if cfg.BufSize < 2048 {
		cfg.BufSize = 2048
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	sockBuf := cfg.SocketBuf
	if sockBuf == 0 {
		sockBuf = defaultSocketBuf
	}
	skews := cfg.PathSkew
	if len(skews) == 0 {
		skews = []time.Duration{0}
	} else {
		skews = append([]time.Duration(nil), skews...)
	}

	routeSpecs := cfg.Routes
	if len(routeSpecs) == 0 {
		routeSpecs = []Route{{ListenAddr: cfg.ListenAddr, TargetAddr: cfg.TargetAddr}}
	}
	routes := make([]*routeBinding, 0, len(routeSpecs))
	closeBound := func() {
		for _, rb := range routes {
			_ = rb.front.Close()
		}
	}
	for i, r := range routeSpecs {
		laddr, err := net.ResolveUDPAddr("udp", r.ListenAddr)
		if err != nil {
			closeBound()
			return nil, fmt.Errorf("netem: resolve listen[%d]: %w", i, err)
		}
		taddr, err := net.ResolveUDPAddr("udp", r.TargetAddr)
		if err != nil {
			closeBound()
			return nil, fmt.Errorf("netem: resolve target[%d]: %w", i, err)
		}
		front, err := net.ListenUDP("udp", laddr)
		if err != nil {
			closeBound()
			return nil, fmt.Errorf("netem: listen udp[%d]: %w", i, err)
		}
		if sockBuf > 0 {
			_ = front.SetReadBuffer(sockBuf)
			_ = front.SetWriteBuffer(sockBuf)
		}
		enableRxOvfl(front)
		frontIsV6 := front.LocalAddr().(*net.UDPAddr).IP.To4() == nil
		routes = append(routes, &routeBinding{
			idx:       i,
			front:     front,
			frontIsV6: frontIsV6,
			taddr:     taddr,
			target:    r.TargetAddr,
		})
	}

	rcvGranted, sndGranted := socketBufSizes(routes[0].front)
	lp := cfg.resolvedParams()
	bufSize := cfg.BufSize
	backBatch := backBatchSize
	if bufSize <= 4096 && frontBatchSize > backBatch {
		backBatch = frontBatchSize
	}

	e := &Emulator{
		cfg:        cfg,
		sockBuf:    sockBuf,
		sockRcvBuf: rcvGranted,
		sockSndBuf: sndGranted,
		skews:      skews,
		routes:     routes,
		upRL:       newRateLimiterWithMode(lp.upMbps, lp.upQueueDepth, lp.upRateMode, lp.upBurstBytes),
		dnRL:       newRateLimiterWithMode(lp.downMbps, lp.downQueueDepth, lp.downRateMode, lp.downBurstBytes),
		startTime:  time.Now(),
		flows:      make(map[flowKey]*flow),
		done:       make(chan struct{}),
	}
	e.params.Store(&lp)
	e.pool = sync.Pool{
		New: func() any {
			b := make([]byte, bufSize)
			return &b
		},
	}
	e.smallPool = sync.Pool{
		New: func() any {
			b := make([]byte, smallBufSize)
			return &b
		},
	}
	e.backReaderPool = sync.Pool{
		New: func() any {
			return newUDPBatchReader(nil, backBatch, bufSize, true)
		},
	}

	var futureSteps []PathStep
	if len(cfg.Schedule) > 0 {
		sched := append([]PathStep(nil), cfg.Schedule...)
		slices.SortStableFunc(sched, func(a, b PathStep) int {
			if a.At < b.At {
				return -1
			}
			if a.At > b.At {
				return 1
			}
			return 0
		})
		for i, step := range sched {
			if step.At == 0 {
				e.applyValidated(step)
				if cfg.OnStep != nil {
					cfg.OnStep(i, step)
				}
			} else {
				futureSteps = append(futureSteps, step)
			}
		}
	}

	for _, rb := range routes {
		e.wg.Add(1)
		go e.frontLoop(rb)
	}
	if cfg.IdleTimeout > 0 {
		e.wg.Add(1)
		go e.reaperLoop()
	}
	if len(futureSteps) > 0 {
		appliedZero := len(cfg.Schedule) - len(futureSteps)
		e.wg.Add(1)
		go e.scheduleLoop(futureSteps, appliedZero)
	}
	return e, nil
}

// Addr returns the first bound client-facing UDP address (useful with port 0).
func (e *Emulator) Addr() *net.UDPAddr {
	return e.routes[0].front.LocalAddr().(*net.UDPAddr)
}

// Addrs returns all bound client-facing UDP addresses in route order.
func (e *Emulator) Addrs() []*net.UDPAddr {
	out := make([]*net.UDPAddr, len(e.routes))
	for i, rb := range e.routes {
		out[i] = rb.front.LocalAddr().(*net.UDPAddr)
	}
	return out
}

// Apply immediately updates the active path parameters using all non-nil fields
// of step. Safe to call concurrently while packets are flowing.
func (e *Emulator) Apply(step PathStep) error {
	if err := step.Validate(); err != nil {
		return err
	}
	e.applyValidated(step)
	return nil
}

func (e *Emulator) applyValidated(step PathStep) {
	e.stepMu.Lock()
	cur := *e.params.Load()
	next, upRLChanged, dnRLChanged := cur.withStep(step)
	if upRLChanged {
		e.upRL.configureMode(next.upMbps, next.upQueueDepth, next.upRateMode, next.upBurstBytes)
	}
	if dnRLChanged {
		e.dnRL.configureMode(next.downMbps, next.downQueueDepth, next.downRateMode, next.downBurstBytes)
	}
	e.params.Store(&next)
	e.stepMu.Unlock()
}

func (e *Emulator) scheduleLoop(steps []PathStep, baseIdx int) {
	defer e.wg.Done()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	for i, step := range steps {
		wait := time.Until(e.startTime.Add(step.At))
		if wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-e.done:
				return
			}
		} else {
			select {
			case <-e.done:
				return
			default:
			}
		}
		e.applyValidated(step)
		if e.cfg.OnStep != nil {
			e.cfg.OnStep(baseIdx+i, step)
		}
	}
}

// Stats returns a point-in-time snapshot of global and per-flow counters.
func (e *Emulator) Stats() Stats {
	e.mu.RLock()
	perFlow := make([]FlowStats, 0, len(e.flows))
	var upExtra, dnExtra []uint64
	for _, f := range e.flows {
		if r := f.upStats.curLossRun.Load(); r > 0 {
			upExtra = append(upExtra, r)
		}
		if r := f.dnStats.curLossRun.Load(); r > 0 {
			dnExtra = append(dnExtra, r)
		}
		perFlow = append(perFlow, FlowStats{
			Index:  f.idx,
			Route:  f.routeIdx,
			Client: f.cliStr,
			Target: f.target,
			Up:     f.upStats.snapshot(),
			Down:   f.dnStats.snapshot(),
		})
	}
	e.mu.RUnlock()
	slices.SortFunc(perFlow, func(a, b FlowStats) int {
		if a.Index < b.Index {
			return -1
		}
		if a.Index > b.Index {
			return 1
		}
		return 0
	})
	return Stats{
		Elapsed:    time.Since(e.startTime),
		Flows:      e.flowSeq.Load(),
		SockRcvBuf: e.sockRcvBuf,
		SockSndBuf: e.sockSndBuf,
		Up:         e.upStats.snapshotWithExtraRuns(upExtra),
		Down:       e.dnStats.snapshotWithExtraRuns(dnExtra),
		PerFlow:    perFlow,
	}
}

// Close shuts down the emulator and waits for all background goroutines and
// per-flow sockets to exit. Safe to call more than once.
func (e *Emulator) Close() error {
	var err error
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closed = true
		flows := make([]*flow, 0, len(e.flows))
		for k, f := range e.flows {
			f.evicted.Store(true)
			flows = append(flows, f)
			delete(e.flows, k)
		}
		e.mu.Unlock()

		close(e.done)
		for _, rb := range e.routes {
			if cerr := rb.front.Close(); cerr != nil && err == nil {
				err = cerr
			}
		}
		for _, f := range flows {
			f.upPipe.close()
			_ = f.backConn.Close()
		}
		e.wg.Wait()
		for _, f := range flows {
			f.upLoss.flushRun(&e.upStats, &f.upStats)
			f.dnLoss.flushRun(&e.dnStats, &f.dnStats)
		}
	})
	return err
}

func jitterOf(rng *rand.Rand, j time.Duration) time.Duration {
	if j <= 0 {
		return 0
	}
	if j > maxDurationArg {
		j = maxDurationArg
	}
	return time.Duration(rng.Int64N(int64(2*j+1))) - j
}

func (e *Emulator) getFlow(rb *routeBinding, cli netip.AddrPort) (*flow, error) {
	key := flowKey{route: rb.idx, addr: cli}
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, net.ErrClosed
	}
	if f, ok := e.flows[key]; ok {
		e.mu.RUnlock()
		return f, nil
	}
	e.mu.RUnlock()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, net.ErrClosed
	}
	if f, ok := e.flows[key]; ok {
		e.mu.Unlock()
		return f, nil
	}
	idx := e.flowSeq.Add(1) - 1
	back, err := net.DialUDP("udp", nil, rb.taddr)
	if err != nil {
		e.mu.Unlock()
		return nil, err
	}
	if e.sockBuf > 0 {
		_ = back.SetReadBuffer(e.sockBuf)
		_ = back.SetWriteBuffer(e.sockBuf)
	}
	enableRxOvfl(back)

	lp := e.params.Load()
	sBase := uint64(e.cfg.Seed) ^ (idx * 0x9e3779b97f4a7c15)
	f := &flow{
		idx:       idx,
		routeIdx:  rb.idx,
		front:     rb.front,
		frontIsV6: rb.frontIsV6,
		target:    rb.target,
		key:       key,
		cliAddr:   cli,
		cliStr:    cli.String(),
		backConn:  back,
		skew:      e.skews[int(idx)%len(e.skews)],
		upLoss:    newMarkovLoss(lp.upLoss, lp.upLossCorr, sBase^1, sBase+17),
		dnLoss:    newMarkovLoss(lp.downLoss, lp.downLossCorr, sBase^2, sBase+31),
		upRng:     rand.New(rand.NewPCG(sBase^3, sBase+47)),
		dnRng:     rand.New(rand.NewPCG(sBase^4, sBase+61)),
		upPipe:    newPipe(e.cfg.PipeBuffer, &e.pool, &e.wg),
		dnPipe:    newPipe(e.cfg.PipeBuffer, &e.pool, &e.wg),
	}
	f.lastSeen.Store(time.Now().UnixNano())
	e.flows[key] = f
	e.wg.Add(1)
	e.mu.Unlock()

	go e.backLoop(f)
	return f, nil
}

func admitAndDrop(now time.Time, n int, dropFirst bool, rl *rateLimiter, ml *markovLoss, stats, flowStats *atomicDirStats) (time.Time, bool) {
	if dropFirst {
		if ml.dropTracked(stats, flowStats) {
			stats.lossDrop.Add(1)
			if flowStats != nil {
				flowStats.lossDrop.Add(1)
			}
			return time.Time{}, false
		}
		txBase, qWait, ok := rl.admit(now, n)
		if !ok {
			stats.queueDrop.Add(1)
			if flowStats != nil {
				flowStats.queueDrop.Add(1)
			}
			return time.Time{}, false
		}
		stats.queueHist.record(qWait)
		if flowStats != nil {
			flowStats.queueHist.record(qWait)
		}
		return txBase, true
	}
	txBase, qWait, ok := rl.admit(now, n)
	if !ok {
		stats.queueDrop.Add(1)
		if flowStats != nil {
			flowStats.queueDrop.Add(1)
		}
		return time.Time{}, false
	}
	stats.queueHist.record(qWait)
	if flowStats != nil {
		flowStats.queueHist.record(qWait)
	}
	if ml.dropTracked(stats, flowStats) {
		stats.lossDrop.Add(1)
		if flowStats != nil {
			flowStats.lossDrop.Add(1)
		}
		return time.Time{}, false
	}
	return txBase, true
}

func (e *Emulator) copyPooled(data []byte) (*[]byte, *sync.Pool) {
	p := &e.pool
	if len(data) <= smallBufSize {
		p = &e.smallPool
	}
	bp := p.Get().(*[]byte)
	copy(*bp, data)
	return bp, p
}

func (e *Emulator) backLoop(fl *flow) {
	defer e.wg.Done()
	br := e.backReaderPool.Get().(*udpBatchReader)
	br.reset(fl.backConn, true)
	defer func() {
		fl.dnLoss.flushRun(&e.dnStats, &fl.dnStats)
		br.release()
		e.backReaderPool.Put(br)
		e.mu.Lock()
		if e.flows[fl.key] == fl {
			fl.evicted.Store(true)
			delete(e.flows, fl.key)
		}
		e.mu.Unlock()
		fl.upPipe.close()
		fl.dnPipe.close()
		_ = fl.backConn.Close()
	}()
	for {
		count, ovflDelta, err := br.readBatch()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-e.done:
				return
			case <-fl.upPipe.closed:
				return
			default:
				// Transient connected-UDP errors (e.g. ICMP ECONNREFUSED / WSAECONNRESET
				// while the target server is starting or restarting) must not kill the flow.
				continue
			}
		}
		if ovflDelta > 0 {
			e.dnStats.sockDrop.Add(ovflDelta)
			fl.dnStats.sockDrop.Add(ovflDelta)
		}
		now := time.Now()
		fl.lastSeen.Store(now.UnixNano())
		lp := e.params.Load()
		fl.dnLoss.sync(lp.downLoss, lp.downLossCorr)

		var batchBytes uint64
		for i := 0; i < count; i++ {
			batchBytes += uint64(len(br.payload(i)))
		}
		e.dnStats.rxPkts.Add(uint64(count))
		e.dnStats.rxBytes.Add(batchBytes)
		fl.dnStats.rxPkts.Add(uint64(count))
		fl.dnStats.rxBytes.Add(batchBytes)

		for i := 0; i < count; i++ {
			data := br.payload(i)
			n := len(data)

			txBase, ok := admitAndDrop(now, n, lp.dropFirst, e.dnRL, fl.dnLoss, &e.dnStats, &fl.dnStats)
			if !ok {
				continue
			}
			due := txBase.Add(lp.downDelay + fl.skew + jitterOf(fl.dnRng, lp.downJitter))
			if due.Before(now) {
				due = now
			}
			bp, pool := e.copyPooled(data)
			if !fl.dnPipe.enqueue(schedPkt{
				due:       due,
				bp:        bp,
				pool:      pool,
				n:         n,
				dst:       fl.cliAddr,
				dstIsV6:   fl.frontIsV6,
				conn:      fl.front,
				stats:     &e.dnStats,
				flowStats: &fl.dnStats,
			}) {
				e.dnStats.queueDrop.Add(1)
				fl.dnStats.queueDrop.Add(1)
				pool.Put(bp)
				continue
			}
		}
	}
}

func (e *Emulator) frontLoop(rb *routeBinding) {
	defer e.wg.Done()
	br := newUDPBatchReader(rb.front, frontBatchSize, e.cfg.BufSize, false)
	var (
		lastAddr netip.AddrPort
		lastFlow *flow
	)
	for {
		count, ovflDelta, err := br.readBatch()
		if err != nil {
			select {
			case <-e.done:
				return
			default:
				continue
			}
		}
		if ovflDelta > 0 {
			e.upStats.sockDrop.Add(ovflDelta)
		}
		now := time.Now()
		nowNs := now.UnixNano()
		lp := e.params.Load()

		for i := 0; i < count; i++ {
			cliAddr := br.addr(i)
			if !cliAddr.IsValid() {
				continue
			}
			var f *flow
			if lastFlow != nil && cliAddr == lastAddr && !lastFlow.evicted.Load() {
				f = lastFlow
			} else {
				var ferr error
				f, ferr = e.getFlow(rb, cliAddr)
				if ferr != nil {
					select {
					case <-e.done:
						return
					default:
						continue
					}
				}
				lastAddr = cliAddr
				lastFlow = f
			}

			data := br.payload(i)
			n := len(data)
			f.lastSeen.Store(nowNs)
			e.upStats.rxPkts.Add(1)
			e.upStats.rxBytes.Add(uint64(n))
			f.upStats.rxPkts.Add(1)
			f.upStats.rxBytes.Add(uint64(n))

			f.upLoss.sync(lp.upLoss, lp.upLossCorr)
			txBase, ok := admitAndDrop(now, n, lp.dropFirst, e.upRL, f.upLoss, &e.upStats, &f.upStats)
			if !ok {
				continue
			}
			due := txBase.Add(lp.upDelay + f.skew + jitterOf(f.upRng, lp.upJitter))
			if due.Before(now) {
				due = now
			}
			bp, pool := e.copyPooled(data)
			if !f.upPipe.enqueue(schedPkt{
				due:       due,
				bp:        bp,
				pool:      pool,
				n:         n,
				conn:      f.backConn,
				stats:     &e.upStats,
				flowStats: &f.upStats,
			}) {
				e.upStats.queueDrop.Add(1)
				f.upStats.queueDrop.Add(1)
				pool.Put(bp)
				continue
			}
		}
	}
}

func (e *Emulator) reaperLoop() {
	defer e.wg.Done()
	interval := e.cfg.IdleTimeout / 2
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	if interval > 5*time.Second {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-e.done:
			return
		case now := <-ticker.C:
			cutoff := now.Add(-e.cfg.IdleTimeout).UnixNano()
			var evicted []*flow
			e.mu.Lock()
			for k, f := range e.flows {
				if f.lastSeen.Load() < cutoff {
					f.evicted.Store(true)
					evicted = append(evicted, f)
					delete(e.flows, k)
				}
			}
			e.mu.Unlock()
			for _, f := range evicted {
				f.upPipe.close()
				_ = f.backConn.Close()
			}
		}
	}
}
