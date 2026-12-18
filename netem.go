// SPDX-License-Identifier: MIT

// Package netem implements a deterministic, user-space UDP network emulator for
// repeatable A/B transport benchmarks without root privileges or network
// namespaces.
//
// It sits in front of one or more UDP servers as a transparent per-flow proxy
// and applies:
//   - asymmetric uplink/downlink base delay, uniform jitter, and per-flow RTT skew,
//   - fixed-seed Gilbert-Elliott 2-state Markov burst loss (corr=0 reduces to i.i.d.),
//   - optional per-direction wire-rate shaping with a bounded tail-drop queue
//     shared across all flows and routes (for multi-flow fairness benchmarks),
//   - timed or programmatic mid-run path parameter steps (RTT, loss, rate changes),
//   - exact global and per-flow packet, drop, and wire-rate accounting.
package netem

import (
	"container/heap"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBufSize     = 65535
	defaultPipeBuffer  = 16384
	defaultQueueDepth  = 80 * time.Millisecond
	defaultIdleTimeout = 2 * time.Minute
	ipUDPOverheadBytes = 28 // IPv4 (20B) + UDP (8B) wire overhead estimate (IPv6+UDP is 48B)
	maxDurationArg     = time.Duration(math.MaxInt64 / 2)
)

// Config controls an Emulator instance.
type Config struct {
	ListenAddr string  // single-route client-facing UDP address (e.g. "127.0.0.1:14434" or "127.0.0.1:0")
	TargetAddr string  // single-route upstream UDP server address (e.g. "127.0.0.1:4434")
	Routes     []Route // optional multi-route listeners sharing one bottleneck (mutually exclusive with ListenAddr/TargetAddr)

	UpDelay    time.Duration   // one-way client->server base delay
	DownDelay  time.Duration   // one-way server->client base delay
	UpJitter   time.Duration   // uplink uniform +/- jitter
	DownJitter time.Duration   // downlink uniform +/- jitter
	PathSkew   []time.Duration // per-flow extra one-way delay (applied symmetrically, round-robin)

	UpLoss   float64 // uplink loss probability in [0, 1)
	DownLoss float64 // downlink loss probability in [0, 1)
	LossCorr float64 // Gilbert-Elliott burst correlation in [0, 0.99] (0 = i.i.d.)

	UpMbps     float64       // uplink wire rate cap in Mbps (0 = unlimited)
	DownMbps   float64       // downlink wire rate cap in Mbps (0 = unlimited)
	QueueDepth time.Duration // tail-drop horizon when a rate cap is set (<=0 defaults to 80ms)
	DropFirst  bool          // apply Markov loss before rate cap (downstream bottleneck); default caps rate first (egress policer)

	Schedule []PathStep          // optional timed mid-run path changes (sorted by At)
	OnStep   func(int, PathStep) // optional callback invoked when each scheduled step fires

	IdleTimeout time.Duration // evict idle flows after this duration (0 = 2m, <0 = disabled)
	PipeBuffer  int           // per-flow direction queue capacity (<=0 defaults to 16384)
	BufSize     int           // per-packet read buffer size (<=0 defaults to 65535)
	Seed        int64         // deterministic PCG base seed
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
	if c.UpDelay < 0 || c.DownDelay < 0 || c.UpDelay > maxDurationArg || c.DownDelay > maxDurationArg {
		return errors.New("netem: delays out of range")
	}
	if c.UpJitter < 0 || c.DownJitter < 0 || c.UpJitter > maxDurationArg || c.DownJitter > maxDurationArg {
		return errors.New("netem: jitter out of range")
	}
	for _, s := range c.PathSkew {
		if s < 0 || s > maxDurationArg {
			return errors.New("netem: path skew entry out of range")
		}
	}
	if math.IsNaN(c.UpLoss) || c.UpLoss < 0 || c.UpLoss >= 1 {
		return fmt.Errorf("netem: UpLoss must be in [0, 1), got %v", c.UpLoss)
	}
	if math.IsNaN(c.DownLoss) || c.DownLoss < 0 || c.DownLoss >= 1 {
		return fmt.Errorf("netem: DownLoss must be in [0, 1), got %v", c.DownLoss)
	}
	if math.IsNaN(c.LossCorr) || c.LossCorr < 0 || c.LossCorr > 0.99 {
		return fmt.Errorf("netem: LossCorr must be in [0, 0.99], got %v", c.LossCorr)
	}
	if math.IsNaN(c.UpMbps) || math.IsInf(c.UpMbps, 0) || c.UpMbps < 0 ||
		math.IsNaN(c.DownMbps) || math.IsInf(c.DownMbps, 0) || c.DownMbps < 0 {
		return errors.New("netem: rate caps must be finite and >= 0")
	}
	if c.QueueDepth < 0 || c.QueueDepth > maxDurationArg {
		return errors.New("netem: QueueDepth out of range")
	}
	for i, step := range c.Schedule {
		if err := step.Validate(); err != nil {
			return fmt.Errorf("netem: schedule[%d]: %w", i, err)
		}
	}
	return nil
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

// DirStats holds counters for one direction (uplink or downlink).
type DirStats struct {
	RxPkts    uint64
	TxPkts    uint64
	LossDrop  uint64
	QueueDrop uint64
	RxBytes   uint64
	TxBytes   uint64
}

// LossPercent returns the total dropped percentage (Markov loss + queue drop).
func (d DirStats) LossPercent() float64 {
	if d.RxPkts == 0 {
		return 0
	}
	return 100 * float64(d.LossDrop+d.QueueDrop) / float64(d.RxPkts)
}

// FlowStats holds counters for one active client flow.
type FlowStats struct {
	Index  uint64
	Route  int
	Client string
	Target string
	Up     DirStats
	Down   DirStats
}

// Stats is a point-in-time snapshot across both directions.
type Stats struct {
	Elapsed time.Duration
	Flows   uint64
	Up      DirStats
	Down    DirStats
	PerFlow []FlowStats
}

// Format renders a compact single-line summary suitable for logs and scripts.
func (s Stats) Format(tag string) string {
	el := s.Elapsed.Seconds()
	if el <= 0 {
		el = 1e-9
	}
	return fmt.Sprintf("[NETEM %s] elapsed=%.2fs flows=%d | UP rx=%d tx=%d lossDrop=%d qDrop=%d (%.2f%%) wire=%.2fMbps | DN rx=%d tx=%d lossDrop=%d qDrop=%d (%.2f%%) wire=%.2fMbps",
		tag, s.Elapsed.Seconds(), s.Flows,
		s.Up.RxPkts, s.Up.TxPkts, s.Up.LossDrop, s.Up.QueueDrop, s.Up.LossPercent(), float64(s.Up.RxBytes)*8/(el*1e6),
		s.Down.RxPkts, s.Down.TxPkts, s.Down.LossDrop, s.Down.QueueDrop, s.Down.LossPercent(), float64(s.Down.RxBytes)*8/(el*1e6),
	)
}

// FormatFlows renders per-flow lines ordered by arrival index.
func (s Stats) FormatFlows(tag string) string {
	if len(s.PerFlow) == 0 {
		return ""
	}
	el := s.Elapsed.Seconds()
	if el <= 0 {
		el = 1e-9
	}
	var b strings.Builder
	for i, fl := range s.PerFlow {
		if i > 0 {
			b.WriteByte('\n')
		}
		fmt.Fprintf(&b, "[NETEM %s FLOW %d] route=%d %s->%s | UP rx=%d tx=%d lossDrop=%d qDrop=%d (%.2f%%) tx=%.2fMbps | DN rx=%d tx=%d lossDrop=%d qDrop=%d (%.2f%%) tx=%.2fMbps",
			tag, fl.Index, fl.Route, fl.Client, fl.Target,
			fl.Up.RxPkts, fl.Up.TxPkts, fl.Up.LossDrop, fl.Up.QueueDrop, fl.Up.LossPercent(), float64(fl.Up.TxBytes)*8/(el*1e6),
			fl.Down.RxPkts, fl.Down.TxPkts, fl.Down.LossDrop, fl.Down.QueueDrop, fl.Down.LossPercent(), float64(fl.Down.TxBytes)*8/(el*1e6),
		)
	}
	return b.String()
}

type atomicDirStats struct {
	rxPkts    atomic.Uint64
	lossDrop  atomic.Uint64
	queueDrop atomic.Uint64
	txPkts    atomic.Uint64
	rxBytes   atomic.Uint64
	txBytes   atomic.Uint64
}

func (a *atomicDirStats) snapshot() DirStats {
	return DirStats{
		RxPkts:    a.rxPkts.Load(),
		TxPkts:    a.txPkts.Load(),
		LossDrop:  a.lossDrop.Load(),
		QueueDrop: a.queueDrop.Load(),
		RxBytes:   a.rxBytes.Load(),
		TxBytes:   a.txBytes.Load(),
	}
}

type schedPkt struct {
	due       time.Time
	seq       uint64
	bp        *[]byte
	n         int
	dst       *net.UDPAddr // non-nil when sending via shared front socket (server->client)
	conn      *net.UDPConn
	stats     *atomicDirStats
	flowStats *atomicDirStats
}

type pktHeap []schedPkt

func (h pktHeap) Len() int { return len(h) }
func (h pktHeap) Less(i, j int) bool {
	if !h[i].due.Equal(h[j].due) {
		return h[i].due.Before(h[j].due)
	}
	return h[i].seq < h[j].seq
}
func (h pktHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *pktHeap) Push(x any)   { *h = append(*h, x.(schedPkt)) }
func (h *pktHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = schedPkt{}
	*h = old[:n-1]
	return item
}

// markovLoss implements a stationary 2-state Gilbert-Elliott loss model:
//
//	P(Bad | Good) = (1 - corr) * loss
//	P(Bad | Bad)  = loss + corr * (1 - loss)
//
// Its stationary probability of being in Bad (dropping) is exactly loss, and
// its expected burst length is 1 / ((1 - corr) * (1 - loss)). When corr == 0,
// transitions are independent and drops are exact i.i.d. Bernoulli(loss).
type markovLoss struct {
	loss  float64
	corr  float64
	pG2B  float64
	pB2B  float64
	inBad bool
	rng   *rand.Rand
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
	if loss >= 1 {
		loss = 0.999999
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
	u := m.rng.Float64()
	if m.inBad {
		m.inBad = u < m.pB2B
	} else {
		m.inBad = u < m.pG2B
	}
	return m.inBad
}

type rateLimiter struct {
	active   atomic.Bool
	mu       sync.Mutex
	bps      float64       // bytes per second (0 = unlimited)
	maxQueue time.Duration // tail-drop horizon
	nextTx   time.Time
}

func newRateLimiter(mbps float64, maxQueue time.Duration) *rateLimiter {
	rl := &rateLimiter{}
	rl.configure(mbps, maxQueue)
	return rl
}

func (r *rateLimiter) configure(mbps float64, maxQueue time.Duration) {
	r.mu.Lock()
	if mbps <= 0 {
		r.bps = 0
		r.maxQueue = maxQueue
		r.nextTx = time.Time{}
		r.active.Store(false)
	} else {
		r.bps = mbps * 1e6 / 8.0
		r.maxQueue = maxQueue
		r.active.Store(true)
	}
	r.mu.Unlock()
}

// admit returns (txTime, ok). Returns ok=false on tail-drop queue overflow.
func (r *rateLimiter) admit(now time.Time, wireBytes int) (time.Time, bool) {
	if r == nil || !r.active.Load() {
		return now, true
	}
	r.mu.Lock()
	if r.bps <= 0 {
		r.mu.Unlock()
		return now, true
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
	if r.nextTx.Sub(now) > r.maxQueue {
		r.mu.Unlock()
		return time.Time{}, false
	}
	r.nextTx = r.nextTx.Add(ser)
	tx := r.nextTx
	r.mu.Unlock()
	return tx, true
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

func (p *pipe) run() {
	defer p.wg.Done()
	var h pktHeap
	heap.Init(&h)
	defer func() {
		for h.Len() > 0 {
			pkt := heap.Pop(&h).(schedPkt)
			p.pool.Put(pkt.bp)
		}
		for {
			select {
			case pkt := <-p.ch:
				p.pool.Put(pkt.bp)
			default:
				return
			}
		}
	}()

	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	drainIncoming := func() bool {
		for {
			select {
			case pkt := <-p.ch:
				heap.Push(&h, pkt)
			case <-p.closed:
				return false
			default:
				return true
			}
		}
	}

	for {
		if h.Len() == 0 {
			select {
			case pkt := <-p.ch:
				heap.Push(&h, pkt)
			case <-p.closed:
				return
			}
			if !drainIncoming() {
				return
			}
		}

		now := time.Now()
		for h.Len() > 0 && !h[0].due.After(now) {
			pkt := heap.Pop(&h).(schedPkt)
			var werr error
			if pkt.dst != nil {
				_, werr = pkt.conn.WriteToUDP((*pkt.bp)[:pkt.n], pkt.dst)
			} else {
				_, werr = pkt.conn.Write((*pkt.bp)[:pkt.n])
			}
			if werr == nil {
				if pkt.stats != nil {
					pkt.stats.txPkts.Add(1)
					pkt.stats.txBytes.Add(uint64(pkt.n))
				}
				if pkt.flowStats != nil {
					pkt.flowStats.txPkts.Add(1)
					pkt.flowStats.txBytes.Add(uint64(pkt.n))
				}
			}
			p.pool.Put(pkt.bp)
			if h.Len() > 0 && h[0].due.After(now) {
				now = time.Now()
			}
		}
		if h.Len() == 0 {
			continue
		}

		wait := h[0].due.Sub(now)
		if wait > 0 {
			timer.Reset(wait)
			select {
			case pkt := <-p.ch:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				heap.Push(&h, pkt)
				if !drainIncoming() {
					return
				}
			case <-timer.C:
				if !drainIncoming() {
					return
				}
			case <-p.closed:
				return
			}
		}
	}
}

func (p *pipe) close() {
	p.closeOnce.Do(func() {
		close(p.closed)
	})
}

type linkParams struct {
	upDelay    time.Duration
	downDelay  time.Duration
	upJitter   time.Duration
	downJitter time.Duration
	upLoss     float64
	downLoss   float64
	lossCorr   float64
	upMbps     float64
	downMbps   float64
	queueDepth time.Duration
	dropFirst  bool
}

type routeBinding struct {
	idx    int
	front  *net.UDPConn
	taddr  *net.UDPAddr
	target string
}

type flow struct {
	idx      uint64
	routeIdx int
	front    *net.UDPConn
	target   string
	key      string
	cliAddr  *net.UDPAddr
	backConn *net.UDPConn
	skew     time.Duration
	upLoss   *markovLoss
	dnLoss   *markovLoss
	upRng    *rand.Rand
	dnRng    *rand.Rand
	upPipe   *pipe
	dnPipe   *pipe
	upStats  atomicDirStats
	dnStats  atomicDirStats
	lastSeen atomic.Int64
}

// Emulator is a running user-space UDP network emulator.
type Emulator struct {
	cfg       Config
	skews     []time.Duration
	routes    []*routeBinding
	upRL      *rateLimiter
	dnRL      *rateLimiter
	upStats   atomicDirStats
	dnStats   atomicDirStats
	startTime time.Time
	pool      sync.Pool

	stepMu sync.Mutex
	params atomic.Pointer[linkParams]

	mu      sync.Mutex
	closed  bool
	flows   map[string]*flow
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
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = defaultQueueDepth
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
		_ = front.SetReadBuffer(16 << 20)
		_ = front.SetWriteBuffer(16 << 20)
		routes = append(routes, &routeBinding{
			idx:    i,
			front:  front,
			taddr:  taddr,
			target: r.TargetAddr,
		})
	}

	bufSize := cfg.BufSize
	e := &Emulator{
		cfg:       cfg,
		skews:     skews,
		routes:    routes,
		upRL:      newRateLimiter(cfg.UpMbps, cfg.QueueDepth),
		dnRL:      newRateLimiter(cfg.DownMbps, cfg.QueueDepth),
		startTime: time.Now(),
		flows:     make(map[string]*flow),
		done:      make(chan struct{}),
	}
	e.params.Store(&linkParams{
		upDelay:    cfg.UpDelay,
		downDelay:  cfg.DownDelay,
		upJitter:   cfg.UpJitter,
		downJitter: cfg.DownJitter,
		upLoss:     cfg.UpLoss,
		downLoss:   cfg.DownLoss,
		lossCorr:   cfg.LossCorr,
		upMbps:     cfg.UpMbps,
		downMbps:   cfg.DownMbps,
		queueDepth: cfg.QueueDepth,
		dropFirst:  cfg.DropFirst,
	})
	e.pool = sync.Pool{
		New: func() any {
			b := make([]byte, bufSize)
			return &b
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
	rlChanged := false
	if step.UpDelay != nil {
		cur.upDelay = *step.UpDelay
	}
	if step.DownDelay != nil {
		cur.downDelay = *step.DownDelay
	}
	if step.UpJitter != nil {
		cur.upJitter = *step.UpJitter
	}
	if step.DownJitter != nil {
		cur.downJitter = *step.DownJitter
	}
	if step.UpLoss != nil {
		cur.upLoss = *step.UpLoss
	}
	if step.DownLoss != nil {
		cur.downLoss = *step.DownLoss
	}
	if step.LossCorr != nil {
		cur.lossCorr = *step.LossCorr
	}
	if step.UpMbps != nil {
		cur.upMbps = *step.UpMbps
		rlChanged = true
	}
	if step.DownMbps != nil {
		cur.downMbps = *step.DownMbps
		rlChanged = true
	}
	if step.QueueDepth != nil {
		cur.queueDepth = *step.QueueDepth
		rlChanged = true
	}
	if step.DropFirst != nil {
		cur.dropFirst = *step.DropFirst
	}
	if rlChanged {
		e.upRL.configure(cur.upMbps, cur.queueDepth)
		e.dnRL.configure(cur.downMbps, cur.queueDepth)
	}
	next := cur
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
	e.mu.Lock()
	perFlow := make([]FlowStats, 0, len(e.flows))
	for _, f := range e.flows {
		perFlow = append(perFlow, FlowStats{
			Index:  f.idx,
			Route:  f.routeIdx,
			Client: f.cliAddr.String(),
			Target: f.target,
			Up:     f.upStats.snapshot(),
			Down:   f.dnStats.snapshot(),
		})
	}
	e.mu.Unlock()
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
		Elapsed: time.Since(e.startTime),
		Flows:   e.flowSeq.Load(),
		Up:      e.upStats.snapshot(),
		Down:    e.dnStats.snapshot(),
		PerFlow: perFlow,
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

func (e *Emulator) getFlow(rb *routeBinding, cli *net.UDPAddr) (*flow, error) {
	key := strconv.Itoa(rb.idx) + ":" + cli.String()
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
	_ = back.SetReadBuffer(16 << 20)
	_ = back.SetWriteBuffer(16 << 20)

	lp := e.params.Load()
	cliCopy := &net.UDPAddr{IP: append(net.IP(nil), cli.IP...), Port: cli.Port, Zone: cli.Zone}
	sBase := uint64(e.cfg.Seed) ^ (idx * 0x9e3779b97f4a7c15)
	f := &flow{
		idx:      idx,
		routeIdx: rb.idx,
		front:    rb.front,
		target:   rb.target,
		key:      key,
		cliAddr:  cliCopy,
		backConn: back,
		skew:     e.skews[int(idx)%len(e.skews)],
		upLoss:   newMarkovLoss(lp.upLoss, lp.lossCorr, sBase^1, sBase+17),
		dnLoss:   newMarkovLoss(lp.downLoss, lp.lossCorr, sBase^2, sBase+31),
		upRng:    rand.New(rand.NewPCG(sBase^3, sBase+47)),
		dnRng:    rand.New(rand.NewPCG(sBase^4, sBase+61)),
		upPipe:   newPipe(e.cfg.PipeBuffer, &e.pool, &e.wg),
		dnPipe:   newPipe(e.cfg.PipeBuffer, &e.pool, &e.wg),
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
		if ml.drop() {
			stats.lossDrop.Add(1)
			if flowStats != nil {
				flowStats.lossDrop.Add(1)
			}
			return time.Time{}, false
		}
		txBase, ok := rl.admit(now, n)
		if !ok {
			stats.queueDrop.Add(1)
			if flowStats != nil {
				flowStats.queueDrop.Add(1)
			}
			return time.Time{}, false
		}
		return txBase, true
	}
	txBase, ok := rl.admit(now, n)
	if !ok {
		stats.queueDrop.Add(1)
		if flowStats != nil {
			flowStats.queueDrop.Add(1)
		}
		return time.Time{}, false
	}
	if ml.drop() {
		stats.lossDrop.Add(1)
		if flowStats != nil {
			flowStats.lossDrop.Add(1)
		}
		return time.Time{}, false
	}
	return txBase, true
}

func (e *Emulator) backLoop(fl *flow) {
	defer e.wg.Done()
	defer func() {
		e.mu.Lock()
		if e.flows[fl.key] == fl {
			delete(e.flows, fl.key)
		}
		e.mu.Unlock()
		fl.upPipe.close()
		fl.dnPipe.close()
		_ = fl.backConn.Close()
	}()
	for {
		bp := e.pool.Get().(*[]byte)
		n, err := fl.backConn.Read(*bp)
		if err != nil {
			e.pool.Put(bp)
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
		now := time.Now()
		fl.lastSeen.Store(now.UnixNano())
		e.dnStats.rxPkts.Add(1)
		e.dnStats.rxBytes.Add(uint64(n))
		fl.dnStats.rxPkts.Add(1)
		fl.dnStats.rxBytes.Add(uint64(n))

		lp := e.params.Load()
		fl.dnLoss.sync(lp.downLoss, lp.lossCorr)
		txBase, ok := admitAndDrop(now, n, lp.dropFirst, e.dnRL, fl.dnLoss, &e.dnStats, &fl.dnStats)
		if !ok {
			e.pool.Put(bp)
			continue
		}
		due := txBase.Add(lp.downDelay + fl.skew + jitterOf(fl.dnRng, lp.downJitter))
		if due.Before(now) {
			due = now
		}
		if !fl.dnPipe.enqueue(schedPkt{due: due, bp: bp, n: n, dst: fl.cliAddr, conn: fl.front, stats: &e.dnStats, flowStats: &fl.dnStats}) {
			e.dnStats.queueDrop.Add(1)
			fl.dnStats.queueDrop.Add(1)
			e.pool.Put(bp)
			continue
		}
	}
}

func (e *Emulator) frontLoop(rb *routeBinding) {
	defer e.wg.Done()
	for {
		bp := e.pool.Get().(*[]byte)
		n, cliAddr, err := rb.front.ReadFromUDP(*bp)
		if err != nil {
			e.pool.Put(bp)
			select {
			case <-e.done:
				return
			default:
				continue
			}
		}
		f, err := e.getFlow(rb, cliAddr)
		if err != nil {
			e.pool.Put(bp)
			select {
			case <-e.done:
				return
			default:
				continue
			}
		}
		now := time.Now()
		f.lastSeen.Store(now.UnixNano())
		e.upStats.rxPkts.Add(1)
		e.upStats.rxBytes.Add(uint64(n))
		f.upStats.rxPkts.Add(1)
		f.upStats.rxBytes.Add(uint64(n))

		lp := e.params.Load()
		f.upLoss.sync(lp.upLoss, lp.lossCorr)
		txBase, ok := admitAndDrop(now, n, lp.dropFirst, e.upRL, f.upLoss, &e.upStats, &f.upStats)
		if !ok {
			e.pool.Put(bp)
			continue
		}
		due := txBase.Add(lp.upDelay + f.skew + jitterOf(f.upRng, lp.upJitter))
		if due.Before(now) {
			due = now
		}
		if !f.upPipe.enqueue(schedPkt{due: due, bp: bp, n: n, conn: f.backConn, stats: &e.upStats, flowStats: &f.upStats}) {
			e.upStats.queueDrop.Add(1)
			f.upStats.queueDrop.Add(1)
			e.pool.Put(bp)
			continue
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
