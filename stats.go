// SPDX-License-Identifier: MIT

package netem

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

// queueHistBuckets defines fixed upper bounds (in microseconds) for the
// zero-allocation per-direction queueing delay histogram.
//
// Layout (66 buckets):
//
//	0:      0 us (empty queue / policer)
//	1..10:  100..1000 us in 100 us steps
//	11..29: 2..20 ms in 1 ms steps
//	30..45: 25..100 ms in 5 ms steps
//	46..55: 120..300 ms in 20 ms steps
//	56..62: 400..1000 ms in 100 ms steps
//	63:     2000 ms
//	64:     5000 ms
//	65:     > 5000 ms (capped by exact maxNs on percentile lookup)
const numQueueBuckets = 66

var queueBucketUpperNs = func() [numQueueBuckets]int64 {
	var b [numQueueBuckets]int64
	b[0] = 0
	for i := 1; i <= 10; i++ {
		b[i] = int64(i) * 100 * int64(time.Microsecond)
	}
	for i := 11; i <= 29; i++ {
		b[i] = int64(i-9) * int64(time.Millisecond)
	}
	for i := 30; i <= 45; i++ {
		b[i] = int64(25+(i-30)*5) * int64(time.Millisecond)
	}
	for i := 46; i <= 55; i++ {
		b[i] = int64(120+(i-46)*20) * int64(time.Millisecond)
	}
	for i := 56; i <= 62; i++ {
		b[i] = int64(400+(i-56)*100) * int64(time.Millisecond)
	}
	b[63] = 2000 * int64(time.Millisecond)
	b[64] = 5000 * int64(time.Millisecond)
	b[65] = 10000 * int64(time.Millisecond)
	return b
}()

func queueBucketIndex(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	us := int64(d / time.Microsecond)
	if us*int64(time.Microsecond) < int64(d) {
		us++
	}
	if us <= 1000 {
		return int(1 + (us-1)/100)
	}
	ms := (us + 999) / 1000
	if ms <= 20 {
		return int(9 + ms) // 2ms -> 11, 20ms -> 29
	}
	if ms <= 100 {
		return int(30 + (ms-21)/5) // 21..25 -> 30, 96..100 -> 45
	}
	if ms <= 300 {
		return int(46 + (ms-101)/20) // 101..120 -> 46, 281..300 -> 55
	}
	if ms <= 1000 {
		return int(56 + (ms-301)/100) // 301..400 -> 56, 901..1000 -> 62
	}
	if ms <= 2000 {
		return 63
	}
	if ms <= 5000 {
		return 64
	}
	return 65
}

type atomicQueueHist struct {
	buckets [numQueueBuckets]atomic.Uint64
	maxNs   atomic.Int64
}

func (h *atomicQueueHist) record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.buckets[queueBucketIndex(d)].Add(1)
	ns := int64(d)
	for {
		cur := h.maxNs.Load()
		if ns <= cur {
			return
		}
		if h.maxNs.CompareAndSwap(cur, ns) {
			return
		}
	}
}

func (h *atomicQueueHist) percentiles() (p50, p95, maxD time.Duration) {
	var counts [numQueueBuckets]uint64
	var total uint64
	for i := range counts {
		c := h.buckets[i].Load()
		counts[i] = c
		total += c
	}
	maxNs := h.maxNs.Load()
	if total == 0 {
		return 0, 0, time.Duration(maxNs)
	}
	pick := func(q float64) time.Duration {
		target := uint64(float64(total-1)*q) + 1
		var acc uint64
		for i, c := range counts {
			acc += c
			if acc >= target {
				v := queueBucketUpperNs[i]
				if v > maxNs {
					v = maxNs
				}
				return time.Duration(v)
			}
		}
		return time.Duration(maxNs)
	}
	return pick(0.50), pick(0.95), time.Duration(maxNs)
}

// Loss-burst run-length histogram buckets: exact 1..8, then log2 ranges.
const numBurstBuckets = 12

var burstBucketLabels = [numBurstBuckets]string{
	"1", "2", "3", "4", "5", "6", "7", "8", "9-16", "17-32", "33-64", "65+",
}

func burstBucketIndex(run uint64) int {
	switch {
	case run <= 1:
		return 0
	case run <= 8:
		return int(run - 1)
	case run <= 16:
		return 8
	case run <= 32:
		return 9
	case run <= 64:
		return 10
	default:
		return 11
	}
}

type atomicBurstHist struct {
	runs    atomic.Uint64
	dropped atomic.Uint64
	maxRun  atomic.Uint64
	buckets [numBurstBuckets]atomic.Uint64
}

func (h *atomicBurstHist) record(run uint64) {
	if run == 0 {
		return
	}
	h.runs.Add(1)
	h.dropped.Add(run)
	h.buckets[burstBucketIndex(run)].Add(1)
	for {
		cur := h.maxRun.Load()
		if run <= cur {
			return
		}
		if h.maxRun.CompareAndSwap(cur, run) {
			return
		}
	}
}

// BurstStats summarizes consecutive Markov loss-drop runs.
type BurstStats struct {
	Runs    uint64            `json:"runs"`
	MaxRun  uint64            `json:"max_run"`
	MeanRun float64           `json:"mean_run"`
	Hist    map[string]uint64 `json:"hist,omitempty"`
}

func (h *atomicBurstHist) snapshotWithExtra(extraRuns []uint64) BurstStats {
	runs := h.runs.Load()
	dropped := h.dropped.Load()
	maxRun := h.maxRun.Load()
	var counts [numBurstBuckets]uint64
	for i := range counts {
		counts[i] = h.buckets[i].Load()
	}
	for _, r := range extraRuns {
		if r == 0 {
			continue
		}
		runs++
		dropped += r
		if r > maxRun {
			maxRun = r
		}
		counts[burstBucketIndex(r)]++
	}
	if runs == 0 {
		return BurstStats{}
	}
	hist := make(map[string]uint64, numBurstBuckets)
	for i, c := range counts {
		if c > 0 {
			hist[burstBucketLabels[i]] = c
		}
	}
	return BurstStats{
		Runs:    runs,
		MaxRun:  maxRun,
		MeanRun: float64(dropped) / float64(runs),
		Hist:    hist,
	}
}

// DirStats holds counters and queueing/burst telemetry for one direction
// (uplink or downlink).
type DirStats struct {
	RxPkts    uint64        `json:"rx_pkts"`
	TxPkts    uint64        `json:"tx_pkts"`
	LossDrop  uint64        `json:"loss_drop"`
	QueueDrop uint64        `json:"queue_drop"`
	SockDrop  uint64        `json:"sock_drop,omitempty"`
	RxBytes   uint64        `json:"rx_bytes"`
	TxBytes   uint64        `json:"tx_bytes"`
	QueueP50  time.Duration `json:"-"`
	QueueP95  time.Duration `json:"-"`
	QueueMax  time.Duration `json:"-"`
	LossBurst BurstStats    `json:"-"`
}

// LossPercent returns the total dropped percentage (Markov loss + queue drop).
func (d DirStats) LossPercent() float64 {
	if d.RxPkts == 0 {
		return 0
	}
	return 100 * float64(d.LossDrop+d.QueueDrop) / float64(d.RxPkts)
}

// WireMbps returns the ingress wire rate in Mbps over elapsed.
func (d DirStats) WireMbps(elapsed time.Duration) float64 {
	el := elapsed.Seconds()
	if el <= 0 {
		el = 1e-9
	}
	return float64(d.RxBytes) * 8 / (el * 1e6)
}

// TxMbps returns the actual forwarded throughput in Mbps over elapsed.
func (d DirStats) TxMbps(elapsed time.Duration) float64 {
	el := elapsed.Seconds()
	if el <= 0 {
		el = 1e-9
	}
	return float64(d.TxBytes) * 8 / (el * 1e6)
}

// FlowStats holds counters for one active client flow.
type FlowStats struct {
	Index  uint64   `json:"index"`
	Route  int      `json:"route"`
	Client string   `json:"client"`
	Target string   `json:"target"`
	Up     DirStats `json:"up"`
	Down   DirStats `json:"down"`
}

// Stats is a point-in-time snapshot across both directions.
type Stats struct {
	Elapsed    time.Duration
	Flows      uint64
	SockRcvBuf int
	SockSndBuf int
	Up         DirStats
	Down       DirStats
	PerFlow    []FlowStats
}

type jsonDirStats struct {
	DirStats
	LossPct    float64     `json:"loss_pct"`
	WireMbps   float64     `json:"wire_mbps"`
	TxMbps     float64     `json:"tx_mbps"`
	QueueP50Ms float64     `json:"queue_p50_ms"`
	QueueP95Ms float64     `json:"queue_p95_ms"`
	QueueMaxMs float64     `json:"queue_max_ms"`
	LossBurst  *BurstStats `json:"loss_burst,omitempty"`
}

type jsonFlowStats struct {
	Index  uint64       `json:"index"`
	Route  int          `json:"route"`
	Client string       `json:"client"`
	Target string       `json:"target"`
	Up     jsonDirStats `json:"up"`
	Down   jsonDirStats `json:"down"`
}

type jsonSnapshot struct {
	Tag        string          `json:"tag"`
	ElapsedS   float64         `json:"elapsed_s"`
	Flows      uint64          `json:"flows"`
	SockRcvBuf int             `json:"sock_rcvbuf,omitempty"`
	SockSndBuf int             `json:"sock_sndbuf,omitempty"`
	Up         jsonDirStats    `json:"up"`
	Down       jsonDirStats    `json:"down"`
	PerFlow    []jsonFlowStats `json:"per_flow,omitempty"`
}

// JSON renders a single-line JSON object suitable for automated benchmark
// scripts and NDJSON log pipelines. Set includeFlows to include per-flow stats.
func (s Stats) JSON(tag string, includeFlows bool) string {
	el := s.Elapsed.Seconds()
	if el <= 0 {
		el = 1e-9
	}
	toDir := func(d DirStats) jsonDirStats {
		var burst *BurstStats
		if d.LossBurst.Runs > 0 {
			b := d.LossBurst
			burst = &b
		}
		return jsonDirStats{
			DirStats:   d,
			LossPct:    d.LossPercent(),
			WireMbps:   float64(d.RxBytes) * 8 / (el * 1e6),
			TxMbps:     float64(d.TxBytes) * 8 / (el * 1e6),
			QueueP50Ms: float64(d.QueueP50) / float64(time.Millisecond),
			QueueP95Ms: float64(d.QueueP95) / float64(time.Millisecond),
			QueueMaxMs: float64(d.QueueMax) / float64(time.Millisecond),
			LossBurst:  burst,
		}
	}
	snap := jsonSnapshot{
		Tag:        tag,
		ElapsedS:   s.Elapsed.Seconds(),
		Flows:      s.Flows,
		SockRcvBuf: s.SockRcvBuf,
		SockSndBuf: s.SockSndBuf,
		Up:         toDir(s.Up),
		Down:       toDir(s.Down),
	}
	if includeFlows && len(s.PerFlow) > 0 {
		snap.PerFlow = make([]jsonFlowStats, len(s.PerFlow))
		for i, fl := range s.PerFlow {
			snap.PerFlow[i] = jsonFlowStats{
				Index:  fl.Index,
				Route:  fl.Route,
				Client: fl.Client,
				Target: fl.Target,
				Up:     toDir(fl.Up),
				Down:   toDir(fl.Down),
			}
		}
	}
	b, _ := json.Marshal(snap)
	return string(b)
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
	rxPkts     atomic.Uint64
	lossDrop   atomic.Uint64
	queueDrop  atomic.Uint64
	sockDrop   atomic.Uint64
	txPkts     atomic.Uint64
	rxBytes    atomic.Uint64
	txBytes    atomic.Uint64
	curLossRun atomic.Uint64
	queueHist  atomicQueueHist
	lossRuns   atomicBurstHist
}

func (a *atomicDirStats) snapshotWithExtraRuns(extraRuns []uint64) DirStats {
	p50, p95, maxQ := a.queueHist.percentiles()
	return DirStats{
		RxPkts:    a.rxPkts.Load(),
		TxPkts:    a.txPkts.Load(),
		LossDrop:  a.lossDrop.Load(),
		QueueDrop: a.queueDrop.Load(),
		SockDrop:  a.sockDrop.Load(),
		RxBytes:   a.rxBytes.Load(),
		TxBytes:   a.txBytes.Load(),
		QueueP50:  p50,
		QueueP95:  p95,
		QueueMax:  maxQ,
		LossBurst: a.lossRuns.snapshotWithExtra(extraRuns),
	}
}

func (a *atomicDirStats) snapshot() DirStats {
	cur := a.curLossRun.Load()
	if cur > 0 {
		var one [1]uint64
		one[0] = cur
		return a.snapshotWithExtraRuns(one[:])
	}
	return a.snapshotWithExtraRuns(nil)
}
