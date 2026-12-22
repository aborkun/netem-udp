// SPDX-License-Identifier: MIT

package netem

import (
	"slices"
	"sync"
	"time"

	"math/rand/v2"
)

type simPkt struct {
	due  time.Time
	seq  uint64
	data []byte
}

type simHeap []simPkt

func (h simHeap) less(i, j int) bool {
	if !h[i].due.Equal(h[j].due) {
		return h[i].due.Before(h[j].due)
	}
	return h[i].seq < h[j].seq
}

func (h *simHeap) push(pkt simPkt) {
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

func (h *simHeap) pop() simPkt {
	s := *h
	n := len(s) - 1
	top := s[0]
	s[0] = s[n]
	s[n] = simPkt{}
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

// SimLink is an in-process, zero-socket deterministic virtual link sharing the
// exact impairment, rate-limiting, Gilbert-Elliott burst loss, and scheduling
// engine as Emulator. It is designed for repeatable multi-seed virtual-clock
// Go tests (including discrete-event loops and testing/synctest).
//
// All methods are safe for concurrent use.
type SimLink struct {
	mu      sync.Mutex
	start   time.Time
	params  linkParams
	upRL    *rateLimiter
	dnRL    *rateLimiter
	upLoss  *markovLoss
	dnLoss  *markovLoss
	upRng   *rand.Rand
	dnRng   *rand.Rand
	upQ     simHeap
	dnQ     simHeap
	upSeq   uint64
	dnSeq   uint64
	upStats atomicDirStats
	dnStats atomicDirStats
	steps   []PathStep
	stepIdx int
	onStep  func(int, PathStep)
}

// NewSim creates a deterministic virtual link anchored at startTime.
// ListenAddr, TargetAddr, and Routes in cfg are ignored.
func NewSim(cfg Config, startTime time.Time) (*SimLink, error) {
	if err := cfg.validateImpairment(); err != nil {
		return nil, err
	}
	lp := cfg.resolvedParams()
	sBase := uint64(cfg.Seed)
	s := &SimLink{
		start:  startTime,
		params: lp,
		upRL:   newRateLimiterWithMode(lp.upMbps, lp.upQueueDepth, lp.upRateMode, lp.upBurstBytes),
		dnRL:   newRateLimiterWithMode(lp.downMbps, lp.downQueueDepth, lp.downRateMode, lp.downBurstBytes),
		upLoss: newMarkovLoss(lp.upLoss, lp.upLossCorr, sBase^1, sBase+17),
		dnLoss: newMarkovLoss(lp.downLoss, lp.downLossCorr, sBase^2, sBase+31),
		upRng:  rand.New(rand.NewPCG(sBase^3, sBase+47)),
		dnRng:  rand.New(rand.NewPCG(sBase^4, sBase+61)),
		onStep: cfg.OnStep,
	}
	if len(cfg.Schedule) > 0 {
		s.steps = append([]PathStep(nil), cfg.Schedule...)
		slices.SortStableFunc(s.steps, func(a, b PathStep) int {
			if a.At < b.At {
				return -1
			}
			if a.At > b.At {
				return 1
			}
			return 0
		})
		s.advanceStepsLocked(startTime)
	}
	return s, nil
}

func (s *SimLink) applyLocked(step PathStep) {
	next, upChg, dnChg := s.params.withStep(step)
	if upChg {
		s.upRL.configureMode(next.upMbps, next.upQueueDepth, next.upRateMode, next.upBurstBytes)
	}
	if dnChg {
		s.dnRL.configureMode(next.downMbps, next.downQueueDepth, next.downRateMode, next.downBurstBytes)
	}
	s.params = next
}

func (s *SimLink) advanceStepsLocked(now time.Time) {
	elapsed := now.Sub(s.start)
	for s.stepIdx < len(s.steps) && s.steps[s.stepIdx].At <= elapsed {
		idx := s.stepIdx
		st := s.steps[idx]
		s.stepIdx++
		s.applyLocked(st)
		if s.onStep != nil {
			s.onStep(idx, st)
		}
	}
}

// Apply immediately updates active path parameters.
func (s *SimLink) Apply(step PathStep) error {
	if err := step.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	s.applyLocked(step)
	s.mu.Unlock()
	return nil
}

// SendUp injects a client->server packet at virtual timestamp now. The payload
// is copied so callers may reuse their slice immediately. Returns true if
// admitted (not dropped by loss or queue/policer).
func (s *SimLink) SendUp(now time.Time, payload []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advanceStepsLocked(now)
	n := len(payload)
	s.upStats.rxPkts.Add(1)
	s.upStats.rxBytes.Add(uint64(n))
	s.upLoss.sync(s.params.upLoss, s.params.upLossCorr)
	txBase, ok := admitAndDrop(now, n, s.params.dropFirst, s.upRL, s.upLoss, &s.upStats, nil)
	if !ok {
		return false
	}
	due := txBase.Add(s.params.upDelay + jitterOf(s.upRng, s.params.upJitter))
	if due.Before(now) {
		due = now
	}
	s.upSeq++
	cp := make([]byte, n)
	copy(cp, payload)
	s.upQ.push(simPkt{due: due, seq: s.upSeq, data: cp})
	return true
}

// SendDown injects a server->client packet at virtual timestamp now.
func (s *SimLink) SendDown(now time.Time, payload []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advanceStepsLocked(now)
	n := len(payload)
	s.dnStats.rxPkts.Add(1)
	s.dnStats.rxBytes.Add(uint64(n))
	s.dnLoss.sync(s.params.downLoss, s.params.downLossCorr)
	txBase, ok := admitAndDrop(now, n, s.params.dropFirst, s.dnRL, s.dnLoss, &s.dnStats, nil)
	if !ok {
		return false
	}
	due := txBase.Add(s.params.downDelay + jitterOf(s.dnRng, s.params.downJitter))
	if due.Before(now) {
		due = now
	}
	s.dnSeq++
	cp := make([]byte, n)
	copy(cp, payload)
	s.dnQ.push(simPkt{due: due, seq: s.dnSeq, data: cp})
	return true
}

// NextUp returns the earliest delivery timestamp queued on the uplink.
func (s *SimLink) NextUp() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.upQ) == 0 {
		return time.Time{}, false
	}
	return s.upQ[0].due, true
}

// NextDown returns the earliest delivery timestamp queued on the downlink.
func (s *SimLink) NextDown() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.dnQ) == 0 {
		return time.Time{}, false
	}
	return s.dnQ[0].due, true
}

// PopUp removes and returns the next uplink packet whose due time <= now.
func (s *SimLink) PopUp(now time.Time) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advanceStepsLocked(now)
	if len(s.upQ) == 0 || s.upQ[0].due.After(now) {
		return nil, false
	}
	pkt := s.upQ.pop()
	s.upStats.txPkts.Add(1)
	s.upStats.txBytes.Add(uint64(len(pkt.data)))
	return pkt.data, true
}

// PopDown removes and returns the next downlink packet whose due time <= now.
func (s *SimLink) PopDown(now time.Time) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advanceStepsLocked(now)
	if len(s.dnQ) == 0 || s.dnQ[0].due.After(now) {
		return nil, false
	}
	pkt := s.dnQ.pop()
	s.dnStats.txPkts.Add(1)
	s.dnStats.txBytes.Add(uint64(len(pkt.data)))
	return pkt.data, true
}

// Stats returns a point-in-time snapshot anchored at virtual time now.
func (s *SimLink) Stats(now time.Time) Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	elapsed := now.Sub(s.start)
	if elapsed < 0 {
		elapsed = 0
	}
	return Stats{
		Elapsed: elapsed,
		Flows:   1,
		Up:      s.upStats.snapshot(),
		Down:    s.dnStats.snapshot(),
	}
}
