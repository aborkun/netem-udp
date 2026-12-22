// SPDX-License-Identifier: MIT

package netem

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func TestSimLinkDeterministicMultiSeed(t *testing.T) {
	run := func(seed int64) ([]uint32, []time.Duration, Stats) {
		t0 := time.Unix(1000, 0)
		sim, err := NewSim(Config{
			UpDelay:    20 * time.Millisecond,
			DownDelay:  80 * time.Millisecond,
			UpJitter:   3 * time.Millisecond,
			DownJitter: 5 * time.Millisecond,
			UpLoss:     0.15,
			DownLoss:   0.30,
			LossCorr:   0.50,
			UpMbps:     20,
			DownMbps:   40,
			QueueDepth: 50 * time.Millisecond,
			Seed:       seed,
		}, t0)
		if err != nil {
			t.Fatal(err)
		}

		var delivered []uint32
		var owds []time.Duration
		var pkt [1200]byte
		now := t0
		for i := uint32(0); i < 500; i++ {
			now = t0.Add(time.Duration(i) * 500 * time.Microsecond)
			binary.BigEndian.PutUint32(pkt[:4], i)
			binary.BigEndian.PutUint64(pkt[4:12], uint64(now.Sub(t0)))
			sim.SendUp(now, pkt[:])
			for {
				data, ok := sim.PopUp(now)
				if !ok {
					break
				}
				sim.SendDown(now, data)
			}
			for {
				data, ok := sim.PopDown(now)
				if !ok {
					break
				}
				seq := binary.BigEndian.Uint32(data[:4])
				sentOff := time.Duration(binary.BigEndian.Uint64(data[4:12]))
				delivered = append(delivered, seq)
				owds = append(owds, now.Sub(t0)-sentOff)
			}
		}
		// Drain remaining in-flight packets.
		end := now.Add(time.Second)
		for {
			nextUp, okUp := sim.NextUp()
			if !okUp || nextUp.After(end) {
				break
			}
			for {
				data, ok := sim.PopUp(nextUp)
				if !ok {
					break
				}
				sim.SendDown(nextUp, data)
			}
		}
		for {
			nextDn, okDn := sim.NextDown()
			if !okDn || nextDn.After(end) {
				break
			}
			for {
				data, ok := sim.PopDown(nextDn)
				if !ok {
					break
				}
				seq := binary.BigEndian.Uint32(data[:4])
				sentOff := time.Duration(binary.BigEndian.Uint64(data[4:12]))
				delivered = append(delivered, seq)
				owds = append(owds, nextDn.Sub(t0)-sentOff)
			}
		}
		return delivered, owds, sim.Stats(end)
	}

	seqA, owdA, stA := run(42)
	seqB, owdB, stB := run(42)
	seqC, _, _ := run(99)

	if len(seqA) == 0 || len(seqA) != len(seqB) {
		t.Fatalf("non-deterministic count for same seed: %d vs %d", len(seqA), len(seqB))
	}
	for i := range seqA {
		if seqA[i] != seqB[i] || owdA[i] != owdB[i] {
			t.Fatalf("non-deterministic output at %d: (%d,%v) vs (%d,%v)", i, seqA[i], owdA[i], seqB[i], owdB[i])
		}
	}
	if len(seqA) == len(seqC) {
		same := true
		for i := range seqA {
			if seqA[i] != seqC[i] {
				same = false
				break
			}
		}
		if same {
			t.Fatal("distinct seeds produced identical delivery sequence")
		}
	}
	if stA.Up.RxPkts != 500 || stA.Up.LossDrop != stB.Up.LossDrop || stA.Down.LossBurst.Runs != stB.Down.LossBurst.Runs {
		t.Fatalf("non-deterministic stats: %+v vs %+v", stA, stB)
	}
}

func TestSimLinkAsymmetricPolicerVsShaperAndScheduledBlackout(t *testing.T) {
	steps, err := ParseSteps("3s:loss=1,4s:loss=0")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(5000, 0)
	var fired []int
	sim, err := NewSim(Config{
		UpDelay:      10 * time.Millisecond,
		DownDelay:    90 * time.Millisecond, // +80ms reverse-only delay
		UpMbps:       8.0,
		UpRateMode:   RateModePolicer,
		UpBurstBytes: 5000,
		DownMbps:     8.0,
		DownRateMode: RateModeShaper,
		QueueDepth:   20 * time.Millisecond,
		Schedule:     steps,
		OnStep:       func(idx int, _ PathStep) { fired = append(fired, idx) },
		Seed:         7,
	}, t0)
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte{0xab}, 972)

	// Verify exact OWD asymmetry at t0.
	if !sim.SendUp(t0, payload) {
		t.Fatal("SendUp at t0 should be admitted")
	}
	nextUp, ok := sim.NextUp()
	if !ok || nextUp.Sub(t0) != 10*time.Millisecond {
		t.Fatalf("uplink policer delivery = (%v, %v), want (+10ms, true)", nextUp.Sub(t0), ok)
	}
	if !sim.SendDown(t0, payload) {
		t.Fatal("SendDown at t0 should be admitted")
	}
	nextDn, ok := sim.NextDown()
	// Downlink shaper adds 1ms serialization (972+28B at 8Mbps) + 90ms base delay = 91ms.
	if !ok || nextDn.Sub(t0) != 91*time.Millisecond {
		t.Fatalf("downlink shaper delivery = (%v, %v), want (+91ms, true)", nextDn.Sub(t0), ok)
	}

	// Burst 20 packets at t0+1s: uplink policer drops excess with QueueMax=0;
	// downlink shaper queues up to 20ms with QueueMax>0.
	tBurst := t0.Add(time.Second)
	for i := 0; i < 25; i++ {
		sim.SendUp(tBurst, payload)
		sim.SendDown(tBurst, payload)
	}
	stPre := sim.Stats(tBurst)
	if stPre.Up.QueueDrop == 0 || stPre.Up.QueueMax != 0 {
		t.Fatalf("uplink policer stats unexpected: %+v", stPre.Up)
	}
	if stPre.Down.QueueDrop == 0 || stPre.Down.QueueMax < 15*time.Millisecond {
		t.Fatalf("downlink shaper stats unexpected: %+v", stPre.Down)
	}

	// Simulate 1s blackout [3s, 4s): 100 packets sent during blackout must all drop.
	for i := 0; i < 100; i++ {
		now := t0.Add(3*time.Second + time.Duration(i)*10*time.Millisecond)
		if sim.SendUp(now, payload) {
			t.Fatalf("packet %d admitted during 100%% blackout at %v", i, now.Sub(t0))
		}
	}
	// After 4s recovery: packet is admitted cleanly and completes the 100-packet burst run.
	tRec := t0.Add(4*time.Second + 10*time.Millisecond)
	if !sim.SendUp(tRec, payload) {
		t.Fatal("expected admission after blackout recovery")
	}
	stPost := sim.Stats(tRec)
	if len(fired) != 2 || fired[0] != 0 || fired[1] != 1 {
		t.Fatalf("expected 2 scheduled steps fired, got %v", fired)
	}
	if stPost.Up.LossDrop != 100 || stPost.Up.LossBurst.Runs != 1 || stPost.Up.LossBurst.MaxRun != 100 {
		t.Fatalf("expected exact 100-pkt blackout burst run, got %+v", stPost.Up)
	}

	// Verify GE theoretical mean burst on SimLink over 50k packets.
	ge, err := NewSim(Config{DownLoss: 0.25, DownLossCorr: 0.70, Seed: 123}, t0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50000; i++ {
		ge.SendDown(t0.Add(time.Duration(i)*time.Microsecond), payload[:64])
	}
	geSt := ge.Stats(t0.Add(time.Second)).Down
	// Theoretical E[burst] = 1 / ((1 - 0.70) * (1 - 0.25)) = 4.444
	if math.Abs(geSt.LossBurst.MeanRun-4.444) > 0.35 {
		t.Fatalf("GE MeanRun = %.2f, want ~4.44 (runs=%d max=%d)", geSt.LossBurst.MeanRun, geSt.LossBurst.Runs, geSt.LossBurst.MaxRun)
	}
}
