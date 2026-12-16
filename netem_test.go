// SPDX-License-Identifier: MIT

package netem

import (
	"bytes"
	"encoding/binary"
	"math"
	"net"
	"strings"
	"testing"
	"time"
)

func TestMarkovLossDistributionAndCorrelation(t *testing.T) {
	const samples = 200000

	// 1. i.i.d. (corr = 0) matches target loss and produces deterministic sequences.
	m1 := newMarkovLoss(0.25, 0, 42, 17)
	m2 := newMarkovLoss(0.25, 0, 42, 17)
	drops := 0
	for i := 0; i < samples; i++ {
		d1, d2 := m1.drop(), m2.drop()
		if d1 != d2 {
			t.Fatalf("sample %d: non-deterministic output for identical seed", i)
		}
		if d1 {
			drops++
		}
	}
	gotIID := float64(drops) / samples
	if math.Abs(gotIID-0.25) > 0.01 {
		t.Fatalf("i.i.d. loss = %.4f, want 0.25 +/- 0.01", gotIID)
	}

	// 2. Correlated Gilbert-Elliott keeps the same stationary loss rate while
	// significantly increasing mean consecutive burst length.
	mc := newMarkovLoss(0.25, 0.70, 99, 31)
	drops = 0
	bursts := 0
	inBurst := false
	for i := 0; i < samples; i++ {
		if mc.drop() {
			drops++
			if !inBurst {
				bursts++
				inBurst = true
			}
		} else {
			inBurst = false
		}
	}
	gotCorr := float64(drops) / samples
	if math.Abs(gotCorr-0.25) > 0.015 {
		t.Fatalf("correlated loss = %.4f, want 0.25 +/- 0.015", gotCorr)
	}
	meanBurst := float64(drops) / float64(bursts)
	// Theoretical E[burst] = 1 / ((1 - corr) * (1 - loss)) = 1 / (0.30 * 0.75) ~= 4.44
	if math.Abs(meanBurst-4.444) > 0.3 {
		t.Fatalf("mean burst length = %.2f, want ~4.44", meanBurst)
	}
}

func TestRateLimiterTailDropAndSerialization(t *testing.T) {
	// 8 Mbps = 1 MB/s = 1000 bytes/ms. Each 972B payload + 28B header = 1000B => 1ms serialization.
	rl := newRateLimiter(8.0, 5*time.Millisecond)
	t0 := time.Unix(1000, 0)

	admitted := 0
	dropped := 0
	var lastTx time.Time
	for i := 0; i < 12; i++ {
		tx, ok := rl.admit(t0, 972)
		if ok {
			admitted++
			lastTx = tx
		} else {
			dropped++
		}
	}
	// At t0, nextTx starts at t0; admissions occur while nextTx-t0 <= 5ms (6 packets: 0,1,2,3,4,5 -> nextTx=6ms).
	if admitted != 6 || dropped != 6 {
		t.Fatalf("admitted=%d dropped=%d, want 6/6", admitted, dropped)
	}
	if lastTx.Sub(t0) != 6*time.Millisecond {
		t.Fatalf("lastTx offset = %v, want 6ms", lastTx.Sub(t0))
	}

	// After queue drains, admission resumes immediately.
	tx, ok := rl.admit(t0.Add(20*time.Millisecond), 972)
	if !ok || tx.Sub(t0.Add(20*time.Millisecond)) != time.Millisecond {
		t.Fatalf("post-drain admit = (%v, %v), want (+1ms, true)", tx.Sub(t0), ok)
	}

	// Extremely small positive Mbps must not overflow time.Duration negative.
	tiny := newRateLimiter(1e-12, 10*time.Millisecond)
	tx1, ok1 := tiny.admit(t0, 1000)
	if !ok1 || !tx1.After(t0) {
		t.Fatalf("tiny rate first admit = (%v, %v), want after t0", tx1.Sub(t0), ok1)
	}
	if _, ok2 := tiny.admit(t0, 1000); ok2 {
		t.Fatal("tiny rate second immediate admit should tail-drop")
	}
}

func TestParseSkewList(t *testing.T) {
	skews, err := ParseSkewList("0, 8, 18.5, 32")
	if err != nil {
		t.Fatal(err)
	}
	want := []time.Duration{
		0,
		8 * time.Millisecond,
		18500 * time.Microsecond,
		32 * time.Millisecond,
	}
	if len(skews) != len(want) {
		t.Fatalf("len = %d, want %d", len(skews), len(want))
	}
	for i := range want {
		if skews[i] != want[i] {
			t.Fatalf("skews[%d] = %v, want %v", i, skews[i], want[i])
		}
	}
	def, err := ParseSkewList("   ")
	if err != nil || len(def) != 1 || def[0] != 0 {
		t.Fatalf("empty skew = (%v, %v), want ([0], nil)", def, err)
	}
	if _, err := ParseSkewList("0,-5"); err == nil {
		t.Fatal("expected error for negative skew")
	}
	if _, err := ParseSkewList("1e15"); err == nil {
		t.Fatal("expected error for overflowing skew")
	}
	if _, err := ParseSkewList("abc"); err == nil {
		t.Fatal("expected error for non-numeric skew")
	}
}

func TestConfigValidation(t *testing.T) {
	base := Config{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9"}
	if err := base.Validate(); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	bad := []Config{
		{TargetAddr: "127.0.0.1:9"},
		{ListenAddr: "127.0.0.1:0"},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpDelay: -1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", DownJitter: -1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpJitter: maxDurationArg + 1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpLoss: 1.0},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", DownLoss: -0.1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", LossCorr: 1.0},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpMbps: -1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpMbps: math.Inf(1)},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", DownMbps: math.Inf(1)},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", QueueDepth: -1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", PathSkew: []time.Duration{-time.Millisecond}},
	}
	for i, cfg := range bad {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("case %d (%+v): expected validation error", i, cfg)
		}
	}
}

func startUDPEcho(t *testing.T) (*net.UDPConn, func()) {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 65535)
		for {
			n, addr, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			_, _ = conn.WriteToUDP(buf[:n], addr)
		}
	}()
	return conn, func() {
		_ = conn.Close()
		<-done
	}
}

func TestEmulatorRoundTripAndDeterministicLoss(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	runOnce := func(seed int64) ([]uint32, Stats) {
		emu, err := Start(Config{
			ListenAddr: "127.0.0.1:0",
			TargetAddr: echo.LocalAddr().String(),
			UpLoss:     0.20,
			DownLoss:   0.20,
			LossCorr:   0.35,
			Seed:       seed,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer emu.Close()

		cli, err := net.DialUDP("udp", nil, emu.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var got []uint32
		var pkt [8]byte
		var rbuf [64]byte
		for seq := uint32(0); seq < 80; seq++ {
			binary.BigEndian.PutUint32(pkt[:4], seq)
			binary.BigEndian.PutUint32(pkt[4:], ^seq)
			if _, err := cli.Write(pkt[:]); err != nil {
				t.Fatal(err)
			}
			_ = cli.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
			n, err := cli.Read(rbuf[:])
			if err == nil {
				if n != len(pkt) || !bytes.Equal(rbuf[:n], pkt[:]) {
					t.Fatalf("corrupted echo payload at seq %d", seq)
				}
				got = append(got, seq)
			}
		}
		// Wait briefly for any final scheduled pipe write to complete before snapshotting stats.
		deadline := time.Now().Add(500 * time.Millisecond)
		var st Stats
		for time.Now().Before(deadline) {
			st = emu.Stats()
			if st.Up.RxPkts == 80 && st.Up.TxPkts+st.Up.LossDrop+st.Up.QueueDrop == 80 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		return got, st
	}

	seqA, stA := runOnce(12345)
	seqB, stB := runOnce(12345)

	if len(seqA) == 0 || len(seqA) == 80 {
		t.Fatalf("expected partial loss, got %d/80 replies", len(seqA))
	}
	if len(seqA) != len(seqB) {
		t.Fatalf("non-deterministic count: %d vs %d", len(seqA), len(seqB))
	}
	for i := range seqA {
		if seqA[i] != seqB[i] {
			t.Fatalf("non-deterministic delivery at index %d: %d vs %d", i, seqA[i], seqB[i])
		}
	}
	if stA.Up.RxPkts != 80 || stA.Up.TxPkts+stA.Up.LossDrop+stA.Up.QueueDrop != 80 {
		t.Fatalf("inconsistent uplink stats: %+v", stA.Up)
	}
	if stB.Flows != 1 {
		t.Fatalf("flows = %d, want 1", stB.Flows)
	}
	if line := stA.Format("TEST"); !strings.Contains(line, "[NETEM TEST]") {
		t.Fatalf("unexpected formatted stats: %q", line)
	}
}

func TestEmulatorAsymmetricDelayAndPathSkew(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		UpDelay:    15 * time.Millisecond,
		DownDelay:  25 * time.Millisecond,
		PathSkew:   []time.Duration{0, 35 * time.Millisecond},
		Seed:       7,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	measure := func() time.Duration {
		cli, err := net.DialUDP("udp", nil, emu.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()
		msg := []byte("ping")
		buf := make([]byte, 64)
		start := time.Now()
		if _, err := cli.Write(msg); err != nil {
			t.Fatal(err)
		}
		_ = cli.SetReadDeadline(time.Now().Add(time.Second))
		n, err := cli.Read(buf)
		if err != nil || string(buf[:n]) != "ping" {
			t.Fatalf("echo failed: n=%d err=%v", n, err)
		}
		return time.Since(start)
	}

	rtt0 := measure() // expected ~40ms (15 + 25)
	rtt1 := measure() // expected ~110ms (15 + 35 + 25 + 35)
	if rtt0 < 30*time.Millisecond {
		t.Fatalf("flow 0 RTT = %v, expected >= 30ms", rtt0)
	}
	if rtt1-rtt0 < 45*time.Millisecond {
		t.Fatalf("flow 1 skew too small: rtt0=%v rtt1=%v (want +~70ms)", rtt0, rtt1)
	}
}

func TestEmulatorIdleReaper(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	emu, err := Start(Config{
		ListenAddr:  "127.0.0.1:0",
		TargetAddr:  echo.LocalAddr().String(),
		IdleTimeout: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	if _, err := cli.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	_ = cli.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := cli.Read(buf); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		emu.mu.Lock()
		n := len(emu.flows)
		emu.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("idle flow was not evicted within timeout")
}

func TestEmulatorRateCapQueueDrop(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	// 1 Mbps uplink with 10ms queue => ~1.25 KB queue budget; blasting 30 x 1 KB triggers queueDrop.
	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		UpMbps:     1.0,
		QueueDepth: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	payload := make([]byte, 1000)
	for i := 0; i < 30; i++ {
		if _, err := cli.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if emu.Stats().Up.QueueDrop > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected uplink queue drops under 1 Mbps cap, got stats: %+v", emu.Stats().Up)
}

func TestEmulatorLimitFirstVsDropFirst(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	runBurst := func(dropFirst bool) DirStats {
		// 8 Mbps (1000 B/ms) with 20ms queue admits ~21 packets of 972B+28B in an immediate 100-pkt burst.
		// With 50% transit loss:
		// - limit-first (DropFirst=false): rate cap bounds (TxPkts + LossDrop) <= ~23, so LossDrop <= ~23 and TxPkts is ~half of admitted.
		// - drop-first  (DropFirst=true):  loss runs first (~50 LossDrop) before the 8 Mbps queue, leaving ~21 admitted to TxPkts.
		emu, err := Start(Config{
			ListenAddr: "127.0.0.1:0",
			TargetAddr: echo.LocalAddr().String(),
			UpMbps:     8.0,
			QueueDepth: 20 * time.Millisecond,
			UpLoss:     0.50,
			DropFirst:  dropFirst,
			Seed:       42,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer emu.Close()

		cli, err := net.DialUDP("udp", nil, emu.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		payload := make([]byte, 972)
		for i := 0; i < 100; i++ {
			if _, err := cli.Write(payload); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(time.Second)
		var st DirStats
		for time.Now().Before(deadline) {
			st = emu.Stats().Up
			if st.RxPkts == 100 && st.TxPkts+st.LossDrop+st.QueueDrop == 100 {
				return st
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("dropFirst=%v timed out waiting for stats: %+v", dropFirst, st)
		return DirStats{}
	}

	limitFirst := runBurst(false)
	if limitFirst.QueueDrop < 65 || limitFirst.LossDrop > 30 || limitFirst.TxPkts > 25 {
		t.Fatalf("limit-first (default) unexpected stats: %+v", limitFirst)
	}
	if admitted := limitFirst.TxPkts + limitFirst.LossDrop; admitted > 35 {
		t.Fatalf("limit-first admitted %d > 35 through 8 Mbps / 20ms cap", admitted)
	}

	dropFirst := runBurst(true)
	if dropFirst.LossDrop < 35 || dropFirst.QueueDrop < 15 || dropFirst.TxPkts == 0 {
		t.Fatalf("drop-first unexpected stats: %+v", dropFirst)
	}
}

func TestEmulatorSurvivesTransientTargetDown(t *testing.T) {
	// Reserve an ephemeral localhost port, then close it so the first packet
	// triggers ICMP Port Unreachable (ECONNREFUSED / WSAECONNRESET) on the
	// emulator's connected backConn.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	targetAddr := probe.LocalAddr().(*net.UDPAddr)
	_ = probe.Close()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: targetAddr.String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	// Send while target is down to provoke connected-UDP ICMP error in backLoop.
	if _, err := cli.Write([]byte("before-start")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)

	// Start the target echo server on the exact same port.
	echo, err := net.ListenUDP("udp", targetAddr)
	if err != nil {
		t.Skipf("reserved port %v taken concurrently: %v", targetAddr, err)
	}
	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		buf := make([]byte, 1024)
		for {
			n, addr, err := echo.ReadFromUDP(buf)
			if err != nil {
				return
			}
			_, _ = echo.WriteToUDP(buf[:n], addr)
		}
	}()
	defer func() {
		_ = echo.Close()
		<-echoDone
	}()

	// Retry from the SAME client socket/port: flow must still be alive.
	want := []byte("after-start")
	buf := make([]byte, 64)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, err := cli.Write(want); err != nil {
			t.Fatal(err)
		}
		_ = cli.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		n, err := cli.Read(buf)
		if err == nil && bytes.Equal(buf[:n], want) {
			return
		}
	}
	t.Fatalf("flow blackholed after transient ICMP error; stats=%+v", emu.Stats())
}
