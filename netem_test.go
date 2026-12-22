// SPDX-License-Identifier: MIT

package netem

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"net"
	"strings"
	"sync/atomic"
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
		tx, _, ok := rl.admit(t0, 972)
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
	tx, qWait, ok := rl.admit(t0.Add(20*time.Millisecond), 972)
	if !ok || qWait != 0 || tx.Sub(t0.Add(20*time.Millisecond)) != time.Millisecond {
		t.Fatalf("post-drain admit = (%v, %v, %v), want (+1ms, 0, true)", tx.Sub(t0), qWait, ok)
	}

	// Extremely small positive Mbps must not overflow time.Duration negative.
	tiny := newRateLimiter(1e-12, 10*time.Millisecond)
	tx1, _, ok1 := tiny.admit(t0, 1000)
	if !ok1 || !tx1.After(t0) {
		t.Fatalf("tiny rate first admit = (%v, %v), want after t0", tx1.Sub(t0), ok1)
	}
	if _, _, ok2 := tiny.admit(t0, 1000); ok2 {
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
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpLoss: 1.01},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", DownLoss: -0.1},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", LossCorr: 1.0},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpLossCorr: 1.0},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", UpRateMode: "bogus"},
		{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:9", DownBurstBytes: -1},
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

func TestParseRouteAndParseStep(t *testing.T) {
	r, err := ParseRoute("127.0.0.1:14431=127.0.0.1:4431")
	if err != nil || r.ListenAddr != "127.0.0.1:14431" || r.TargetAddr != "127.0.0.1:4431" {
		t.Fatalf("ParseRoute valid = (%+v, %v)", r, err)
	}
	for _, bad := range []string{"", "127.0.0.1:14431", "=127.0.0.1:4431", "127.0.0.1:14431="} {
		if _, err := ParseRoute(bad); err == nil {
			t.Fatalf("ParseRoute(%q) expected error", bad)
		}
	}

	st, err := ParseStep("20s:up-delay=90ms,down-delay=110ms,up-jitter=5ms,down-jitter=6ms,up-loss=0.1,down-loss=0.2,loss-corr=0.4,up-mbps=50,down-mbps=60,queue-ms=120,drop-first=true")
	if err != nil {
		t.Fatalf("ParseStep valid failed: %v", err)
	}
	if st.At != 20*time.Second || *st.UpDelay != 90*time.Millisecond || *st.DownDelay != 110*time.Millisecond ||
		*st.UpJitter != 5*time.Millisecond || *st.DownJitter != 6*time.Millisecond ||
		*st.UpLoss != 0.1 || *st.DownLoss != 0.2 || *st.LossCorr != 0.4 ||
		*st.UpMbps != 50 || *st.DownMbps != 60 || *st.QueueDepth != 120*time.Millisecond || !*st.DropFirst {
		t.Fatalf("ParseStep decoded unexpected values: %+v", st)
	}
	if s := st.String(); !strings.Contains(s, "at=20s") || !strings.Contains(s, "up-delay=90ms") || !strings.Contains(s, "drop-first=true") {
		t.Fatalf("unexpected PathStep.String(): %q", s)
	}

	for _, bad := range []string{
		"20s",
		"bad:up-delay=10ms",
		"-1s:up-delay=10ms",
		"10s:",
		"10s:up-delay",
		"10s:unknown=1",
		"10s:up-loss=1.01",
		"10s:loss-corr=0.999",
		"10s:down-mbps=-5",
		"10s:queue-ms=0",
		"10s:drop-first=maybe",
	} {
		if _, err := ParseStep(bad); err == nil {
			t.Fatalf("ParseStep(%q) expected error", bad)
		}
	}

	// Mixing Routes and ListenAddr/TargetAddr must fail validation.
	mixed := Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: "127.0.0.1:9",
		Routes:     []Route{{ListenAddr: "127.0.0.1:0", TargetAddr: "127.0.0.1:10"}},
	}
	if err := mixed.Validate(); err == nil {
		t.Fatal("expected error when both Routes and ListenAddr/TargetAddr are set")
	}
}

func TestEmulatorMultiRouteSharedBottleneckAndPerFlowStats(t *testing.T) {
	echoA, stopA := startUDPEcho(t)
	defer stopA()
	echoB, stopB := startUDPEcho(t)
	defer stopB()

	// 8 Mbps (1000 B/ms) with 15 ms queue admits ~16 packets of 972B+28B in one burst
	// across BOTH routes combined. Sending 20 packets on route 0 + 20 on route 1 back-to-back
	// must contend on the shared uplink queue and trigger queue drops.
	emu, err := Start(Config{
		Routes: []Route{
			{ListenAddr: "127.0.0.1:0", TargetAddr: echoA.LocalAddr().String()},
			{ListenAddr: "127.0.0.1:0", TargetAddr: echoB.LocalAddr().String()},
		},
		UpMbps:     8.0,
		QueueDepth: 15 * time.Millisecond,
		Seed:       77,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	addrs := emu.Addrs()
	if len(addrs) != 2 || addrs[0].Port == addrs[1].Port {
		t.Fatalf("Addrs() = %v, want 2 distinct ports", addrs)
	}

	cliA, err := net.DialUDP("udp", nil, addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	defer cliA.Close()
	cliB, err := net.DialUDP("udp", nil, addrs[1])
	if err != nil {
		t.Fatal(err)
	}
	defer cliB.Close()

	payload := make([]byte, 972)
	for i := 0; i < 20; i++ {
		if _, err := cliA.Write(payload); err != nil {
			t.Fatal(err)
		}
		if _, err := cliB.Write(payload); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(time.Second)
	var st Stats
	for time.Now().Before(deadline) {
		st = emu.Stats()
		if st.Up.RxPkts == 40 && st.Up.TxPkts+st.Up.QueueDrop == 40 && len(st.PerFlow) == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st.Up.RxPkts != 40 || st.Up.QueueDrop == 0 {
		t.Fatalf("expected shared bottleneck queue drops for 40-pkt burst: %+v", st.Up)
	}
	if st.Up.TxPkts > 22 {
		t.Fatalf("shared 8 Mbps / 15 ms cap admitted too many packets: %d", st.Up.TxPkts)
	}
	if len(st.PerFlow) != 2 {
		t.Fatalf("PerFlow len = %d, want 2", len(st.PerFlow))
	}
	sumRx := st.PerFlow[0].Up.RxPkts + st.PerFlow[1].Up.RxPkts
	sumTx := st.PerFlow[0].Up.TxPkts + st.PerFlow[1].Up.TxPkts
	sumQDrop := st.PerFlow[0].Up.QueueDrop + st.PerFlow[1].Up.QueueDrop
	if sumRx != st.Up.RxPkts || sumTx != st.Up.TxPkts || sumQDrop != st.Up.QueueDrop {
		t.Fatalf("per-flow sum (%d/%d/%d) != global (%d/%d/%d)",
			sumRx, sumTx, sumQDrop, st.Up.RxPkts, st.Up.TxPkts, st.Up.QueueDrop)
	}
	if st.PerFlow[0].Route == st.PerFlow[1].Route {
		t.Fatalf("expected flows on distinct routes, got %+v", st.PerFlow)
	}
	if formatted := st.FormatFlows("TEST"); !strings.Contains(formatted, "[NETEM TEST FLOW 0]") || !strings.Contains(formatted, "[NETEM TEST FLOW 1]") {
		t.Fatalf("unexpected FormatFlows output:\n%s", formatted)
	}
}

func TestEmulatorScheduledAndDynamicSteps(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	d10 := 10 * time.Millisecond
	d45 := 45 * time.Millisecond
	stepFired := make(chan int, 4)

	// Pass schedule out of chronological order to verify sorting and At=0 execution.
	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		UpDelay:    time.Millisecond,
		DownDelay:  time.Millisecond,
		Schedule: []PathStep{
			{At: 120 * time.Millisecond, UpDelay: &d45, DownDelay: &d45},
			{At: 0, UpDelay: &d10, DownDelay: &d10},
		},
		OnStep: func(idx int, _ PathStep) {
			stepFired <- idx
		},
		Seed: 99,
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

	measureRTT := func() time.Duration {
		msg := []byte("rtt-probe")
		buf := make([]byte, 64)
		start := time.Now()
		if _, err := cli.Write(msg); err != nil {
			t.Fatal(err)
		}
		_ = cli.SetReadDeadline(time.Now().Add(time.Second))
		n, err := cli.Read(buf)
		if err != nil || !bytes.Equal(buf[:n], msg) {
			t.Fatalf("probe echo failed: n=%d err=%v", n, err)
		}
		return time.Since(start)
	}

	// Step 0 (At=0) must already have set 10ms+10ms = ~20ms RTT.
	if got := <-stepFired; got != 0 {
		t.Fatalf("first OnStep idx = %d, want 0", got)
	}
	rttBefore := measureRTT()
	if rttBefore < 15*time.Millisecond || rttBefore > 70*time.Millisecond {
		t.Fatalf("phase 0 RTT = %v, want ~20ms", rttBefore)
	}

	// Wait for step 1 (At=120ms) to raise RTT to 45ms+45ms = ~90ms on the SAME existing flow.
	select {
	case got := <-stepFired:
		if got != 1 {
			t.Fatalf("second OnStep idx = %d, want 1", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for scheduled step 1")
	}
	rttAfter := measureRTT()
	if rttAfter < 80*time.Millisecond {
		t.Fatalf("phase 1 RTT = %v, want >= 80ms after 45+45ms step", rttAfter)
	}

	// Programmatically apply loss + rate cap on the same flow, then remove them.
	zeroDelay := time.Duration(0)
	lossHalf := 0.50
	corr := 0.25
	capMbps := 1.0
	q10 := 10 * time.Millisecond
	if err := emu.Apply(PathStep{
		UpDelay:    &zeroDelay,
		DownDelay:  &zeroDelay,
		UpLoss:     &lossHalf,
		LossCorr:   &corr,
		UpMbps:     &capMbps,
		QueueDepth: &q10,
	}); err != nil {
		t.Fatal(err)
	}

	payload := make([]byte, 1000)
	for i := 0; i < 60; i++ {
		if _, err := cli.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st := emu.Stats().Up
		if st.LossDrop > 0 && st.QueueDrop > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := emu.Stats().Up
	if st.LossDrop == 0 || st.QueueDrop == 0 {
		t.Fatalf("expected both loss and queue drops after dynamic Apply, got %+v", st)
	}

	// Disable loss and rate cap dynamically and verify clean delivery resumes.
	zeroFloat := 0.0
	if err := emu.Apply(PathStep{UpLoss: &zeroFloat, UpMbps: &zeroFloat}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	// Drain any earlier queued echo replies before probing.
	_ = cli.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	drain := make([]byte, 2048)
	for {
		if _, err := cli.Read(drain); err != nil {
			break
		}
	}
	if rtt := measureRTT(); rtt > 50*time.Millisecond {
		t.Fatalf("post-reset RTT = %v, expected low delay after zeroing", rtt)
	}
}

func TestRateLimiterPolicerTokenBucket(t *testing.T) {
	// 8 Mbps = 1 MB/s = 1000 B/ms, burst = 5000 B.
	// Each 972B payload + 28B header = 1000B => admits exactly 5 packets at t0 with ZERO added delay.
	rl := newRateLimiterWithMode(8.0, 80*time.Millisecond, RateModePolicer, 5000)
	t0 := time.Unix(2000, 0)

	admitted := 0
	dropped := 0
	for i := 0; i < 10; i++ {
		tx, qWait, ok := rl.admit(t0, 972)
		if ok {
			if !tx.Equal(t0) || qWait != 0 {
				t.Fatalf("policer pkt %d added delay (%v, q=%v), want 0", i, tx.Sub(t0), qWait)
			}
			admitted++
		} else {
			dropped++
		}
	}
	if admitted != 5 || dropped != 5 {
		t.Fatalf("policer burst admitted=%d dropped=%d, want 5/5", admitted, dropped)
	}

	// After 2ms, 2000B of tokens refill => admits 2 more packets, drops the 3rd.
	t1 := t0.Add(2 * time.Millisecond)
	if tx, qWait, ok := rl.admit(t1, 972); !ok || qWait != 0 || !tx.Equal(t1) {
		t.Fatalf("refill pkt 1 = (%v, %v, %v), want (t1, 0, true)", tx, qWait, ok)
	}
	if tx, qWait, ok := rl.admit(t1, 972); !ok || qWait != 0 || !tx.Equal(t1) {
		t.Fatalf("refill pkt 2 = (%v, %v, %v), want (t1, 0, true)", tx, qWait, ok)
	}
	if _, _, ok := rl.admit(t1, 972); ok {
		t.Fatal("refill pkt 3 should be dropped by policer")
	}
}

func TestEmulatorPolicerZeroQueueDelayAndJSONStats(t *testing.T) {
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	// 8 Mbps policer with 5000B burst and 10ms base one-way delay.
	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		UpDelay:    10 * time.Millisecond,
		DownDelay:  10 * time.Millisecond,
		UpMbps:     8.0,
		RateMode:   RateModePolicer,
		BurstBytes: 5000,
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

	// Send 15 x 972B packets immediately; policer should drop the excess while
	// admitting ~5 immediately with ~20ms RTT (no shaper queue inflation).
	payload := make([]byte, 972)
	for i := 0; i < 15; i++ {
		if _, err := cli.Write(payload); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(time.Second)
	var st Stats
	for time.Now().Before(deadline) {
		st = emu.Stats()
		if st.Up.RxPkts == 15 && st.Up.TxPkts+st.Up.QueueDrop == 15 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st.Up.QueueDrop < 5 || st.Up.TxPkts == 0 || st.Up.TxPkts > 8 {
		t.Fatalf("unexpected policer stats: %+v", st.Up)
	}

	// Verify Stats.JSON output parses cleanly and matches counters.
	raw := st.JSON("FINAL", true)
	var parsed map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("Stats.JSON produced invalid JSON: %v\n%s", err, raw)
	}
	if parsed["tag"] != "FINAL" {
		t.Fatalf("json tag = %v, want FINAL", parsed["tag"])
	}
	up := parsed["up"].(map[string]any)
	if uint64(up["rx_pkts"].(float64)) != st.Up.RxPkts || uint64(up["queue_drop"].(float64)) != st.Up.QueueDrop {
		t.Fatalf("json up counters mismatch: %+v vs %+v", up, st.Up)
	}
	flows := parsed["per_flow"].([]any)
	if len(flows) != 1 {
		t.Fatalf("json per_flow len = %d, want 1", len(flows))
	}

	// Verify ParseStep supports rate-mode and burst-bytes.
	step, err := ParseStep("5s:rate-mode=policer,burst-bytes=32768")
	if err != nil {
		t.Fatalf("ParseStep policer failed: %v", err)
	}
	if step.RateMode == nil || *step.RateMode != RateModePolicer || step.BurstBytes == nil || *step.BurstBytes != 32768 {
		t.Fatalf("unexpected parsed policer step: %+v", step)
	}
	if _, err := ParseStep("5s:rate-mode=bogus"); err == nil {
		t.Fatal("expected error for invalid rate-mode")
	}
}

func TestAsymmetricImpairmentAndSymmetricInheritance(t *testing.T) {
	// 1. Verify Config.resolvedParams symmetric inheritance & directional overrides.
	cfg := Config{
		ListenAddr:   "127.0.0.1:0",
		TargetAddr:   "127.0.0.1:9",
		Delay:        50 * time.Millisecond,
		DownDelay:    130 * time.Millisecond, // +80ms reverse-only delay
		Jitter:       2 * time.Millisecond,
		DownJitter:   10 * time.Millisecond,
		Loss:         0.05,
		DownLoss:     0.70,
		LossCorr:     0.20,
		DownLossCorr: 0.65,
		Mbps:         100,
		UpMbps:       40,
		RateMode:     RateModeShaper,
		UpRateMode:   RateModePolicer,
		QueueDepth:   80 * time.Millisecond,
		DownQueueDepth: 120 * time.Millisecond,
		BurstBytes:   16384,
		UpBurstBytes: 8192,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid asymmetric config failed: %v", err)
	}
	lp := cfg.resolvedParams()
	if lp.upDelay != 50*time.Millisecond || lp.downDelay != 130*time.Millisecond {
		t.Fatalf("delays = (%v, %v), want (50ms, 130ms)", lp.upDelay, lp.downDelay)
	}
	if lp.upJitter != 2*time.Millisecond || lp.downJitter != 10*time.Millisecond {
		t.Fatalf("jitters = (%v, %v), want (2ms, 10ms)", lp.upJitter, lp.downJitter)
	}
	if lp.upLoss != 0.05 || lp.downLoss != 0.70 {
		t.Fatalf("losses = (%v, %v), want (0.05, 0.70)", lp.upLoss, lp.downLoss)
	}
	if lp.upLossCorr != 0.20 || lp.downLossCorr != 0.65 {
		t.Fatalf("corrs = (%v, %v), want (0.20, 0.65)", lp.upLossCorr, lp.downLossCorr)
	}
	if lp.upMbps != 40 || lp.downMbps != 100 {
		t.Fatalf("rates = (%v, %v), want (40, 100)", lp.upMbps, lp.downMbps)
	}
	if lp.upRateMode != RateModePolicer || lp.downRateMode != RateModeShaper {
		t.Fatalf("modes = (%v, %v), want (policer, shaper)", lp.upRateMode, lp.downRateMode)
	}
	if lp.upQueueDepth != 80*time.Millisecond || lp.downQueueDepth != 120*time.Millisecond {
		t.Fatalf("queueDepths = (%v, %v), want (80ms, 120ms)", lp.upQueueDepth, lp.downQueueDepth)
	}
	if lp.upBurstBytes != 8192 || lp.downBurstBytes != 16384 {
		t.Fatalf("bursts = (%d, %d), want (8192, 16384)", lp.upBurstBytes, lp.downBurstBytes)
	}

	// 2. Live UDP test: +80ms reverse-only delay + 70% down / 0% up loss +
	//    uplink policer vs downlink shaper.
	srv, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	srvDone := make(chan struct{})
	var upOWDNs atomic.Int64
	go func() {
		defer close(srvDone)
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := srv.ReadFromUDPAddrPort(buf)
			if rerr != nil {
				return
			}
			if n >= 8 && upOWDNs.Load() == 0 {
				sentNs := int64(binary.BigEndian.Uint64(buf[:8]))
				upOWDNs.CompareAndSwap(0, time.Since(time.Unix(0, sentNs)).Nanoseconds())
			}
			_, _ = srv.WriteToUDPAddrPort(buf[:n], addr)
		}
	}()
	defer func() {
		_ = srv.Close()
		<-srvDone
	}()

	emu, err := Start(Config{
		ListenAddr:   "127.0.0.1:0",
		TargetAddr:   srv.LocalAddr().String(),
		UpDelay:      0,
		DownDelay:    80 * time.Millisecond,
		UpLoss:       0,
		DownLoss:     0.70,
		UpMbps:       8.0,
		UpRateMode:   RateModePolicer,
		UpBurstBytes: 64 << 10,
		DownMbps:     8.0,
		DownRateMode: RateModeShaper,
		QueueDepth:   40 * time.Millisecond,
		Seed:         101,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp4", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	pkt := make([]byte, 972)
	const total = 100
	for i := 0; i < total; i++ {
		binary.BigEndian.PutUint64(pkt[:8], uint64(time.Now().UnixNano()))
		if _, err := cli.Write(pkt); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}

	// Read at least one reply and verify reverse-only delay inflated RTT >= 70ms while forward OWD < 35ms.
	rbuf := make([]byte, 2048)
	var gotReply bool
	var sampleRTT time.Duration
	_ = cli.SetReadDeadline(time.Now().Add(time.Second))
	for {
		n, rerr := cli.Read(rbuf)
		if rerr != nil {
			break
		}
		if n >= 8 && !gotReply {
			sentNs := int64(binary.BigEndian.Uint64(rbuf[:8]))
			sampleRTT = time.Since(time.Unix(0, sentNs))
			gotReply = true
			_ = cli.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		}
	}
	if !gotReply {
		t.Fatal("expected at least one reply under 70% downlink loss")
	}
	if sampleRTT < 70*time.Millisecond {
		t.Fatalf("RTT = %v, want >= 70ms (80ms reverse-only delay)", sampleRTT)
	}
	if time.Duration(upOWDNs.Load()) > 40*time.Millisecond {
		t.Fatalf("forward OWD = %v, want < 40ms (0ms uplink delay)", time.Duration(upOWDNs.Load()))
	}

	st := emu.Stats()
	if st.Up.LossDrop != 0 {
		t.Fatalf("expected 0 uplink loss drops (UpLoss=0), got %d", st.Up.LossDrop)
	}
	if st.Up.QueueMax != 0 {
		t.Fatalf("uplink policer reported non-zero QueueMax = %v", st.Up.QueueMax)
	}
	if st.Down.LossDrop < 45 || st.Down.LossDrop > 92 {
		t.Fatalf("downlink LossDrop = %d/%d, want ~70%%", st.Down.LossDrop, st.Down.RxPkts)
	}
	if st.Down.LossBurst.Runs == 0 || st.Down.LossBurst.MaxRun == 0 {
		t.Fatalf("expected non-empty downlink LossBurst stats, got %+v", st.Down.LossBurst)
	}
}

func TestBlackout100PctAndParseSteps(t *testing.T) {
	// Verify ParseSteps handles comma-separated and semicolon-separated multi-steps + symmetric/directional keys.
	steps, err := ParseSteps("3s:loss=1,4s:loss=0")
	if err != nil {
		t.Fatalf("ParseSteps blackout failed: %v", err)
	}
	if len(steps) != 2 || steps[0].At != 3*time.Second || *steps[0].UpLoss != 1 || *steps[0].DownLoss != 1 ||
		steps[1].At != 4*time.Second || *steps[1].UpLoss != 0 || *steps[1].DownLoss != 0 {
		t.Fatalf("unexpected parsed blackout steps: %+v", steps)
	}

	stepsSemi, err := ParseSteps("1s:delay=20ms,down-delay=100ms,up-rate=50,up-rate-mode=policer;2s:loss=1;3s:loss=0,down-rate-mode=shaper,down-queue-ms=120")
	if err != nil {
		t.Fatalf("ParseSteps semicolon failed: %v", err)
	}
	if len(stepsSemi) != 3 || *stepsSemi[0].UpDelay != 20*time.Millisecond || *stepsSemi[0].DownDelay != 100*time.Millisecond ||
		*stepsSemi[0].UpMbps != 50 || *stepsSemi[0].UpRateMode != RateModePolicer ||
		*stepsSemi[2].DownRateMode != RateModeShaper || *stepsSemi[2].DownQueueDepth != 120*time.Millisecond {
		t.Fatalf("unexpected semicolon steps: %+v", stepsSemi)
	}

	for _, bad := range []string{"", "   ", "3s:loss=1.1", "3s:up-rate-mode=invalid", "3s:up-queue-ms=0", "3s:loss=1,:loss=0"} {
		if _, err := ParseSteps(bad); err == nil {
			t.Fatalf("ParseSteps(%q) expected error", bad)
		}
	}

	// Live Emulator 100% blackout outage and recovery.
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	sched, err := ParseSteps("70ms:loss=1,210ms:loss=0")
	if err != nil {
		t.Fatal(err)
	}
	fired := make(chan int, 4)
	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		Schedule:   sched,
		OnStep:     func(idx int, _ PathStep) { fired <- idx },
		Seed:       7,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp4", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	probe := func(msg string, wait time.Duration) bool {
		_, _ = cli.Write([]byte(msg))
		_ = cli.SetReadDeadline(time.Now().Add(wait))
		buf := make([]byte, 64)
		n, rerr := cli.Read(buf)
		return rerr == nil && string(buf[:n]) == msg
	}

	// Phase 0: clean delivery before blackout.
	if !probe("before", 200*time.Millisecond) {
		t.Fatal("expected delivery before blackout")
	}

	// Wait for blackout step (At=70ms).
	if got := <-fired; got != 0 {
		t.Fatalf("expected step 0, got %d", got)
	}

	// Phase 1: 100% blackout — zero packets must pass through.
	for i := 0; i < 20; i++ {
		if _, err := cli.Write([]byte("blackout")); err != nil {
			t.Fatal(err)
		}
	}
	_ = cli.SetReadDeadline(time.Now().Add(60 * time.Millisecond))
	buf := make([]byte, 64)
	if n, rerr := cli.Read(buf); rerr == nil {
		t.Fatalf("leaked packet %q during 100%% blackout", string(buf[:n]))
	}
	midSt := emu.Stats()
	if midSt.Up.LossDrop < 20 || midSt.Up.LossBurst.MaxRun < 20 {
		t.Fatalf("expected >=20 consecutive drops during ongoing blackout, got %+v", midSt.Up)
	}

	// Wait for recovery step (At=210ms).
	if got := <-fired; got != 1 {
		t.Fatalf("expected step 1, got %d", got)
	}

	// Phase 2: clean delivery resumes immediately after blackout ends.
	if !probe("after", 300*time.Millisecond) {
		t.Fatal("expected clean recovery after blackout")
	}
	endSt := emu.Stats()
	if endSt.Up.LossBurst.Runs != 1 || endSt.Up.LossBurst.MaxRun < 20 {
		t.Fatalf("expected 1 completed blackout burst run >=20, got %+v", endSt.Up.LossBurst)
	}
}

func TestQueueDepthHistogramAndLossBurstTelemetry(t *testing.T) {
	// 1. Direct unit check of queue histogram P50/P95/Max invariants.
	var qh atomicQueueHist
	for i := 0; i < 100; i++ {
		qh.record(time.Duration(i) * time.Millisecond)
	}
	p50, p95, maxQ := qh.percentiles()
	if p50 < 45*time.Millisecond || p50 > 55*time.Millisecond {
		t.Fatalf("queue P50 = %v, want ~50ms", p50)
	}
	if p95 < 90*time.Millisecond || p95 > 99*time.Millisecond {
		t.Fatalf("queue P95 = %v, want ~95ms", p95)
	}
	if maxQ != 99*time.Millisecond {
		t.Fatalf("queue Max = %v, want 99ms", maxQ)
	}

	// 2. End-to-end shaper queue depth + GE burst-run histogram + JSON schema check.
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		UpMbps:     8.0, // 1000 B/ms -> 972+28B = 1ms/pkt
		QueueDepth: 30 * time.Millisecond,
		UpLoss:     0.25,
		LossCorr:   0.70,
		DropFirst:  true,
		Seed:       42,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()

	cli, err := net.DialUDP("udp4", nil, emu.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	payload := make([]byte, 972)
	for round := 0; round < 20; round++ {
		for i := 0; i < 40; i++ {
			_, _ = cli.Write(payload)
		}
		time.Sleep(15 * time.Millisecond)
	}
	deadline := time.Now().Add(time.Second)
	var st Stats
	for time.Now().Before(deadline) {
		st = emu.Stats()
		if st.Up.RxPkts == 800 && st.Up.TxPkts+st.Up.LossDrop+st.Up.QueueDrop == 800 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if st.Up.QueueMax <= 0 || st.Up.QueueP95 <= 0 || st.Up.QueueP50 > st.Up.QueueP95 || st.Up.QueueP95 > st.Up.QueueMax {
		t.Fatalf("unexpected shaper queue percentiles: p50=%v p95=%v max=%v", st.Up.QueueP50, st.Up.QueueP95, st.Up.QueueMax)
	}
	if st.Up.QueueMax > 31*time.Millisecond {
		t.Fatalf("shaper QueueMax = %v exceeded QueueDepth 30ms", st.Up.QueueMax)
	}
	if st.Up.LossBurst.Runs == 0 || st.Up.LossBurst.MaxRun < 2 || st.Up.LossBurst.MeanRun < 1.5 {
		t.Fatalf("unexpected GE burst telemetry: %+v", st.Up.LossBurst)
	}
	var histSum uint64
	for _, c := range st.Up.LossBurst.Hist {
		histSum += c
	}
	if histSum != st.Up.LossBurst.Runs {
		t.Fatalf("burst hist sum %d != Runs %d", histSum, st.Up.LossBurst.Runs)
	}
	if st.Up.TxMbps(st.Elapsed) <= 0 || st.Up.WireMbps(st.Elapsed) <= 0 {
		t.Fatalf("expected positive WireMbps/TxMbps helpers")
	}

	raw := st.JSON("FINAL", true)
	var parsed map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, raw)
	}
	up := parsed["up"].(map[string]any)
	if up["queue_max_ms"].(float64) <= 0 || up["queue_p95_ms"].(float64) <= 0 {
		t.Fatalf("missing queue_p95_ms/queue_max_ms in JSON: %+v", up)
	}
	burst := up["loss_burst"].(map[string]any)
	if uint64(burst["runs"].(float64)) != st.Up.LossBurst.Runs {
		t.Fatalf("json loss_burst runs mismatch: %+v", burst)
	}
}

func TestEmulatorIPv6AndDualStackBatchIO(t *testing.T) {
	// Test IPv6 loopback ([::1]) and dual-stack ([::] receiving IPv4) through recvmmsg/sendmmsg.
	echo6, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	echo6Done := make(chan struct{})
	go func() {
		defer close(echo6Done)
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := echo6.ReadFromUDPAddrPort(buf)
			if rerr != nil {
				return
			}
			_, _ = echo6.WriteToUDPAddrPort(buf[:n], addr)
		}
	}()
	defer func() {
		_ = echo6.Close()
		<-echo6Done
	}()

	t.Run("IPv6Loopback", func(t *testing.T) {
		emu, err := Start(Config{
			ListenAddr: "[::1]:0",
			TargetAddr: echo6.LocalAddr().String(),
			UpDelay:    2 * time.Millisecond,
			DownDelay:  2 * time.Millisecond,
			Seed:       11,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer emu.Close()

		cli, err := net.DialUDP("udp6", nil, emu.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		const count = 40
		var pkt [16]byte
		for i := uint32(0); i < count; i++ {
			binary.BigEndian.PutUint32(pkt[:4], i)
			if _, err := cli.Write(pkt[:]); err != nil {
				t.Fatal(err)
			}
		}
		got := 0
		rbuf := make([]byte, 64)
		deadline := time.Now().Add(time.Second)
		for got < count && time.Now().Before(deadline) {
			_ = cli.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			n, rerr := cli.Read(rbuf)
			if rerr != nil {
				break
			}
			if n == len(pkt) {
				got++
			}
		}
		if got != count {
			t.Fatalf("IPv6 echoed %d/%d packets", got, count)
		}
	})

	t.Run("DualStackIPv4Client", func(t *testing.T) {
		echo4, stop4 := startUDPEcho(t)
		defer stop4()

		emu, err := Start(Config{
			ListenAddr: "[::]:0",
			TargetAddr: echo4.LocalAddr().String(),
			UpDelay:    2 * time.Millisecond,
			DownDelay:  2 * time.Millisecond,
			Seed:       12,
		})
		if err != nil {
			t.Skipf("dual-stack [::] listen unavailable: %v", err)
		}
		defer emu.Close()

		cli, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: emu.Addr().Port})
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		const count = 40
		var pkt [16]byte
		for i := uint32(0); i < count; i++ {
			binary.BigEndian.PutUint32(pkt[:4], i)
			if _, err := cli.Write(pkt[:]); err != nil {
				t.Fatal(err)
			}
		}
		got := 0
		rbuf := make([]byte, 64)
		deadline := time.Now().Add(time.Second)
		for got < count && time.Now().Before(deadline) {
			_ = cli.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			n, rerr := cli.Read(rbuf)
			if rerr != nil {
				break
			}
			if n == len(pkt) {
				got++
			}
		}
		if got != count {
			t.Fatalf("dual-stack IPv4 echoed %d/%d packets", got, count)
		}
	})
}
